//! Named sequence objects (`CREATE SEQUENCE`).
//!
//! A sequence is a schema-scoped catalog object whose next value is part of the
//! catalog state, not session state: two sessions share one counter and the value
//! survives a restart. It is stored next to the schema's tables in a directory of
//! its own, the same convention `.sfemu_file_formats` established:
//!
//! ```text
//! <storage>/<database>/<schema>/.sfemu_sequences/<name>/.sfemu_sequence.json
//! ```
//!
//! The sidecar is rewritten on every allocation so the value on disk is always
//! the one the next statement will continue from. Gaps are documented by
//! Snowflake (`user-guide/querying-sequences`) and not modelled: an allocation of
//! `count` values advances by `count` increments and stores the next one.

use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;

use super::{CatalogStore, normalize, validate_path_identifier};

/// Directory inside a schema holding one directory per sequence.
pub const SEQUENCE_DIR: &str = ".sfemu_sequences";
/// Sidecar marking a sequence's directory and carrying its definition.
pub const SEQUENCE_SIDECAR: &str = ".sfemu_sequence.json";

/// A stored sequence, including the value the next call will return.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SequenceDefinition {
    /// Snowflake display name (a quoted identifier keeps its case).
    pub name: String,
    /// The documented `START` (default 1).
    pub start: i64,
    /// The documented `INCREMENT` (default 1, never zero).
    pub increment: i64,
    /// `ORDER` (true) or `NOORDER` (false). The default is NOORDER
    /// (`sql-reference/parameters`, `NOORDER_SEQUENCE_AS_DEFAULT = TRUE`).
    pub ordered: bool,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
    #[serde(default)]
    pub last_altered: Option<i64>,
    /// Next value to hand out, or `None` once the 64-bit range is exhausted.
    pub next_value: Option<i64>,
}

impl SequenceDefinition {
    pub fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(SEQUENCE_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    pub fn write(&self, path: &Path) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        std::fs::write(
            path.join(SEQUENCE_SIDECAR),
            serde_json::to_vec_pretty(self)?,
        )?;
        Ok(())
    }
}

impl CatalogStore {
    /// The sequence map, recovered from a poisoned lock the same way the
    /// `AUTOINCREMENT` map is: a panic cannot leave a single insert/update half
    /// applied.
    fn named_sequences(
        &self,
    ) -> MutexGuard<
        '_,
        std::collections::HashMap<String, std::collections::HashMap<String, SequenceDefinition>>,
    > {
        self.object_sequences
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Directory holding a sequence's sidecar.
    pub fn sequence_dir(&self, database: &str, schema: &str, name: &str) -> PathBuf {
        self.root()
            .join(normalize(database))
            .join(normalize(schema))
            .join(SEQUENCE_DIR)
            .join(normalize(name))
    }

    /// Store (or replace) a named sequence.
    pub async fn define_sequence(
        &self,
        database: &str,
        schema: &str,
        definition: SequenceDefinition,
        or_replace: bool,
        if_not_exists: bool,
    ) -> Result<SequenceDefinition, EmulatorError> {
        validate_path_identifier("database", database)?;
        validate_path_identifier("schema", schema)?;
        validate_path_identifier("sequence", &definition.name)?;
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        self.ensure_schema(database, schema).await?;
        let key = normalize(&definition.name);
        let schema_key = Self::view_key(database, schema);
        let directory = self.sequence_dir(database, schema, &definition.name);
        {
            let mut all = self.named_sequences();
            let sequences = all.entry(schema_key).or_default();
            match sequences.get(&key) {
                Some(existing) if if_not_exists => return Ok(existing.clone()),
                Some(_) if !or_replace => {
                    return Err(EmulatorError::ObjectExists(definition.name.clone()));
                }
                Some(_) | None => {}
            }
            sequences.insert(key, definition.clone());
        }
        if let Err(error) = definition.write(&directory) {
            self.drop_sequence(database, schema, &definition.name);
            return Err(error);
        }
        Ok(definition)
    }

    /// A named sequence, if the schema holds one with this name.
    pub fn sequence_definition(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Option<SequenceDefinition> {
        self.named_sequences()
            .get(&Self::view_key(database, schema))
            .and_then(|sequences| sequences.get(&normalize(name)))
            .cloned()
    }

    /// Every named sequence of a schema, ordered by name.
    pub fn sequence_definitions(&self, database: &str, schema: &str) -> Vec<SequenceDefinition> {
        let mut sequences = self
            .named_sequences()
            .get(&Self::view_key(database, schema))
            .map(|sequences| sequences.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        sequences.sort_by(|left, right| left.name.cmp(&right.name));
        sequences
    }

    /// Remove a named sequence. `true` when it existed.
    pub fn drop_sequence(&self, database: &str, schema: &str, name: &str) -> bool {
        let removed = self
            .named_sequences()
            .entry(Self::view_key(database, schema))
            .or_default()
            .remove(&normalize(name))
            .is_some();
        if removed {
            let _ = std::fs::remove_dir_all(self.sequence_dir(database, schema, name));
        }
        removed
    }

    /// Reserve `count` consecutive values of a named sequence.
    ///
    /// One lock covers the read, the arithmetic and the sidecar write, so two
    /// sessions cannot hand out the same value and the disk copy is never older
    /// than the answers already returned. The count is the number of rows the
    /// calling expression is evaluated against; distinct values are returned in
    /// row order.
    pub fn reserve_sequence_values(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        count: usize,
    ) -> Result<Vec<i64>, EmulatorError> {
        let mut all = self.named_sequences();
        let Some(sequences) = all.get_mut(&Self::view_key(database, schema)) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        let Some(current) = sequences.get_mut(&normalize(name)) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut next = Some(
            current
                .next_value
                .ok_or_else(|| sequence_exhausted(&current.name))?,
        );
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            let value = next.ok_or_else(|| sequence_exhausted(&current.name))?;
            values.push(value);
            next = value.checked_add(current.increment);
        }
        let updated = SequenceDefinition {
            next_value: next,
            last_altered: Some(chrono::Utc::now().timestamp_millis()),
            ..current.clone()
        };
        updated.write(&self.sequence_dir(database, schema, &updated.name))?;
        *current = updated;
        Ok(values)
    }

    pub(super) fn forget_schema_sequences(&self, database: &str, schema: &str) {
        self.named_sequences()
            .remove(&Self::view_key(database, schema));
    }

    pub(super) fn forget_database_sequences(&self, database: &str) {
        let prefix = format!("{}.", normalize(database));
        self.named_sequences()
            .retain(|key, _| !key.starts_with(&prefix));
    }

    pub(super) async fn load_sequences(&self) -> Result<(), EmulatorError> {
        let root = self.root().to_path_buf();
        if !root.is_dir() {
            return Ok(());
        }
        for database_entry in std::fs::read_dir(&root)? {
            let database_entry = database_entry?;
            if !database_entry.file_type()?.is_dir() {
                continue;
            }
            let database = database_entry.file_name().to_string_lossy().to_string();
            if database.starts_with('.') {
                continue;
            }
            for schema_entry in std::fs::read_dir(database_entry.path())? {
                let schema_entry = schema_entry?;
                if !schema_entry.file_type()?.is_dir() {
                    continue;
                }
                let schema = schema_entry.file_name().to_string_lossy().to_string();
                if schema.starts_with('.') || schema == normalize("information_schema") {
                    continue;
                }
                let directory = schema_entry.path().join(SEQUENCE_DIR);
                if !directory.is_dir() {
                    continue;
                }
                for sequence_entry in std::fs::read_dir(&directory)? {
                    let sequence_entry = sequence_entry?;
                    if !sequence_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let Some(definition) = SequenceDefinition::read(&sequence_entry.path()) else {
                        continue;
                    };
                    self.ensure_database(&database).await?;
                    self.ensure_schema(&database, &schema).await?;
                    self.named_sequences()
                        .entry(Self::view_key(&database, &schema))
                        .or_default()
                        .insert(normalize(&definition.name), definition);
                }
            }
        }
        Ok(())
    }
}

fn sequence_exhausted(name: &str) -> EmulatorError {
    EmulatorError::NumberOutOfRange(format!(
        "the sequence '{name}' has no values left in the 64-bit range"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_a_definition_through_its_sidecar() {
        let directory = tempfile::tempdir().unwrap();
        let definition = SequenceDefinition {
            name: "MY_SEQ".to_string(),
            start: 10,
            increment: 5,
            ordered: false,
            comment: Some("kept".to_string()),
            created_on: Some(1_600_000_000_000),
            last_altered: Some(1_600_000_000_000),
            next_value: Some(15),
        };
        definition.write(directory.path()).unwrap();
        let read = SequenceDefinition::read(directory.path()).expect("the sidecar parses");
        assert_eq!(read, definition);
    }
}
