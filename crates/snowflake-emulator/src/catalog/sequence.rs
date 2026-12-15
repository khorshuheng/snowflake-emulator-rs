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
//! the one the next statement will continue from. A `NOORDER` sequence hands out
//! values from rotating cache blocks of 100 values, the way a live account's
//! allocation caches interleave; an `ORDER` sequence hands them out contiguously.

use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;

use super::{CatalogStore, collision_key, normalize, validate_path_identifier};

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
    /// Role that created the sequence.
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
    #[serde(default)]
    pub last_altered: Option<i64>,
    /// Next value to hand out (`ORDER`), or the next unallocated block base
    /// (`NOORDER`), or `None` once the 64-bit range is exhausted.
    pub next_value: Option<i64>,
    /// Outstanding cache blocks of a `NOORDER` sequence.
    #[serde(default)]
    pub(crate) cache: SequenceCache,
}

/// Number of values a `NOORDER` cache block hands out. Live reserves 100 values
/// per block, so `START 1 INCREMENT 2` moves from the block at 1 to 201.
pub(crate) const SEQUENCE_CACHE_VALUES: i64 = 100;
/// Live interleaves three cache blocks at once.
const SEQUENCE_CACHE_SLOTS: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SequenceCacheSlot {
    next: Option<i64>,
    remaining: i64,
}

impl Default for SequenceCacheSlot {
    fn default() -> Self {
        Self {
            next: None,
            remaining: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SequenceCache {
    #[serde(default)]
    slots: Vec<SequenceCacheSlot>,
    #[serde(default)]
    cursor: usize,
    /// Statement token whose calls reuse `last_slot`, so multiple `NEXTVAL`
    /// references in one statement draw from the same cache block.
    #[serde(skip)]
    last_statement: Option<u64>,
    #[serde(skip)]
    last_slot: usize,
}

impl Default for SequenceCache {
    fn default() -> Self {
        Self {
            slots: vec![SequenceCacheSlot::default(); SEQUENCE_CACHE_SLOTS],
            cursor: 0,
            last_statement: None,
            last_slot: 0,
        }
    }
}

/// Reserve `count` values from a sequence state.
///
/// `ORDER` sequences consume contiguous values from `next_value`. `NOORDER`
/// sequences rotate a three-slot cache of 100-value blocks: each allocation
/// takes one slot, allocating a fresh block from the high-water `next_value`
/// when the slot has too few values left. Unused values in a slot's replaced
/// block are skipped, which is what leaves the gaps a live `NOORDER` sequence
/// is documented not to rule out.
pub(crate) fn reserve_cache_values(
    next_value: &mut Option<i64>,
    increment: i64,
    ordered: bool,
    cache: &mut SequenceCache,
    statement: Option<u64>,
    count: usize,
) -> Option<Vec<i64>> {
    if count == 0 {
        return Some(Vec::new());
    }
    if ordered {
        let mut next = *next_value;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            let value = next?;
            values.push(value);
            next = value.checked_add(increment);
        }
        *next_value = next;
        return Some(values);
    }
    let mut candidate_next = *next_value;
    let mut candidate_cache = cache.clone();
    if candidate_cache.slots.len() < SEQUENCE_CACHE_SLOTS {
        candidate_cache
            .slots
            .resize(SEQUENCE_CACHE_SLOTS, SequenceCacheSlot::default());
    }
    let slot_index = match statement {
        Some(token) if candidate_cache.last_statement == Some(token) => candidate_cache.last_slot,
        Some(token) => {
            let index = candidate_cache.cursor % SEQUENCE_CACHE_SLOTS;
            candidate_cache.cursor = (index + 1) % SEQUENCE_CACHE_SLOTS;
            candidate_cache.last_statement = Some(token);
            candidate_cache.last_slot = index;
            index
        }
        None => {
            let index = candidate_cache.cursor % SEQUENCE_CACHE_SLOTS;
            candidate_cache.cursor = (index + 1) % SEQUENCE_CACHE_SLOTS;
            index
        }
    };
    let mut slot = candidate_cache.slots[slot_index].clone();
    let mut values = Vec::with_capacity(count);
    while values.len() < count {
        if slot.remaining == 0 || slot.next.is_none() {
            let base = candidate_next?;
            slot.next = Some(base);
            slot.remaining = SEQUENCE_CACHE_VALUES;
            candidate_next = SEQUENCE_CACHE_VALUES
                .checked_mul(increment)
                .and_then(|span| base.checked_add(span));
        }
        let mut current = slot.next?;
        while values.len() < count && slot.remaining > 0 {
            values.push(current);
            slot.remaining -= 1;
            match current.checked_add(increment) {
                Some(next) => {
                    current = next;
                    slot.next = if slot.remaining == 0 {
                        None
                    } else {
                        Some(current)
                    };
                }
                None => {
                    slot.next = None;
                    slot.remaining = 0;
                    if values.len() < count {
                        return None;
                    }
                }
            }
        }
    }
    candidate_cache.slots[slot_index] = slot;
    *next_value = candidate_next;
    *cache = candidate_cache;
    Some(values)
}

impl SequenceDefinition {
    pub fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(SEQUENCE_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    pub fn write(&self, path: &Path) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        // Write beside the sidecar and rename, so a crash mid-write leaves the
        // previous definition rather than a truncated JSON file.
        let temporary = path.join(format!("{SEQUENCE_SIDECAR}.tmp"));
        std::fs::write(&temporary, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(&temporary, path.join(SEQUENCE_SIDECAR))?;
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

    /// Directory holding a sequence's sidecar, named by its storage key.
    pub fn sequence_dir(&self, database: &str, schema: &str, key: &str) -> PathBuf {
        self.root()
            .join(normalize(database))
            .join(normalize(schema))
            .join(SEQUENCE_DIR)
            .join(normalize(key))
    }

    /// Store (or replace) a named sequence.
    ///
    /// The map holds sequences under a storage key like tables and views: a
    /// quoted spelling keeps its own key when it collides with another spelling
    /// of the folded name, and the definition's `name` is the exact display
    /// spelling resolution compares against. The sidecar write happens while the
    /// map lock is held, so a concurrent `NEXTVAL` cannot write a newer counter
    /// and then be overwritten by this create.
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
        if !self
            .schema_names(database)
            .await
            .iter()
            .any(|name| name == &normalize(schema))
        {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{database}.{schema}"
            )));
        }
        let schema_key = Self::view_key(database, schema);
        let folded = normalize(&definition.name);
        let mut all = self.named_sequences();
        let sequences = all.entry(schema_key).or_default();
        let key = match resolve_sequence_key(sequences, &definition.name) {
            Some(key) => {
                let existing = sequences
                    .get(&key)
                    .cloned()
                    .unwrap_or_else(|| definition.clone());
                if if_not_exists {
                    return Ok(existing);
                }
                if !or_replace {
                    return Err(EmulatorError::ObjectExists(definition.name.clone()));
                }
                key
            }
            None => {
                let key = if sequences.contains_key(&folded) {
                    collision_key(&folded, &definition.name)
                } else {
                    folded
                };
                if sequences.contains_key(&key) {
                    return Err(EmulatorError::ObjectExists(definition.name.clone()));
                }
                key
            }
        };
        let directory = self.sequence_dir(database, schema, &key);
        definition.write(&directory)?;
        sequences.insert(key, definition.clone());
        Ok(definition)
    }

    /// A named sequence, if the schema holds one with this exact spelling.
    pub fn sequence_definition(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Option<SequenceDefinition> {
        let all = self.named_sequences();
        let sequences = all.get(&Self::view_key(database, schema))?;
        let key = resolve_sequence_key(sequences, name)?;
        sequences.get(&key).cloned()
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
        let mut all = self.named_sequences();
        let Some(sequences) = all.get_mut(&Self::view_key(database, schema)) else {
            return false;
        };
        let Some(key) = resolve_sequence_key(sequences, name) else {
            return false;
        };
        sequences.remove(&key);
        let _ = std::fs::remove_dir_all(self.sequence_dir(database, schema, &key));
        true
    }

    /// Apply an `ALTER SEQUENCE` change, preserving the counter and writing the
    /// sidecar while the map lock is held so a concurrent `NEXTVAL` cannot slip
    /// between the read and the write.
    pub fn update_sequence(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        apply: impl FnOnce(&mut SequenceDefinition),
    ) -> Result<SequenceDefinition, EmulatorError> {
        validate_path_identifier("database", database)?;
        validate_path_identifier("schema", schema)?;
        validate_path_identifier("sequence", name)?;
        let mut all = self.named_sequences();
        let Some(sequences) = all.get_mut(&Self::view_key(database, schema)) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        let Some(key) = resolve_sequence_key(sequences, name) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        let Some(current) = sequences.get_mut(&key) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        let mut updated = current.clone();
        apply(&mut updated);
        updated.last_altered = Some(chrono::Utc::now().timestamp_millis());
        updated.write(&self.sequence_dir(database, schema, &key))?;
        *current = updated.clone();
        Ok(updated)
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
        statement: Option<u64>,
        count: usize,
    ) -> Result<Vec<i64>, EmulatorError> {
        let mut all = self.named_sequences();
        let Some(sequences) = all.get_mut(&Self::view_key(database, schema)) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        let Some(key) = resolve_sequence_key(sequences, name) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        let Some(current) = sequences.get_mut(&key) else {
            return Err(EmulatorError::SequenceNotFound(name.to_string()));
        };
        if count == 0 {
            return Ok(Vec::new());
        }
        if current.next_value.is_none() {
            return Err(sequence_exhausted(&current.name));
        }
        let mut next_value = current.next_value;
        let mut cache = current.cache.clone();
        let values = reserve_cache_values(
            &mut next_value,
            current.increment,
            current.ordered,
            &mut cache,
            statement,
            count,
        )
        .ok_or_else(|| sequence_exhausted(&current.name))?;
        let updated = SequenceDefinition {
            next_value,
            cache,
            last_altered: Some(chrono::Utc::now().timestamp_millis()),
            ..current.clone()
        };
        updated.write(&self.sequence_dir(database, schema, &key))?;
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
                    let key = sequence_entry.file_name().to_string_lossy().to_string();
                    self.named_sequences()
                        .entry(Self::view_key(&database, &schema))
                        .or_default()
                        .insert(normalize(&key), definition);
                }
            }
        }
        Ok(())
    }
}

/// The storage key whose stored spelling is exactly `display`, if one exists.
fn resolve_sequence_key(
    sequences: &std::collections::HashMap<String, SequenceDefinition>,
    display: &str,
) -> Option<String> {
    let folded = normalize(display);
    if sequences
        .get(&folded)
        .is_some_and(|definition| definition.name == display)
    {
        return Some(folded);
    }
    let key = collision_key(&folded, display);
    if sequences
        .get(&key)
        .is_some_and(|definition| definition.name == display)
    {
        return Some(key);
    }
    None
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
            owner: Some("PUBLIC".to_string()),
            created_on: Some(1_600_000_000_000),
            last_altered: Some(1_600_000_000_000),
            next_value: Some(15),
            cache: SequenceCache::default(),
        };
        definition.write(directory.path()).unwrap();
        let read = SequenceDefinition::read(directory.path()).expect("the sidecar parses");
        assert_eq!(read, definition);
    }
}
