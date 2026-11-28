//! Named file formats (`CREATE FILE FORMAT`).
//!
//! A named file format is a schema-scoped object holding parsing options, which
//! `COPY INTO` and stage references pick up by name (`FILE_FORMAT => 'name'`,
//! `FORMAT_NAME = 'name'`). It is stored as a sidecar next to the tables of its
//! schema, in a directory of its own so that a format never shows up as a table:
//!
//! ```text
//! <storage>/<database>/<schema>/.sfemu_file_formats/<name>/.sfemu_file_format.json
//! ```
//!
//! That is the convention `FUNCTION_DIR` established for schema-level sidecars.
//! The options themselves are [`StageFileFormat`], the same struct `CREATE STAGE`
//! writes, so there is one option model and one parser
//! (`engine/stage_file_format.rs`) behind both objects.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;

use super::{CatalogStore, StageFileFormat, normalize, validate_path_identifier};

/// Directory inside a schema holding one directory per named file format.
pub const FILE_FORMAT_DIR: &str = ".sfemu_file_formats";
/// Sidecar marking a format's directory and carrying its definition.
pub const FILE_FORMAT_SIDECAR: &str = ".sfemu_file_format.json";

/// A stored named file format.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileFormatDefinition {
    /// Snowflake display name (a quoted identifier keeps its case).
    pub name: String,
    /// The options the format carries, including its `TYPE`.
    pub format: StageFileFormat,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
}

impl FileFormatDefinition {
    pub fn file_type(&self) -> super::StageFileType {
        self.format.file_type
    }

    pub fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(FILE_FORMAT_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    pub fn write(&self, path: &Path) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        std::fs::write(
            path.join(FILE_FORMAT_SIDECAR),
            serde_json::to_vec_pretty(self)?,
        )?;
        Ok(())
    }
}

impl CatalogStore {
    /// Directory holding a file format's sidecar.
    pub fn file_format_dir(&self, database: &str, schema: &str, name: &str) -> PathBuf {
        self.root()
            .join(normalize(database))
            .join(normalize(schema))
            .join(FILE_FORMAT_DIR)
            .join(normalize(name))
    }

    /// Store (or replace) a named file format.
    pub async fn define_file_format(
        &self,
        database: &str,
        schema: &str,
        definition: FileFormatDefinition,
        or_replace: bool,
        if_not_exists: bool,
    ) -> Result<FileFormatDefinition, EmulatorError> {
        validate_path_identifier("database", database)?;
        validate_path_identifier("schema", schema)?;
        validate_path_identifier("file format", &definition.name)?;
        if normalize(schema) == crate::catalog::INFORMATION_SCHEMA_SCHEMA {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        self.ensure_schema(database, schema).await?;
        let key = normalize(&definition.name);
        let directory = self.file_format_dir(database, schema, &definition.name);
        {
            let mut all = self.file_formats.write().await;
            let formats = all.entry(Self::view_key(database, schema)).or_default();
            match formats.get(&key) {
                Some(existing) if if_not_exists => return Ok(existing.clone()),
                Some(_) if !or_replace => {
                    return Err(EmulatorError::Sql(format!(
                        "File format '{}' already exists.",
                        definition.name
                    )));
                }
                Some(_) | None => {}
            }
            formats.insert(key, definition.clone());
        }
        // `CREATE OR REPLACE` replaces the same directory's sidecar in place: the
        // name is the key, so removing the tree first could only lose the old
        // definition if the write failed.
        definition.write(&directory)?;
        Ok(definition)
    }

    /// A named file format, if the schema holds one with this name.
    pub async fn file_format_definition(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Option<FileFormatDefinition> {
        self.file_formats
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .and_then(|formats| formats.get(&normalize(name)))
            .cloned()
    }

    /// Every named file format of a schema, ordered by name.
    pub async fn file_format_definitions(
        &self,
        database: &str,
        schema: &str,
    ) -> Vec<FileFormatDefinition> {
        let mut formats = self
            .file_formats
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .map(|formats| formats.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        formats.sort_by(|left, right| left.name.cmp(&right.name));
        formats
    }

    /// Remove a named file format. `true` when it existed.
    pub async fn drop_file_format(&self, database: &str, schema: &str, name: &str) -> bool {
        let removed = self
            .file_formats
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .remove(&normalize(name))
            .is_some();
        if removed {
            let _ = std::fs::remove_dir_all(self.file_format_dir(database, schema, name));
        }
        removed
    }

    pub(super) async fn forget_schema_file_formats(&self, database: &str, schema: &str) {
        self.file_formats
            .write()
            .await
            .remove(&Self::view_key(database, schema));
    }

    pub(super) async fn forget_database_file_formats(&self, database: &str) {
        let prefix = format!("{}.", normalize(database));
        self.file_formats
            .write()
            .await
            .retain(|key, _| !key.starts_with(&prefix));
    }

    pub(super) async fn load_file_formats(&self) -> Result<(), EmulatorError> {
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
                if schema.starts_with('.') || schema == crate::catalog::INFORMATION_SCHEMA_SCHEMA {
                    continue;
                }
                let directory = schema_entry.path().join(FILE_FORMAT_DIR);
                if !directory.is_dir() {
                    continue;
                }
                for format_entry in std::fs::read_dir(&directory)? {
                    let format_entry = format_entry?;
                    if !format_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let Some(definition) = FileFormatDefinition::read(&format_entry.path()) else {
                        continue;
                    };
                    self.ensure_database(&database).await?;
                    self.ensure_schema(&database, &schema).await?;
                    self.file_formats
                        .write()
                        .await
                        .entry(Self::view_key(&database, &schema))
                        .or_default()
                        .insert(normalize(&definition.name), definition);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_a_definition_through_its_sidecar() {
        let directory = tempfile::tempdir().unwrap();
        let definition = FileFormatDefinition {
            name: "MY_FMT".to_string(),
            format: StageFileFormat {
                skip_header: 1,
                field_delimiter: Some("|".to_string()),
                ..StageFileFormat::default()
            },
            comment: Some("kept".to_string()),
            created_on: Some(1_600_000_000_000),
        };
        definition.write(directory.path()).unwrap();
        let read = FileFormatDefinition::read(directory.path()).expect("the sidecar parses");
        assert_eq!(read, definition);
        assert_eq!(read.file_type().as_str(), "CSV");
    }
}
