//! View definitions.
//!
//! A view is stored as a sidecar file next to the tables of its schema:
//!
//! ```text
//! <storage>/<database>/<schema>/<view>/.sfemu_view.json
//! ```
//!
//! The view's SQL is kept as text and expanded when it is referenced, so a view
//! sees the tables as they are *now* — dropping or replacing a base table is
//! reflected by the next query, as in Snowflake.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;

pub const VIEW_SIDECAR: &str = ".sfemu_view.json";

/// A stored view.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ViewDefinition {
    /// Snowflake display name (quoted identifiers keep their case).
    pub name: String,
    /// The `SELECT` that defines the view.
    pub sql: String,
    /// Column names from `CREATE VIEW v (a, b) AS …`, when given.
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub secure: bool,
    #[serde(default)]
    pub created_on: Option<i64>,
}

impl ViewDefinition {
    pub fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(VIEW_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    pub fn write(&self, path: &Path) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        std::fs::write(path.join(VIEW_SIDECAR), serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }
}
