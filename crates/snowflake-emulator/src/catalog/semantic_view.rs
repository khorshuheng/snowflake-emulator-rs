//! Semantic view definitions.
//!
//! A semantic view names logical tables (and how they join), plus the facts,
//! dimensions and metrics a query can ask for
//! (<https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view>). The
//! definition is stored as a sidecar next to the schema's tables and expanded when
//! `SEMANTIC_VIEW(...)` is queried.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;

pub const SEMANTIC_VIEW_SIDECAR: &str = ".sfemu_semantic_view.json";

/// A table the semantic view exposes, with the alias its expressions use.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LogicalTable {
    pub alias: String,
    /// The object as written, resolved at query time.
    pub table: String,
    #[serde(default)]
    pub primary_key: Vec<String>,
}

/// `alias (columns) REFERENCES other (columns)`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Relationship {
    #[serde(default)]
    pub name: Option<String>,
    pub from_alias: String,
    pub from_columns: Vec<String>,
    pub to_alias: String,
    pub to_columns: Vec<String>,
}

/// A fact, dimension or metric: `alias.name AS <sql expression>`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NamedDefinition {
    /// The logical table the expression belongs to.
    pub owner: String,
    pub name: String,
    pub expr: String,
}

/// A stored semantic view.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct SemanticViewDefinition {
    pub name: String,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub tables: Vec<LogicalTable>,
    #[serde(default)]
    pub relationships: Vec<Relationship>,
    #[serde(default)]
    pub facts: Vec<NamedDefinition>,
    #[serde(default)]
    pub dimensions: Vec<NamedDefinition>,
    #[serde(default)]
    pub metrics: Vec<NamedDefinition>,
    #[serde(default)]
    pub created_on: Option<i64>,
}

impl SemanticViewDefinition {
    pub fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(SEMANTIC_VIEW_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    pub fn write(&self, path: &Path) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        std::fs::write(
            path.join(SEMANTIC_VIEW_SIDECAR),
            serde_json::to_vec_pretty(self)?,
        )?;
        Ok(())
    }

    /// A named definition of any kind, by name (optionally `alias.name`).
    pub fn definition(&self, name: &str) -> Option<&NamedDefinition> {
        let (owner, bare) = match name.split_once('.') {
            Some((owner, bare)) => (Some(owner), bare),
            None => (None, name),
        };
        self.facts
            .iter()
            .chain(&self.dimensions)
            .chain(&self.metrics)
            .find(|definition| {
                definition.name.eq_ignore_ascii_case(bare)
                    && owner.is_none_or(|owner| definition.owner.eq_ignore_ascii_case(owner))
            })
    }
}
