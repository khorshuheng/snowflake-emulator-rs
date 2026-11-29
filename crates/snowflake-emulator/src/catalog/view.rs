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

/// Whether a name can be written as an unquoted identifier: a leading letter or
/// underscore, then letters, digits, `_` or `$` — the shape Snowflake accepts
/// without quotes (`sql-reference/identifiers-syntax`).
fn is_bare_identifier(name: &str) -> bool {
    let mut characters = name.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    (first.is_alphabetic() || first == '_')
        && characters
            .all(|character| character.is_alphanumeric() || character == '_' || character == '$')
}

impl ViewDefinition {
    /// The definition text to report: the statement as issued, or the one this
    /// definition stands for when the text was not recorded.
    ///
    /// The fallback names the view the way the reference rules resolve it — a name
    /// that is not a bare identifier is quoted, so `"a b"` stays one identifier
    /// rather than two.
    pub fn definition_text(&self) -> String {
        self.text.clone().unwrap_or_else(|| {
            let name = if is_bare_identifier(&self.name) {
                self.name.clone()
            } else {
                crate::model::ident::quote(&self.name).to_string()
            };
            format!("create view {name} as {}", self.sql)
        })
    }
}

/// A stored view.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ViewDefinition {
    /// Snowflake display name (quoted identifiers keep their case).
    pub name: String,
    /// The body the view expands to, as the planner needs it: qualified to the
    /// view's own schema, so an unqualified reference resolves against the schema
    /// that holds the view and not against the caller's.
    pub sql: String,
    /// The `CREATE VIEW` statement as issued, which is what `SHOW VIEWS`' `text`
    /// column and `INFORMATION_SCHEMA.VIEWS.VIEW_DEFINITION` report.
    ///
    /// Measured on a live account: `create view vw_unq as select  1  +  1 as c`
    /// is reported with its own spacing, its own identifier case, and unqualified
    /// — the stored body above is neither, because it is what the planner needs.
    /// A sidecar without this field is defined by its body, and reports the
    /// synthesised statement.
    #[serde(default)]
    pub text: Option<String>,
    /// Column names from `CREATE VIEW v (a, b) AS …`, when given.
    ///
    /// These are the *storage* spellings (lower-cased), which is what a reference
    /// to the view resolves against. The Snowflake-visible spelling of each one is
    /// in [`Self::column_display`].
    #[serde(default)]
    pub columns: Vec<String>,
    /// `true` when the view was written with an explicit column list.
    ///
    /// Only a declared list *renames* the body's columns; the names derived from
    /// the body are a convenience for `SELECT *` and for the count check, and the
    /// body's own expression names are the ones Snowflake reports.
    #[serde(default)]
    pub columns_declared: bool,
    /// Snowflake-visible spelling of each entry in [`Self::columns`].
    ///
    /// A quoted alias is reported as written, so the storage form loses
    /// information the client can see: `CREATE VIEW v AS SELECT 1 AS "out col"`
    /// is `out col`, not `OUT COL`. Empty when the sidecar predates the field, in
    /// which case the display is derived from the storage name.
    #[serde(default)]
    pub column_display: Vec<String>,
    /// The SQL type text of each output column, recorded at creation.
    ///
    /// A view's shape is its body's, so it cannot be recomputed from the sidecar
    /// alone; `INFORMATION_SCHEMA.COLUMNS` has no planner, so the types are kept
    /// here. Empty when the sidecar predates the field, in which case `SHOW COLUMNS
    /// IN VIEW` still plans the body.
    #[serde(default)]
    pub column_types: Vec<String>,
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
