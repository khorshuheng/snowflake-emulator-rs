//! User-defined function definitions.
//!
//! A function is stored as a sidecar file next to the tables of its schema:
//!
//! ```text
//! <storage>/<database>/<schema>/.sfemu_functions/<function>/.sfemu_function.json
//! ```
//!
//! The directory holding the sidecars is dot-prefixed so the table, view and
//! semantic-view loaders skip it: those walk the same schema directory and
//! ignore every entry whose name starts with a dot.
//!
//! The file holds every overload of one name, because a function is identified
//! by *name plus argument types* (`sql-reference/sql/create-function`), not by
//! name alone — the one structural difference from a view sidecar. Callers key
//! into the list with [`FunctionDefinition::signature_key`].
//!
//! The body is kept as text and resolved when the function is called, so a
//! function sees its base tables as they are at call time, like a view.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

pub const FUNCTION_SIDECAR: &str = ".sfemu_function.json";

/// Directory, inside a schema, holding the function sidecars.
pub const FUNCTION_DIR: &str = ".sfemu_functions";

/// A stored user-defined function.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FunctionDefinition {
    /// Snowflake display name (quoted identifiers keep their case).
    pub name: String,
    pub arguments: Vec<FunctionArgument>,
    pub returns: FunctionReturn,
    /// The handler body, without its `'…'`/`$$…$$` delimiters.
    pub body: String,
    #[serde(default)]
    pub secure: bool,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FunctionArgument {
    /// The name as written; quoted identifiers keep their case.
    pub name: String,
    /// Snowflake's spelling of the declared type, for example `NUMBER(38,0)`.
    pub data_type: String,
    /// The `DEFAULT` expression, rendered as written.
    #[serde(default)]
    pub default: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum FunctionReturn {
    Scalar { data_type: String },
    Table { columns: Vec<FunctionColumn> },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FunctionColumn {
    pub name: String,
    pub data_type: String,
}

impl FunctionArgument {
    /// `a NUMBER(38,0)`, as `DESCRIBE FUNCTION` prints it.
    pub fn display(&self) -> String {
        format!("{} {}", self.name, self.data_type)
    }
}

impl FunctionReturn {
    /// The `returns` row of `DESCRIBE FUNCTION`.
    pub fn display(&self) -> String {
        match self {
            Self::Scalar { data_type } => data_type.clone(),
            Self::Table { columns } => format!(
                "TABLE ({})",
                columns
                    .iter()
                    .map(|column| format!("{} {}", column.name, column.data_type))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    pub fn is_table(&self) -> bool {
        matches!(self, Self::Table { .. })
    }
}

impl FunctionDefinition {
    /// Storage key: the name and the argument types, lower-cased.
    ///
    /// `NUMBER` and `NUMBER(38,0)` reduce to the same key, which is what makes
    /// `DESC FUNCTION multiply(number, number)` find a function declared with
    /// `NUMBER(38,0)` (the page's own example).
    pub fn signature_key(&self) -> String {
        signature_key(
            &self.name,
            self.arguments.iter().map(|item| &item.data_type),
        )
    }

    /// `(a NUMBER(38,0), b VARCHAR)`, as `DESCRIBE FUNCTION` prints it.
    pub fn signature_display(&self) -> String {
        format!(
            "({})",
            self.arguments
                .iter()
                .map(FunctionArgument::display)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// `name(a NUMBER(38,0))`: the whole signature, for error messages.
    pub fn qualified_signature(&self) -> String {
        format!("{}{}", self.name, self.signature_display())
    }

    /// `name(NUMBER(38,0), VARCHAR)`: the signature without argument names,
    /// the form `DROP FUNCTION` and `SHOW … FUNCTIONS` use.
    pub fn call_signature(&self) -> String {
        format!(
            "{}({})",
            self.name,
            self.arguments
                .iter()
                .map(|item| item.data_type.clone())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// The lowest and highest number of arguments a call may pass, accounting
    /// for the optional ones.
    pub fn arity_range(&self) -> (usize, usize) {
        let required = self
            .arguments
            .iter()
            .filter(|argument| argument.default.is_none())
            .count();
        (required, self.arguments.len())
    }

    /// Read the overloads stored for one function name.
    pub fn read_all(path: &Path) -> Vec<Self> {
        let Ok(contents) = std::fs::read_to_string(path.join(FUNCTION_SIDECAR)) else {
            return Vec::new();
        };
        serde_json::from_str(&contents).unwrap_or_default()
    }

    /// Rewrite the overload list of one function name.
    ///
    /// The write goes to a temporary file in the same directory and is then
    /// renamed over the sidecar: a crash mid-write leaves the previous list
    /// intact, where a direct `fs::write` would leave invalid JSON and lose
    /// every overload of that name ([`Self::read_all`] treats it as empty).
    pub fn write_all(path: &Path, definitions: &[Self]) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        let temporary = path.join(format!("{FUNCTION_SIDECAR}.tmp"));
        std::fs::write(&temporary, serde_json::to_vec_pretty(definitions)?)?;
        std::fs::rename(&temporary, path.join(FUNCTION_SIDECAR))?;
        Ok(())
    }
}

/// Storage key for a name and a list of declared argument types.
pub fn signature_key<'a>(
    name: &str,
    argument_types: impl IntoIterator<Item = &'a String>,
) -> String {
    let arguments = argument_types
        .into_iter()
        .map(|data_type| data_type.to_lowercase())
        .collect::<Vec<_>>()
        .join(",");
    format!("{}({arguments})", name.to_lowercase())
}

/// Storage key for a name and parsed argument types, as `DROP`/`DESCRIBE` write
/// them.
pub fn parsed_signature_key(name: &str, argument_types: &[SnowflakeType]) -> String {
    let arguments = argument_types
        .iter()
        .map(|data_type| data_type.sql_type().to_lowercase())
        .collect::<Vec<_>>()
        .join(",");
    format!("{}({arguments})", name.to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition(name: &str, argument_types: &[&str]) -> FunctionDefinition {
        FunctionDefinition {
            name: name.to_string(),
            arguments: argument_types
                .iter()
                .enumerate()
                .map(|(index, data_type)| FunctionArgument {
                    name: format!("arg{index}"),
                    data_type: (*data_type).to_string(),
                    default: None,
                })
                .collect(),
            returns: FunctionReturn::Scalar {
                data_type: "NUMBER(38,0)".to_string(),
            },
            body: "1".to_string(),
            secure: false,
            comment: None,
            created_on: None,
        }
    }

    #[test]
    fn a_signature_key_ignores_case() {
        assert_eq!(
            definition("AddOne", &["NUMBER(38,0)"]).signature_key(),
            "addone(number(38,0))"
        );
        assert_eq!(
            parsed_signature_key(
                "addone",
                &[SnowflakeType::Number {
                    precision: 38,
                    scale: 0
                }]
            ),
            "addone(number(38,0))"
        );
    }

    #[test]
    fn a_signature_distinguishes_argument_types() {
        assert_ne!(
            definition("f", &["NUMBER(38,0)"]).signature_key(),
            definition("f", &["NUMBER(38,0)", "VARCHAR"]).signature_key()
        );
    }

    #[test]
    fn arity_range_counts_optional_arguments() {
        let mut with_default = definition("f", &["NUMBER(38,0)", "VARCHAR"]);
        with_default.arguments[1].default = Some("'x'".to_string());
        assert_eq!(with_default.arity_range(), (1, 2));
        assert_eq!(definition("f", &["NUMBER(38,0)"]).arity_range(), (1, 1));
    }

    #[test]
    fn displays_the_forms_the_commands_print() {
        let mut definition = definition("f", &["NUMBER(38,0)", "VARCHAR"]);
        definition.arguments[0].name = "a".to_string();
        definition.arguments[1].name = "b".to_string();
        assert_eq!(
            definition.signature_display(),
            "(a NUMBER(38,0), b VARCHAR)"
        );
        assert_eq!(definition.call_signature(), "f(NUMBER(38,0), VARCHAR)");
        assert_eq!(
            definition.qualified_signature(),
            "f(a NUMBER(38,0), b VARCHAR)"
        );
    }

    #[test]
    fn writing_leaves_one_sidecar_and_no_temporary() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let path = directory.path().join("f");
        let first = definition("f", &["NUMBER(38,0)"]);
        let second = definition("f", &["VARCHAR"]);
        FunctionDefinition::write_all(&path, std::slice::from_ref(&first))
            .expect("the first write");
        FunctionDefinition::write_all(&path, &[first.clone(), second.clone()])
            .expect("the rewrite");
        let entries = std::fs::read_dir(&path)
            .expect("the directory is readable")
            .map(|entry| {
                entry
                    .expect("an entry")
                    .file_name()
                    .to_string_lossy()
                    .to_string()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            entries,
            vec![FUNCTION_SIDECAR.to_string()],
            "no .tmp survives"
        );
        assert_eq!(FunctionDefinition::read_all(&path), vec![first, second]);
    }

    #[test]
    fn a_table_return_displays_its_columns() {
        let returns = FunctionReturn::Table {
            columns: vec![FunctionColumn {
                name: "seq".to_string(),
                data_type: "NUMBER(38,0)".to_string(),
            }],
        };
        assert_eq!(returns.display(), "TABLE (seq NUMBER(38,0))");
        assert!(returns.is_table());
    }
}
