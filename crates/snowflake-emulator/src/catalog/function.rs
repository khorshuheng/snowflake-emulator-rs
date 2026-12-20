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
    /// The `MEMOIZABLE` clause. Accepted and reported; the emulator runs the
    /// body on every call, so the cache the clause promises does not exist.
    #[serde(default)]
    pub memoizable: bool,
    /// `RETURNS NULL ON NULL INPUT` / `STRICT`. Accepted and ignored, as a live
    /// account does; `INFORMATION_SCHEMA.FUNCTIONS.IS_NULL_CALL` reports `NO`
    /// for it, which is the only place it shows.
    #[serde(default)]
    pub strict: bool,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
    /// Last time `ALTER FUNCTION`/`COMMENT ON` touched the definition.
    #[serde(default)]
    pub last_altered: Option<i64>,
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
    /// `X NUMBER`: the argument as a signature prints it.
    pub fn signature(&self) -> String {
        format!("{} {}", self.name, signature_type(&self.data_type))
    }
}

impl FunctionReturn {
    /// The `returns` row of `DESCRIBE FUNCTION`.
    ///
    /// A scalar keeps the declared type (`NUMBER(10,2)`); a table's columns are
    /// normalized like a signature, which is what a live account prints:
    /// `TABLE (SEQ NUMBER, LABEL VARCHAR)` for columns declared
    /// `NUMBER(38,0)`/`VARCHAR(10)`.
    pub fn display(&self) -> String {
        match self {
            Self::Scalar { data_type } => data_type.clone(),
            Self::Table { columns } => format!(
                "TABLE ({})",
                columns
                    .iter()
                    .map(|column| format!("{} {}", column.name, signature_type(&column.data_type)))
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
    /// A function is identified by `name(argument types)` and the type
    /// constraints are not part of it: a live account rejects
    /// `f(NUMBER(20,4))` after `f(NUMBER(10,2))` with `Object 'F' already
    /// exists`, and `DESC FUNCTION f(NUMBER)` finds either. The stored text keeps
    /// the declaration, so the key normalizes through [`signature_type`].
    pub fn signature_key(&self) -> String {
        signature_key(
            &self.name,
            self.arguments.iter().map(|item| &item.data_type),
        )
    }

    /// `(X NUMBER, Y NUMBER)`, as `DESCRIBE FUNCTION` and
    /// `INFORMATION_SCHEMA.FUNCTIONS.ARGUMENT_SIGNATURE` print it: argument
    /// names folded like identifiers, types without their constraints.
    pub fn signature_display(&self) -> String {
        format!(
            "({})",
            self.arguments
                .iter()
                .map(FunctionArgument::signature)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// `name(X NUMBER)`: the whole signature, for error messages.
    pub fn qualified_signature(&self) -> String {
        format!("{}{}", self.name, self.signature_display())
    }

    /// `name(NUMBER, DEFAULT NUMBER) RETURN NUMBER`: the `arguments` column of
    /// `SHOW USER FUNCTIONS`. A `RETURNS TABLE` function ends with its declared
    /// columns instead of a type.
    pub fn show_arguments(&self) -> String {
        let arguments = self
            .arguments
            .iter()
            .map(|argument| {
                let data_type = signature_type(&argument.data_type);
                match argument.default {
                    Some(_) => format!("DEFAULT {data_type}"),
                    None => data_type,
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let returns = match &self.returns {
            FunctionReturn::Scalar { data_type } => signature_type(data_type),
            FunctionReturn::Table { columns } => format!(
                "TABLE ({})",
                columns
                    .iter()
                    .map(|column| format!("{} {}", column.name, signature_type(&column.data_type)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        format!("{}({arguments}) RETURN {returns}", self.name)
    }

    /// `name(NUMBER, NUMBER)`, without argument names or return type: the sort
    /// order of a listing.
    pub fn call_signature(&self) -> String {
        format!(
            "{}({})",
            self.name,
            self.arguments
                .iter()
                .map(|item| signature_type(&item.data_type))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// Stamp an alteration. The value is bumped past `created_on`, so a rename in
    /// the same millisecond as the create still reads as "altered since".
    pub fn touch(&mut self) {
        let now = chrono::Utc::now().timestamp_millis();
        let floor = self.created_on.map(|created| created + 1).unwrap_or(now);
        self.last_altered = Some(now.max(floor));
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

/// A stored type text back to a type, for callers outside this module (the
/// information schema reports a return type's precision and length).
pub fn parse_type_text_public(data_type: &str) -> Option<SnowflakeType> {
    parse_type_text(data_type)
}

/// The constraint-free form of a declared type, from its rendered text.
pub(crate) fn signature_type(data_type: &str) -> String {
    match parse_type_text(data_type) {
        Some(parsed) => parsed.signature_type(),
        None => data_type.to_uppercase(),
    }
}

/// A stored type text (`NUMBER(10,2)`, `VARCHAR(16777216)`) back to its type.
fn parse_type_text(text: &str) -> Option<SnowflakeType> {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    let mut parser = Parser::new(&SnowflakeDialect {}).try_with_sql(text).ok()?;
    let data_type = parser.parse_data_type().ok()?;
    SnowflakeType::from_sql(&data_type).ok()
}

/// Storage key for a name and a list of declared argument types.
pub fn signature_key<'a>(
    name: &str,
    argument_types: impl IntoIterator<Item = &'a String>,
) -> String {
    let arguments = argument_types
        .into_iter()
        .map(|data_type| signature_type(data_type).to_lowercase())
        .collect::<Vec<_>>()
        .join(",");
    format!("{}({arguments})", name.to_lowercase())
}

/// Storage key for a name and parsed argument types, as `DROP`/`DESCRIBE` write
/// them.
pub fn parsed_signature_key(name: &str, argument_types: &[SnowflakeType]) -> String {
    let arguments = argument_types
        .iter()
        .map(|data_type| data_type.signature_type().to_lowercase())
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
            memoizable: false,
            strict: false,
            comment: None,
            created_on: None,
            last_altered: None,
        }
    }

    #[test]
    fn a_signature_key_ignores_case() {
        assert_eq!(
            definition("AddOne", &["NUMBER(38,0)"]).signature_key(),
            "addone(number)"
        );
        assert_eq!(
            parsed_signature_key(
                "addone",
                &[SnowflakeType::Number {
                    precision: 38,
                    scale: 0
                }]
            ),
            "addone(number)"
        );
    }

    #[test]
    fn a_signature_key_drops_the_constraints() {
        // A live account: creating `f(NUMBER(20,4))` after `f(NUMBER(10,2))`
        // fails with `Object 'F' already exists`, and `VARCHAR(10)`/`VARCHAR(20)`
        // collapse the same way.
        assert_eq!(
            definition("f", &["NUMBER(10,2)"]).signature_key(),
            definition("f", &["NUMBER(38,0)"]).signature_key()
        );
        assert_eq!(
            definition("f", &["VARCHAR(10)"]).signature_key(),
            definition("f", &["VARCHAR(16777216)"]).signature_key()
        );
        assert_eq!(
            definition("f", &["BINARY(10)"]).signature_key(),
            definition("f", &["BINARY(8388608)"]).signature_key()
        );
        // Verified on a live account: `TIMESTAMP_NTZ(3)` and `(9)` are one
        // signature ("Object 'TS3(X TIMESTAMP_NTZ):NUMBER(38,0)' already
        // exists"), and `DESC FUNCTION` prints `(X TIME)` for `TIME(3)`.
        assert_eq!(
            definition("f", &["TIMESTAMP_NTZ(3)"]).signature_key(),
            definition("f", &["TIMESTAMP_NTZ(9)"]).signature_key()
        );
        assert_eq!(
            definition("f", &["TIME(3)"]).signature_key(),
            definition("f", &["TIME(9)"]).signature_key()
        );
        // A different number of arguments, or a different base type, is a
        // different signature.
        assert_ne!(
            definition("f", &["NUMBER(10,2)"]).signature_key(),
            definition("f", &["NUMBER(10,2)", "VARCHAR"]).signature_key()
        );
        assert_ne!(
            definition("f", &["DATE"]).signature_key(),
            definition("f", &["NUMBER"]).signature_key()
        );
    }

    #[test]
    fn displays_the_forms_the_commands_print() {
        let mut definition = definition("f", &["NUMBER(10,2)", "VARCHAR(10)"]);
        definition.arguments[0].name = "A".to_string();
        definition.arguments[1].name = "B".to_string();
        // `DESC FUNCTION`: names folded, constraints dropped, argument types only.
        assert_eq!(definition.signature_display(), "(A NUMBER, B VARCHAR)");
        // `SHOW USER FUNCTIONS.arguments`: `NAME(types) RETURN type`.
        assert_eq!(
            definition.show_arguments(),
            "f(NUMBER, VARCHAR) RETURN NUMBER"
        );
        definition.arguments[1].default = Some("'x'".to_string());
        assert_eq!(
            definition.show_arguments(),
            "f(NUMBER, DEFAULT VARCHAR) RETURN NUMBER"
        );
        assert_eq!(definition.call_signature(), "f(NUMBER, VARCHAR)");
        assert_eq!(definition.qualified_signature(), "f(A NUMBER, B VARCHAR)");
    }

    #[test]
    fn a_table_return_shows_its_columns_in_the_arguments_column() {
        let mut definition = definition("tf", &["NUMBER"]);
        definition.returns = FunctionReturn::Table {
            columns: vec![
                FunctionColumn {
                    name: "SEQ".to_string(),
                    data_type: "NUMBER(38,0)".to_string(),
                },
                FunctionColumn {
                    name: "V".to_string(),
                    data_type: "VARCHAR(16777216)".to_string(),
                },
            ],
        };
        // A live account: `TF(NUMBER) RETURN TABLE (SEQ NUMBER, V VARCHAR)`.
        assert_eq!(
            definition.show_arguments(),
            "tf(NUMBER) RETURN TABLE (SEQ NUMBER, V VARCHAR)"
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
        // `DESC FUNCTION.returns`: column types are normalized like a signature.
        assert_eq!(returns.display(), "TABLE (seq NUMBER)");
        assert!(returns.is_table());
    }
}
