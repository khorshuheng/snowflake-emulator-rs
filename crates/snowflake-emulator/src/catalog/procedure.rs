//! Stored procedure definitions.
//!
//! A procedure is stored as a sidecar file next to the tables of its schema:
//!
//! ```text
//! <storage>/<database>/<schema>/.sfemu_procedures/<procedure>/.sfemu_procedure.json
//! ```
//!
//! Like a function, a procedure is identified by *name plus argument types*
//! (`sql-reference/sql/create-procedure`), so one name directory holds every
//! overload. The body is kept as text and parsed and executed when called.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

use super::function::{
    FunctionReturn, signature_key as shared_signature_key, signature_type,
};

pub const PROCEDURE_SIDECAR: &str = ".sfemu_procedure.json";
pub const PROCEDURE_DIR: &str = ".sfemu_procedures";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ProcedureArgumentMode {
    #[default]
    In,
    Out,
}

impl ProcedureArgumentMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::In => "IN",
            Self::Out => "OUT",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcedureArgument {
    pub name: String,
    /// Snowflake's spelling of the declared type, for example `NUMBER(38,0)`.
    pub data_type: String,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub mode: ProcedureArgumentMode,
}

impl ProcedureArgument {
    /// `X NUMBER`: the argument as a signature prints it. Modes are not part of
    /// the signature (`DESCRIBE PROCEDURE` prints `(N NUMBER, M NUMBER)` for
    /// `(n NUMBER, m OUT NUMBER)`).
    pub fn signature(&self) -> String {
        format!("{} {}", self.name, signature_type(&self.data_type))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcedureDefinition {
    /// Snowflake display name (quoted identifiers keep their case).
    pub name: String,
    pub arguments: Vec<ProcedureArgument>,
    pub returns: FunctionReturn,
    /// The handler body, without its `'…'`/`$$…$$` delimiters when quoted.
    pub body: String,
    #[serde(default)]
    pub secure: bool,
    #[serde(default)]
    pub strict: bool,
    #[serde(default)]
    pub volatility: Option<String>,
    #[serde(default = "default_execute_as")]
    pub execute_as: String,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
    #[serde(default)]
    pub last_altered: Option<i64>,
}

fn default_execute_as() -> String {
    "OWNER".to_string()
}

impl ProcedureDefinition {
    /// Storage key: the name and the argument types, lower-cased.
    pub fn signature_key(&self) -> String {
        shared_signature_key(
            &self.name,
            self.arguments.iter().map(|item| &item.data_type),
        )
    }

    /// `(X NUMBER, Y NUMBER)`, as `DESCRIBE PROCEDURE` and
    /// `INFORMATION_SCHEMA.PROCEDURES.ARGUMENT_SIGNATURE` print it.
    pub fn signature_display(&self) -> String {
        format!(
            "({})",
            self.arguments
                .iter()
                .map(ProcedureArgument::signature)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    pub fn qualified_signature(&self) -> String {
        format!("{}{}", self.name, self.signature_display())
    }

    /// `name(NUMBER, OUT VARCHAR, DEFAULT NUMBER) RETURN type`: the `arguments`
    /// column of `SHOW USER PROCEDURES`.
    pub fn show_arguments(&self) -> String {
        let arguments = self
            .arguments
            .iter()
            .map(|argument| {
                let data_type = signature_type(&argument.data_type);
                match argument.mode {
                    ProcedureArgumentMode::In => match argument.default {
                        Some(_) => format!("DEFAULT {data_type}"),
                        None => data_type,
                    },
                    ProcedureArgumentMode::Out => format!("OUT {data_type}"),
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

    /// The `returns` property of `DESCRIBE PROCEDURE`: a scalar keeps its
    /// declared type (with numeric precision expanded like a live account, but
    /// no default VARCHAR length), a table prints `TABLE (COL TYPE)`.
    pub fn returns_display(&self) -> String {
        match &self.returns {
            FunctionReturn::Scalar { data_type } => procedure_scalar_display(data_type),
            FunctionReturn::Table { columns } => format!(
                "TABLE ({})",
                columns
                    .iter()
                    .map(|column| format!("{} {}", column.name, signature_type(&column.data_type)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    /// `INFORMATION_SCHEMA.PROCEDURES.DATA_TYPE`: the live view reports the
    /// default text length (134217728) rather than the bare `VARCHAR`.
    pub fn info_data_type(&self) -> String {
        match &self.returns {
            FunctionReturn::Scalar { data_type } => {
                if data_type == "VARCHAR(16777216)" {
                    "VARCHAR(134217728)".to_string()
                } else {
                    procedure_scalar_display(data_type)
                }
            }
            FunctionReturn::Table { columns } => format!(
                "TABLE ({})",
                columns
                    .iter()
                    .map(|column| format!("{} {}", column.name, signature_type(&column.data_type)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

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

    /// Stamp an alteration, as [`super::FunctionDefinition::touch`].
    pub fn touch(&mut self) {
        let now = chrono::Utc::now().timestamp_millis();
        let floor = self.created_on.map(|created| created + 1).unwrap_or(now);
        self.last_altered = Some(now.max(floor));
    }

    pub fn read_all(path: &Path) -> Vec<Self> {
        let Ok(contents) = std::fs::read_to_string(path.join(PROCEDURE_SIDECAR)) else {
            return Vec::new();
        };
        serde_json::from_str(&contents).unwrap_or_default()
    }

    pub fn write_all(path: &Path, definitions: &[Self]) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        let temporary = path.join(format!("{PROCEDURE_SIDECAR}.tmp"));
        std::fs::write(&temporary, serde_json::to_vec_pretty(definitions)?)?;
        std::fs::rename(&temporary, path.join(PROCEDURE_SIDECAR))?;
        Ok(())
    }
}

fn procedure_scalar_display(data_type: &str) -> String {
    if data_type == "VARCHAR(16777216)" {
        return "VARCHAR".to_string();
    }
    if data_type == "BINARY(8388608)" {
        return "BINARY".to_string();
    }
    data_type.to_string()
}

pub fn parsed_signature_key(name: &str, argument_types: &[SnowflakeType]) -> String {
    let arguments = argument_types
        .iter()
        .map(|data_type| data_type.signature_type().to_lowercase())
        .collect::<Vec<_>>()
        .join(",");
    format!("{}({arguments})", name.to_lowercase())
}
