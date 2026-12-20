//! Statement scanner for stored procedures: `CREATE`/`DROP`/`ALTER`/`SHOW`/
//! `DESCRIBE`/`COMMENT ON PROCEDURE`.
//!
//! `sqlparser` has no `CREATE PROCEDURE` grammar for the Snowflake dialect, so
//! the statement head is read from the text before parsing, as functions are.
//! The body is kept as text and parsed/executed when called.

// ALTER PROCEDURE and COMMENT ON PROCEDURE parsing is retained for a future
// task but not wired into the dispatch; the subset rejects both statements.
#![allow(dead_code)]

use datafusion::sql::sqlparser::ast::ObjectName;

use super::function_parse::{
    FunctionScope, ParsedColumn, ParsedReturn, Scanner, parse_type, split_default,
};
use super::stage::strip_leading_comments;
use super::text_scan::split_top_level_commas;
use crate::catalog::{ProcedureArgumentMode, ProcedureDefinition};
use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

const MAX_DEFINITION_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcedureCommand {
    Create,
    Drop,
    Alter,
    CommentOn,
    Show,
    ShowUser,
    Describe,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedCreateProcedure {
    pub(crate) or_replace: bool,
    pub(crate) or_alter: bool,
    pub(crate) if_not_exists: bool,
    pub(crate) secure: bool,
    pub(crate) temporary: bool,
    pub(crate) strict: bool,
    pub(crate) volatility: Option<String>,
    pub(crate) execute_as: String,
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<ParsedProcedureArgument>,
    pub(crate) returns: ParsedReturn,
    pub(crate) comment: Option<String>,
    pub(crate) body: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedProcedureArgument {
    pub(crate) name: String,
    pub(crate) data_type: SnowflakeType,
    pub(crate) default: Option<String>,
    pub(crate) mode: ProcedureArgumentMode,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedDropProcedure {
    pub(crate) if_exists: bool,
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<SnowflakeType>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ProcedureTarget {
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<SnowflakeType>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ProcedureAlteration {
    Comment(String),
    UnsetComment,
    ExecuteAs(String),
    Rename(ObjectName),
    Ignored,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedAlterProcedure {
    pub(crate) if_exists: bool,
    pub(crate) target: ProcedureTarget,
    pub(crate) alteration: ProcedureAlteration,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedDescribeProcedure {
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<SnowflakeType>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedShowProcedures {
    pub(crate) like: Option<String>,
    pub(crate) scope: FunctionScope,
}

impl ParsedShowProcedures {
    pub(crate) fn names_database(&self) -> bool {
        match &self.scope {
            FunctionScope::Schema { database, .. } => database.is_some(),
            FunctionScope::Database { database } => database.is_some(),
            FunctionScope::Account => false,
        }
    }

    pub(crate) fn names_schema(&self) -> bool {
        matches!(
            &self.scope,
            FunctionScope::Schema {
                schema: Some(_),
                ..
            }
        )
    }
}

pub(crate) fn classify(sql: &str) -> Option<ProcedureCommand> {
    let text = strip_leading_comments(sql).trim_start();
    let head = text
        .chars()
        .take_while(|character| !character.is_whitespace())
        .collect::<String>();
    if !matches!(
        head.to_uppercase().as_str(),
        "CREATE" | "DROP" | "ALTER" | "COMMENT" | "SHOW" | "DESC" | "DESCRIBE"
    ) {
        return None;
    }
    let mut scanner = Scanner::new(text);
    if scanner.take_keyword("SHOW") {
        if scanner.take_keyword("USER") {
            return scanner
                .take_keyword("PROCEDURES")
                .then_some(ProcedureCommand::ShowUser);
        }
        return scanner
            .take_keyword("PROCEDURES")
            .then_some(ProcedureCommand::Show);
    }
    if scanner.take_keyword("DESC") || scanner.take_keyword("DESCRIBE") {
        return scanner
            .take_keyword("PROCEDURE")
            .then_some(ProcedureCommand::Describe);
    }
    if scanner.take_keyword("DROP") {
        return scanner
            .take_keyword("PROCEDURE")
            .then_some(ProcedureCommand::Drop);
    }
    if scanner.take_keyword("ALTER") {
        return scanner
            .take_keyword("PROCEDURE")
            .then_some(ProcedureCommand::Alter);
    }
    if scanner.take_keyword("COMMENT") {
        if !scanner.take_keyword("ON") || !scanner.take_keyword("PROCEDURE") {
            return None;
        }
        return Some(ProcedureCommand::CommentOn);
    }
    if !scanner.take_keyword("CREATE") {
        return None;
    }
    if scanner.take_keyword("OR") {
        let _ = scanner.take_keyword("REPLACE") || scanner.take_keyword("ALTER");
    }
    loop {
        if scanner.take_keyword("TEMP")
            || scanner.take_keyword("TEMPORARY")
            || scanner.take_keyword("SECURE")
            || scanner.take_keyword("EXTERNAL")
        {
            continue;
        }
        break;
    }
    scanner
        .take_keyword("PROCEDURE")
        .then_some(ProcedureCommand::Create)
}

pub(crate) fn parse_create(sql: &str) -> Result<ParsedCreateProcedure, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("CREATE")?;
    let mut or_replace = false;
    let mut or_alter = false;
    if scanner.take_keyword("OR") {
        if scanner.take_keyword("REPLACE") {
            or_replace = true;
        } else if scanner.take_keyword("ALTER") {
            or_alter = true;
        } else {
            return Err(scanner.unexpected("in CREATE PROCEDURE"));
        }
    }
    let mut temporary = false;
    let mut secure = false;
    let mut external = false;
    loop {
        if scanner.take_keyword("TEMP") || scanner.take_keyword("TEMPORARY") {
            temporary = true;
        } else if scanner.take_keyword("SECURE") {
            secure = true;
        } else if scanner.take_keyword("EXTERNAL") {
            external = true;
        } else {
            break;
        }
    }
    scanner.expect_keyword("PROCEDURE")?;
    if external {
        return Err(EmulatorError::Unsupported(
            "external procedures are not supported by this emulator".to_string(),
        ));
    }
    let if_not_exists = scanner.take_keywords(&["IF", "NOT", "EXISTS"]);
    if (or_replace || or_alter) && if_not_exists {
        return Err(EmulatorError::IncompatibleCreateOptions);
    }
    let name = scanner.take_object_name()?;
    let arguments_text = scanner.take_group()?;
    let mut arguments = Vec::new();
    for item in split_top_level_commas(&arguments_text) {
        let (head, default) = split_default(item);
        let mut item_scanner = Scanner::new(head);
        let arg_name = item_scanner.take_identifier()?;
        let mode = if item_scanner.take_keyword("IN") || item_scanner.take_keyword("INPUT") {
            ProcedureArgumentMode::In
        } else if item_scanner.take_keyword("OUT") || item_scanner.take_keyword("OUTPUT") {
            ProcedureArgumentMode::Out
        } else {
            ProcedureArgumentMode::In
        };
        let data_type = parse_type(item_scanner.rest())?;
        arguments.push(ParsedProcedureArgument {
            name: arg_name,
            data_type,
            default,
            mode,
        });
    }
    let mut optional: Option<&str> = None;
    for argument in &arguments {
        match (&argument.default, optional) {
            (Some(_), _) => optional = optional.or(Some(&argument.name)),
            (None, Some(first)) => {
                return Err(EmulatorError::Sql(format!(
                    "required argument {} cannot follow optional argument {first}",
                    argument.name
                )));
            }
            (None, None) => {}
        }
    }
    let _ = scanner.take_keywords(&["COPY", "GRANTS"]);
    scanner.expect_keyword("RETURNS")?;
    let returns = if scanner.take_keyword("TABLE") {
        let columns_text = scanner.take_group()?;
        let mut columns = Vec::new();
        for item in split_top_level_commas(&columns_text) {
            let mut item_scanner = Scanner::new(item);
            let column_name = item_scanner.take_identifier()?;
            let data_type = parse_type(item_scanner.rest())?;
            columns.push(ParsedColumn {
                name: column_name,
                data_type,
            });
        }
        ParsedReturn::Table(columns)
    } else {
        let type_text = scanner.take_before_clause();
        if type_text.is_empty() {
            return Err(EmulatorError::Sql(
                "RETURNS requires a data type or TABLE (...)".to_string(),
            ));
        }
        ParsedReturn::Scalar(parse_type(&type_text)?)
    };
    let mut strict = false;
    let mut volatility: Option<String> = None;
    let mut comment = None;
    let mut execute_as = "OWNER".to_string();
    loop {
        if scanner.take_keyword("AS") {
            break;
        }
        if scanner.take_keywords(&["COPY", "GRANTS"]) {
            continue;
        }
        if scanner.take_keyword("NULL") || scanner.take_keywords(&["NOT", "NULL"]) {
            continue;
        }
        if scanner.take_keyword("LANGUAGE") {
            let language = scanner.take_identifier()?;
            if !language.eq_ignore_ascii_case("SQL") {
                return Err(language_error(&language));
            }
            continue;
        }
        if scanner.take_keywords(&["CALLED", "ON", "NULL", "INPUT"]) {
            continue;
        }
        if scanner.take_keywords(&["RETURNS", "NULL", "ON", "NULL", "INPUT"])
            || scanner.take_keyword("STRICT")
        {
            strict = true;
            continue;
        }
        if scanner.take_keyword("VOLATILE") {
            volatility = Some("VOLATILE".to_string());
            continue;
        }
        if scanner.take_keyword("IMMUTABLE") {
            volatility = Some("IMMUTABLE".to_string());
            continue;
        }
        if scanner.take_keyword("COMMENT") {
            scanner.expect_char('=')?;
            comment = Some(scanner.take_string()?);
            continue;
        }
        if scanner.take_keyword("EXECUTE") {
            scanner.expect_keyword("AS")?;
            execute_as = if scanner.take_keyword("OWNER") {
                "OWNER".to_string()
            } else if scanner.take_keyword("CALLER") {
                "CALLER".to_string()
            } else if scanner.take_keyword("RESTRICTED") {
                scanner.expect_keyword("CALLER")?;
                "RESTRICTED CALLER".to_string()
            } else {
                return Err(scanner.unexpected("after EXECUTE AS"));
            };
            continue;
        }
        if scanner.take_keyword("COPY") {
            if scanner.take_keyword("GRANTS") {
                continue;
            }
            scanner.expect_char('=')?;
            let value = scanner.take_group()?;
            if !value.trim().eq_ignore_ascii_case("GRANTS") {
                return Err(EmulatorError::Sql(format!(
                    "unexpected COPY {value} in CREATE PROCEDURE"
                )));
            }
            continue;
        }
        for clause in [
            "HANDLER",
            "RUNTIME_VERSION",
            "IMPORTS",
            "PACKAGES",
            "API_INTEGRATION",
            "SECRETS",
            "TARGET_PATH",
            "EXTERNAL_ACCESS_INTEGRATIONS",
            "ARTIFACT_REPOSITORY",
        ] {
            if scanner.take_keyword(clause) {
                return Err(EmulatorError::Unsupported(format!(
                    "{clause} is not supported by this emulator: only a SQL (Snowflake Scripting) procedure handler is supported"
                )));
            }
        }
        return Err(scanner.unexpected("in CREATE PROCEDURE"));
    }
    scanner.skip_trivia();
    let rest = scanner.rest();
    let body = if rest.starts_with('\'') || rest.starts_with('$') {
        let body = scanner.take_string()?;
        scanner.expect_end("CREATE PROCEDURE")?;
        body
    } else {
        let mut body = rest.trim().to_string();
        if body.ends_with(';') {
            body.pop();
            body = body.trim_end().to_string();
        }
        body
    };
    if body.len() > MAX_DEFINITION_BYTES {
        return Err(EmulatorError::Sql(format!(
            "the procedure definition is limited to {MAX_DEFINITION_BYTES} bytes"
        )));
    }
    Ok(ParsedCreateProcedure {
        or_replace,
        or_alter,
        if_not_exists,
        secure,
        temporary,
        strict,
        volatility,
        execute_as,
        name,
        arguments,
        returns,
        comment,
        body,
    })
}

fn language_error(language: &str) -> EmulatorError {
    let named = match language.to_uppercase().as_str() {
        "JAVA" => Some("Java"),
        "SCALA" => Some("Scala"),
        "PYTHON" => Some("Python"),
        "JAVASCRIPT" => Some("JavaScript"),
        _ => None,
    };
    match named {
        Some(named) => EmulatorError::Unsupported(format!(
            "{named} stored procedures are not supported by this emulator; only a SQL (Snowflake Scripting) handler is"
        )),
        None => EmulatorError::Unsupported(format!(
            "handler language '{language}' is not supported by this emulator; only a SQL (Snowflake Scripting) handler is"
        )),
    }
}

pub(crate) fn parse_drop(sql: &str) -> Result<ParsedDropProcedure, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("DROP")?;
    scanner.expect_keyword("PROCEDURE")?;
    let if_exists = scanner.take_keywords(&["IF", "EXISTS"]);
    let name = scanner.take_object_name()?;
    let arguments = take_signature_types(&mut scanner)?;
    scanner.expect_end("DROP PROCEDURE")?;
    Ok(ParsedDropProcedure {
        if_exists,
        name,
        arguments,
    })
}

fn take_signature_types(scanner: &mut Scanner<'_>) -> Result<Vec<SnowflakeType>, EmulatorError> {
    let arguments_text = scanner.take_group()?;
    let mut arguments = Vec::new();
    for item in split_top_level_commas(&arguments_text) {
        arguments.push(parse_type(item)?);
    }
    Ok(arguments)
}

fn take_target(scanner: &mut Scanner<'_>) -> Result<ProcedureTarget, EmulatorError> {
    let name = scanner.take_object_name()?;
    let arguments = take_signature_types(scanner)?;
    Ok(ProcedureTarget { name, arguments })
}

pub(crate) fn parse_alter(sql: &str) -> Result<ParsedAlterProcedure, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("ALTER")?;
    scanner.expect_keyword("PROCEDURE")?;
    let if_exists = scanner.take_keywords(&["IF", "EXISTS"]);
    let target = take_target(&mut scanner)?;
    if scanner.take_keyword("RENAME") {
        scanner.expect_keyword("TO")?;
        let new_name = scanner.take_object_name()?;
        scanner.expect_end("ALTER PROCEDURE")?;
        return Ok(ParsedAlterProcedure {
            if_exists,
            target,
            alteration: ProcedureAlteration::Rename(new_name),
        });
    }
    if scanner.take_keyword("UNSET") {
        scanner.expect_keyword("COMMENT")?;
        scanner.expect_end("ALTER PROCEDURE")?;
        return Ok(ParsedAlterProcedure {
            if_exists,
            target,
            alteration: ProcedureAlteration::UnsetComment,
        });
    }
    if scanner.take_keyword("EXECUTE") {
        scanner.expect_keyword("AS")?;
        let execute_as = if scanner.take_keyword("OWNER") {
            "OWNER".to_string()
        } else if scanner.take_keyword("CALLER") {
            "CALLER".to_string()
        } else if scanner.take_keyword("RESTRICTED") {
            scanner.expect_keyword("CALLER")?;
            "RESTRICTED CALLER".to_string()
        } else {
            return Err(scanner.unexpected("after EXECUTE AS"));
        };
        scanner.expect_end("ALTER PROCEDURE")?;
        return Ok(ParsedAlterProcedure {
            if_exists,
            target,
            alteration: ProcedureAlteration::ExecuteAs(execute_as),
        });
    }
    if scanner.take_keyword("SET") {
        if scanner.take_keyword("COMMENT") {
            scanner.expect_char('=')?;
            let comment = scanner.take_string()?;
            scanner.expect_end("ALTER PROCEDURE")?;
            return Ok(ParsedAlterProcedure {
                if_exists,
                target,
                alteration: ProcedureAlteration::Comment(comment),
            });
        }
        if scanner.take_keyword("SECURE") {
            scanner.expect_end("ALTER PROCEDURE")?;
            return Ok(ParsedAlterProcedure {
                if_exists,
                target,
                alteration: ProcedureAlteration::Ignored,
            });
        }
        let _option = scanner.take_identifier()?;
        scanner.expect_char('=')?;
        scanner.take_property_value()?;
        scanner.expect_end("ALTER PROCEDURE")?;
        return Ok(ParsedAlterProcedure {
            if_exists,
            target,
            alteration: ProcedureAlteration::Ignored,
        });
    }
    Err(scanner.unexpected("in ALTER PROCEDURE"))
}

pub(crate) fn parse_comment_on(sql: &str) -> Result<ParsedAlterProcedure, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("COMMENT")?;
    scanner.expect_keyword("ON")?;
    scanner.expect_keyword("PROCEDURE")?;
    let target = take_target(&mut scanner)?;
    scanner.expect_keyword("IS")?;
    let comment = scanner.take_string()?;
    scanner.expect_end("COMMENT ON PROCEDURE")?;
    Ok(ParsedAlterProcedure {
        if_exists: false,
        target,
        alteration: ProcedureAlteration::Comment(comment),
    })
}

pub(crate) fn parse_describe(sql: &str) -> Result<ParsedDescribeProcedure, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    if !scanner.take_keyword("DESC") {
        scanner.expect_keyword("DESCRIBE")?;
    }
    scanner.expect_keyword("PROCEDURE")?;
    let name = scanner.take_object_name()?;
    let arguments = take_signature_types(&mut scanner)?;
    scanner.expect_end("DESCRIBE PROCEDURE")?;
    Ok(ParsedDescribeProcedure { name, arguments })
}

pub(crate) fn parse_show(sql: &str) -> Result<ParsedShowProcedures, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("SHOW")?;
    let _ = scanner.take_keyword("USER");
    scanner.expect_keyword("PROCEDURES")?;
    let like = if scanner.take_keyword("LIKE") {
        Some(scanner.take_string()?)
    } else {
        None
    };
    let scope = if scanner.take_keyword("IN") {
        if scanner.take_keyword("SCHEMA") {
            let name = scanner.take_optional_object_name()?;
            let (database, schema) = match name.as_slice() {
                [] => (None, None),
                [schema] => (None, Some(schema.clone())),
                [database, schema] => (Some(database.clone()), Some(schema.clone())),
                _ => return Err(EmulatorError::InvalidIdentifier(name.join("."))),
            };
            FunctionScope::Schema { database, schema }
        } else if scanner.take_keyword("DATABASE") {
            FunctionScope::Database {
                database: scanner.take_optional_object_name()?.first().cloned(),
            }
        } else if scanner.take_keyword("ACCOUNT") {
            FunctionScope::Account
        } else {
            return Err(scanner.unexpected("in SHOW PROCEDURES"));
        }
    } else {
        FunctionScope::Schema {
            database: None,
            schema: None,
        }
    };
    scanner.expect_end("SHOW PROCEDURES")?;
    Ok(ParsedShowProcedures { like, scope })
}

/// Whether `sql` is an anonymous `CALL ( … )`.
pub(crate) fn anonymous_call(sql: &str) -> bool {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    if !scanner.take_keyword("CALL") {
        return false;
    }
    scanner.skip_trivia();
    scanner.rest().starts_with('(')
}

/// Whether `sql` is a top-level `CALL` carrying an `INTO` clause, which is only
/// allowed inside a scripting block.
pub(crate) fn top_level_call_into(sql: &str) -> bool {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    if !scanner.take_keyword("CALL") {
        return false;
    }
    // Find a top-level INTO in the remainder, ignoring quoted text.
    let rest = scanner.rest();
    let characters: Vec<char> = rest.chars().collect();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut index = 0usize;
    while index < characters.len() {
        let character = characters[index];
        if let Some(inner) = quote {
            if character == inner {
                if characters.get(index + 1) == Some(&inner) {
                    index += 2;
                    continue;
                }
                quote = None;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => quote = Some(character),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0
            && character.eq_ignore_ascii_case(&'i')
            && keyword_at(&characters, index, "INTO")
        {
            return true;
        }
        index += 1;
    }
    false
}

/// Build the stored definition from a parsed `CREATE PROCEDURE`.
pub(crate) fn definition_from_parsed(parsed: &ParsedCreateProcedure) -> ProcedureDefinition {
    let returns = match &parsed.returns {
        ParsedReturn::Scalar(data_type) => crate::catalog::FunctionReturn::Scalar {
            data_type: data_type.sql_type(),
        },
        ParsedReturn::Table(columns) => crate::catalog::FunctionReturn::Table {
            columns: columns
                .iter()
                .map(|column| crate::catalog::FunctionColumn {
                    name: column.name.clone(),
                    data_type: column.data_type.sql_type(),
                })
                .collect(),
        },
    };
    let now = chrono::Utc::now().timestamp_millis();
    ProcedureDefinition {
        name: crate::model::ident::display_object_last(&parsed.name),
        arguments: parsed
            .arguments
            .iter()
            .map(|argument| crate::catalog::ProcedureArgument {
                name: argument.name.clone(),
                data_type: argument.data_type.sql_type(),
                default: argument.default.clone(),
                mode: argument.mode,
            })
            .collect(),
        returns,
        body: parsed.body.clone(),
        secure: parsed.secure,
        strict: parsed.strict,
        volatility: parsed.volatility.clone(),
        execute_as: parsed.execute_as.clone(),
        comment: parsed.comment.clone(),
        created_on: Some(now),
        last_altered: Some(now),
    }
}

fn keyword_at(characters: &[char], index: usize, keyword: &str) -> bool {
    let expected: Vec<char> = keyword.chars().collect();
    if index + expected.len() > characters.len() {
        return false;
    }
    if index > 0
        && (characters[index - 1].is_alphanumeric() || characters[index - 1] == '_')
    {
        return false;
    }
    for (offset, expected) in expected.iter().enumerate() {
        if !characters[index + offset].eq_ignore_ascii_case(expected) {
            return false;
        }
    }
    !characters
        .get(index + expected.len())
        .is_some_and(|character| character.is_alphanumeric() || *character == '_')
}
