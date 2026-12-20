//! `CREATE`/`DROP`/`SHOW`/`DESCRIBE FUNCTION` for SQL handlers.
//!
//! `sqlparser` 0.62 has no `CREATE FUNCTION` grammar for the Snowflake dialect —
//! [`Parser::parse_create_function`] dispatches only for Hive, Postgres,
//! Generic, DuckDB and BigQuery — so the statement is recognised from the text
//! before parsing, in the same way as `PUT`/`GET` and `CREATE SEMANTIC VIEW`.
//! Only the head is scanned here: the body is kept as text and handed to the
//! dialect parser at call time (`docs/user-defined-functions.md` §5.1).
//!
//! This module is deliberately the *grammar* and nothing else. It knows the
//! statements Snowflake documents in `sql-reference/sql/create-function`, which
//! clauses the emulator rejects, and where the body ends. Storing a definition
//! is [`crate::catalog::FunctionDefinition`]'s job; resolving and evaluating one
//! belongs to the rewrite that calls it.
//!
//! Scope is the SQL handler. A handler in another language, an external
//! function, an aggregate function and the clauses that only exist to run
//! foreign code are rejected by name, so the caller sees what is missing rather
//! than `expected an object type after CREATE`.

use datafusion::sql::sqlparser::ast::{Ident, ObjectName, ObjectNamePart};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;

use super::stage::strip_leading_comments;
use super::text_scan::{byte_offset, matching_paren, split_top_level_commas};
use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

/// Snowflake's limit on a single function definition
/// (`sql-reference/sql/create-function`, "General usage notes").
const MAX_DEFINITION_BYTES: usize = 1024 * 1024;

/// Words that begin a clause after the data type, and therefore end it. `AS`
/// introduces the body, so it is one of them.
const CLAUSE_KEYWORDS: &[&str] = &[
    "AS",
    "CALLED",
    "COMMENT",
    "COPY",
    "EXECUTE",
    "EXTERNAL_ACCESS_INTEGRATIONS",
    "HANDLER",
    "IMMUTABLE",
    "IMPORTS",
    "LANGUAGE",
    "MEMOIZABLE",
    "NOT",
    "NULL",
    "PACKAGES",
    "RETURNS",
    "RUNTIME_VERSION",
    "SECRETS",
    "STRICT",
    "TARGET_PATH",
    "VOLATILE",
];

/// Which function statement the text is. `None` means "not a function
/// statement", so the caller can let `sqlparser` handle it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FunctionCommand {
    Create,
    Drop,
    Alter,
    CommentOn,
    Show,
    ShowUser,
    Describe,
}

/// Modifiers between `CREATE` and `FUNCTION`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Modifiers {
    or_replace: bool,
    or_alter: bool,
    temporary: bool,
    secure: bool,
    aggregate: bool,
    external: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedCreateFunction {
    pub(crate) or_replace: bool,
    pub(crate) or_alter: bool,
    pub(crate) if_not_exists: bool,
    pub(crate) secure: bool,
    pub(crate) temporary: bool,
    pub(crate) memoizable: bool,
    pub(crate) strict: bool,
    pub(crate) copy_grants: bool,
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<ParsedArgument>,
    pub(crate) returns: ParsedReturn,
    pub(crate) comment: Option<String>,
    pub(crate) body: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedArgument {
    /// The name as written; quoted identifiers keep their case.
    pub(crate) name: String,
    pub(crate) data_type: SnowflakeType,
    /// The `DEFAULT` expression, rendered as written.
    pub(crate) default: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ParsedReturn {
    Scalar(SnowflakeType),
    Table(Vec<ParsedColumn>),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedColumn {
    pub(crate) name: String,
    pub(crate) data_type: SnowflakeType,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedDropFunction {
    pub(crate) if_exists: bool,
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<SnowflakeType>,
}

/// One overload a statement names by its signature.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FunctionTarget {
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<SnowflakeType>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FunctionAlteration {
    /// `SET COMMENT = '…'` (and `COMMENT ON FUNCTION … IS '…'`).
    Comment(String),
    /// `SET SECURE`.
    Secure,
    /// `RENAME TO <name>`.
    Rename(ObjectName),
    /// `SET LOG_LEVEL|TRACE_LEVEL|MAX_BATCH_ROWS = …`: accepted, records nothing.
    Ignored,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedAlterFunction {
    pub(crate) target: FunctionTarget,
    pub(crate) alteration: FunctionAlteration,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedDescribeFunction {
    pub(crate) name: ObjectName,
    pub(crate) arguments: Vec<SnowflakeType>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FunctionScope {
    Schema {
        database: Option<String>,
        schema: Option<String>,
    },
    Database {
        database: Option<String>,
    },
    Account,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedShowFunctions {
    pub(crate) like: Option<String>,
    pub(crate) scope: FunctionScope,
}

impl ParsedShowFunctions {
    /// Whether the statement named a database, so the caller can tell a named
    /// namespace that must exist from the session's own.
    pub(crate) fn names_database(&self) -> bool {
        match &self.scope {
            FunctionScope::Schema { database, .. } => database.is_some(),
            FunctionScope::Database { database } => database.is_some(),
            FunctionScope::Account => false,
        }
    }

    /// Whether the statement named a schema.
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

/// Which function statement `sql` is, if any.
///
/// The leading word is checked before a [`Scanner`] exists, because this runs on
/// *every* statement and a scanner allocates a `Vec<char>` of the whole text —
/// the same reason `stage::parse_text_command` only tokenizes a `PUT`/`GET`.
pub(crate) fn classify(sql: &str) -> Option<FunctionCommand> {
    let text = strip_leading_comments(sql).trim_start();
    if !starts_with_function_head(text) {
        return None;
    }
    let mut scanner = Scanner::new(text);
    if scanner.take_keyword("SHOW") {
        if scanner.take_keyword("USER") {
            return scanner
                .take_keyword("FUNCTIONS")
                .then_some(FunctionCommand::ShowUser);
        }
        return scanner
            .take_keyword("FUNCTIONS")
            .then_some(FunctionCommand::Show);
    }
    if scanner.take_keyword("DESC") || scanner.take_keyword("DESCRIBE") {
        return scanner
            .take_keyword("FUNCTION")
            .then_some(FunctionCommand::Describe);
    }
    if scanner.take_keyword("DROP") {
        return scanner
            .take_keyword("FUNCTION")
            .then_some(FunctionCommand::Drop);
    }
    if scanner.take_keyword("ALTER") {
        return scanner
            .take_keyword("FUNCTION")
            .then_some(FunctionCommand::Alter);
    }
    if scanner.take_keyword("COMMENT") {
        if !scanner.take_keyword("ON") || !scanner.take_keyword("FUNCTION") {
            return None;
        }
        return Some(FunctionCommand::CommentOn);
    }
    if !scanner.take_keyword("CREATE") {
        return None;
    }
    let _ = take_modifiers(&mut scanner);
    scanner
        .take_keyword("FUNCTION")
        .then_some(FunctionCommand::Create)
}

fn starts_with_function_head(text: &str) -> bool {
    let head = text
        .chars()
        .take_while(|character| !character.is_whitespace())
        .collect::<String>();
    matches!(
        head.to_uppercase().as_str(),
        "CREATE" | "DROP" | "ALTER" | "COMMENT" | "SHOW" | "DESC" | "DESCRIBE"
    )
}

fn take_modifiers(scanner: &mut Scanner<'_>) -> Modifiers {
    let mut modifiers = Modifiers::default();
    if scanner.take_keyword("OR") {
        if scanner.take_keyword("REPLACE") {
            modifiers.or_replace = true;
        } else if scanner.take_keyword("ALTER") {
            modifiers.or_alter = true;
        }
    }
    // Snowflake orders these `[TEMP|TEMPORARY] [SECURE]`, but a scanner that
    // accepts them in any order costs nothing and rejects nothing valid.
    loop {
        if scanner.take_keyword("TEMP") || scanner.take_keyword("TEMPORARY") {
            modifiers.temporary = true;
        } else if scanner.take_keyword("SECURE") {
            modifiers.secure = true;
        } else if scanner.take_keyword("AGGREGATE") {
            modifiers.aggregate = true;
        } else if scanner.take_keyword("EXTERNAL") {
            modifiers.external = true;
        } else {
            return modifiers;
        }
    }
}

pub(crate) fn parse_create(sql: &str) -> Result<ParsedCreateFunction, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("CREATE")?;
    let modifiers = take_modifiers(&mut scanner);
    if modifiers.external {
        return Err(EmulatorError::Unsupported(
            "external functions are not supported by this emulator".to_string(),
        ));
    }
    if modifiers.aggregate {
        return Err(EmulatorError::Unsupported(
            "user-defined aggregate functions are not supported by this emulator".to_string(),
        ));
    }
    scanner.expect_keyword("FUNCTION")?;

    let if_not_exists = scanner.take_keywords(&["IF", "NOT", "EXISTS"]);
    if modifiers.or_replace && if_not_exists {
        return Err(EmulatorError::Sql(
            "CREATE OR REPLACE and IF NOT EXISTS are mutually exclusive".to_string(),
        ));
    }

    let name = scanner.take_object_name()?;
    let arguments_text = scanner.take_group()?;
    let mut arguments = Vec::new();
    for item in split_top_level_commas(&arguments_text) {
        let (head, default) = split_default(item);
        let mut item_scanner = Scanner::new(head);
        let name = item_scanner.take_identifier()?;
        let data_type = parse_type(item_scanner.rest())?;
        arguments.push(ParsedArgument {
            name,
            data_type,
            default,
        });
    }

    // `udf-stored-procedure-arguments`: optional arguments come last. A live
    // account refuses the create with `000946 … required argument B cannot
    // follow optional argument A`.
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

    let copy_grants = scanner.take_keywords(&["COPY", "GRANTS"]);

    scanner.expect_keyword("RETURNS")?;
    let returns = if scanner.take_keyword("TABLE") {
        let columns_text = scanner.take_group()?;
        let mut columns = Vec::new();
        for item in split_top_level_commas(&columns_text) {
            let mut item_scanner = Scanner::new(item);
            let name = item_scanner.take_identifier()?;
            let data_type = parse_type(item_scanner.rest())?;
            columns.push(ParsedColumn { name, data_type });
        }
        if columns.is_empty() {
            return Err(EmulatorError::Sql(
                "RETURNS TABLE requires at least one column".to_string(),
            ));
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

    let mut copy_grants_seen = copy_grants;
    let mut memoizable = false;
    let mut strict = false;
    let mut comment = None;
    loop {
        if scanner.take_keyword("AS") {
            break;
        }
        if scanner.take_keywords(&["COPY", "GRANTS"]) {
            copy_grants_seen = true;
            continue;
        }
        // `[ [ NOT ] NULL ]`: the page states the clause is not enforced for SQL
        // UDFs, so it is accepted and ignored rather than rejected.
        if scanner.take_keyword("NULL") || scanner.take_keywords(&["NOT", "NULL"]) {
            continue;
        }
        if scanner.take_keyword("LANGUAGE") {
            let language = scanner.take_identifier()?;
            if !language.eq_ignore_ascii_case("SQL") {
                return Err(handler_language_error(&language));
            }
            continue;
        }
        if scanner.take_keywords(&["CALLED", "ON", "NULL", "INPUT"]) {
            continue;
        }
        // `RETURNS NULL ON NULL INPUT (STRICT)` is accepted and ignored. The
        // page says it "is not supported for SQL UDFs" and that they always
        // receive NULLs; a live account agrees on the behaviour (a STRICT
        // function whose body is `coalesce(x, 42)` returns 42 for NULL, and
        // `INFORMATION_SCHEMA.FUNCTIONS.IS_NULL_CALL` reports NO) while still
        // accepting the syntax. Rejecting it would refuse a working statement.
        if scanner.take_keywords(&["RETURNS", "NULL", "ON", "NULL", "INPUT"])
            || scanner.take_keyword("STRICT")
        {
            // Recorded for `IS_NULL_CALL`, ignored at the call site.
            strict = true;
            continue;
        }
        if scanner.take_keyword("VOLATILE") || scanner.take_keyword("IMMUTABLE") {
            continue;
        }
        // `MEMOIZABLE` is accepted and reported (`is_memoizable = 'Y'`), as a
        // live account does. It asks for a per-query result cache; the emulator
        // runs the body on every call, so only the performance is missing.
        if scanner.take_keyword("MEMOIZABLE") {
            memoizable = true;
            continue;
        }
        if scanner.take_keyword("COMMENT") {
            scanner.expect_char('=')?;
            comment = Some(scanner.take_string()?);
            continue;
        }
        // `COPY = ( GRANTS )` is the pre-2021 spelling of `COPY GRANTS`.
        if scanner.take_keyword("COPY") {
            if scanner.take_keyword("GRANTS") {
                copy_grants_seen = true;
                continue;
            }
            scanner.expect_char('=')?;
            let value = scanner.take_group()?;
            if !value.trim().eq_ignore_ascii_case("GRANTS") {
                return Err(EmulatorError::Sql(format!(
                    "unexpected COPY {value} in CREATE FUNCTION"
                )));
            }
            copy_grants_seen = true;
            continue;
        }
        return Err(scanner.unexpected("in CREATE FUNCTION"));
    }

    let body = scanner.take_string()?;
    if body.len() > MAX_DEFINITION_BYTES {
        return Err(EmulatorError::Sql(format!(
            "the function definition is limited to {MAX_DEFINITION_BYTES} bytes"
        )));
    }
    scanner.expect_end("CREATE FUNCTION")?;

    Ok(ParsedCreateFunction {
        or_replace: modifiers.or_replace,
        or_alter: modifiers.or_alter,
        if_not_exists,
        secure: modifiers.secure,
        temporary: modifiers.temporary,
        memoizable,
        strict,
        copy_grants: copy_grants_seen,
        name,
        arguments,
        returns,
        comment,
        body,
    })
}

pub(crate) fn parse_drop(sql: &str) -> Result<ParsedDropFunction, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("DROP")?;
    scanner.expect_keyword("FUNCTION")?;
    let if_exists = scanner.take_keywords(&["IF", "EXISTS"]);
    let name = scanner.take_object_name()?;
    let arguments_text = scanner.take_group()?;
    let mut arguments = Vec::new();
    for item in split_top_level_commas(&arguments_text) {
        arguments.push(parse_type(item)?);
    }
    scanner.expect_end("DROP FUNCTION")?;
    Ok(ParsedDropFunction {
        if_exists,
        name,
        arguments,
    })
}

/// `ALTER FUNCTION …` — `SET COMMENT`, `SET SECURE`, `RENAME TO`.
pub(crate) fn parse_alter(sql: &str) -> Result<ParsedAlterFunction, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("ALTER")?;
    scanner.expect_keyword("FUNCTION")?;
    let target = scanner.take_function_target()?;
    if scanner.take_keyword("SET") {
        if scanner.take_keyword("COMMENT") {
            scanner.expect_char('=')?;
            let comment = scanner.take_string()?;
            scanner.expect_end("ALTER FUNCTION")?;
            return Ok(ParsedAlterFunction {
                target,
                alteration: FunctionAlteration::Comment(comment),
            });
        }
        if scanner.take_keyword("SECURE") {
            scanner.expect_end("ALTER FUNCTION")?;
            return Ok(ParsedAlterFunction {
                target,
                alteration: FunctionAlteration::Secure,
            });
        }
        // `LOG_LEVEL`, `TRACE_LEVEL` and `MAX_BATCH_ROWS` only steer logging and
        // batching; the emulator accepts them and records nothing. The value may
        // be quoted (`LOG_LEVEL = 'DEBUG'`) or bare (`MAX_BATCH_ROWS = 100`).
        let _option = scanner.take_identifier()?;
        scanner.expect_char('=')?;
        scanner.take_property_value()?;
        scanner.expect_end("ALTER FUNCTION")?;
        return Ok(ParsedAlterFunction {
            target,
            alteration: FunctionAlteration::Ignored,
        });
    }
    if scanner.take_keyword("RENAME") {
        scanner.expect_keyword("TO")?;
        let target_name = scanner.take_object_name()?;
        scanner.expect_end("ALTER FUNCTION")?;
        return Ok(ParsedAlterFunction {
            target,
            alteration: FunctionAlteration::Rename(target_name),
        });
    }
    Err(scanner.unexpected("in ALTER FUNCTION"))
}

/// `COMMENT ON FUNCTION <name>(<types>) IS '<string>'`.
pub(crate) fn parse_comment_on(sql: &str) -> Result<ParsedAlterFunction, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("COMMENT")?;
    scanner.expect_keyword("ON")?;
    scanner.expect_keyword("FUNCTION")?;
    let target = scanner.take_function_target()?;
    scanner.expect_keyword("IS")?;
    let comment = scanner.take_string()?;
    scanner.expect_end("COMMENT ON FUNCTION")?;
    Ok(ParsedAlterFunction {
        target,
        alteration: FunctionAlteration::Comment(comment),
    })
}

pub(crate) fn parse_describe(sql: &str) -> Result<ParsedDescribeFunction, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    if !scanner.take_keyword("DESC") {
        scanner.expect_keyword("DESCRIBE")?;
    }
    scanner.expect_keyword("FUNCTION")?;
    let name = scanner.take_object_name()?;
    let arguments_text = scanner.take_group()?;
    let mut arguments = Vec::new();
    for item in split_top_level_commas(&arguments_text) {
        arguments.push(parse_type(item)?);
    }
    scanner.expect_end("DESCRIBE FUNCTION")?;
    Ok(ParsedDescribeFunction { name, arguments })
}

pub(crate) fn parse_show(sql: &str) -> Result<ParsedShowFunctions, EmulatorError> {
    let text = strip_leading_comments(sql).trim_start();
    let mut scanner = Scanner::new(text);
    scanner.expect_keyword("SHOW")?;
    let _ = scanner.take_keyword("USER");
    scanner.expect_keyword("FUNCTIONS")?;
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
                _ => {
                    return Err(EmulatorError::InvalidIdentifier(name.join(".")));
                }
            };
            FunctionScope::Schema { database, schema }
        } else if scanner.take_keyword("DATABASE") {
            FunctionScope::Database {
                database: scanner.take_optional_object_name()?.first().cloned(),
            }
        } else if scanner.take_keyword("ACCOUNT") {
            FunctionScope::Account
        } else {
            return Err(scanner.unexpected("in SHOW FUNCTIONS"));
        }
    } else {
        // The current schema. `show-user-functions` says a database in use makes
        // the default the database, but a live account lists only the current
        // schema: a function in a sibling schema of the same database is absent
        // until `IN SCHEMA`/`IN DATABASE` is written.
        FunctionScope::Schema {
            database: None,
            schema: None,
        }
    };
    scanner.expect_end("SHOW FUNCTIONS")?;
    Ok(ParsedShowFunctions { like, scope })
}

fn handler_language_error(language: &str) -> EmulatorError {
    let named = match language.to_uppercase().as_str() {
        "JAVA" => Some("Java"),
        "SCALA" => Some("Scala"),
        "PYTHON" => Some("Python"),
        "JAVASCRIPT" => Some("JavaScript"),
        _ => None,
    };
    match named {
        Some(named) => EmulatorError::Unsupported(format!(
            "{named} UDFs are not supported by this emulator; only a SQL handler is"
        )),
        None => EmulatorError::Unsupported(format!(
            "handler language '{language}' is not supported by this emulator; only a SQL handler is"
        )),
    }
}

/// Parse a data type written in Snowflake's spelling into the emulator's type.
pub(crate) fn parse_type(text: &str) -> Result<SnowflakeType, EmulatorError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(EmulatorError::Sql(
            "a function argument or return value is missing its data type".to_string(),
        ));
    }
    let mut parser = Parser::new(&SnowflakeDialect {})
        .try_with_sql(text)
        .map_err(|error| EmulatorError::Sql(format!("cannot parse data type '{text}': {error}")))?;
    let data_type = parser
        .parse_data_type()
        .map_err(|error| EmulatorError::Sql(format!("cannot parse data type '{text}': {error}")))?;
    if parser.peek_token().token != Token::EOF {
        return Err(EmulatorError::Sql(format!(
            "unexpected text after the data type '{text}'"
        )));
    }
    SnowflakeType::from_sql(&data_type)
}

/// Split an argument definition at its top-level `DEFAULT`.
pub(crate) fn split_default(item: &str) -> (&str, Option<String>) {
    let characters: Vec<char> = item.chars().collect();
    let mut depth = 0usize;
    let mut index = 0usize;
    let mut quote: Option<char> = None;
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
            && character.eq_ignore_ascii_case(&'d')
            && word_at(&characters, index, "DEFAULT")
        {
            let head = item[..byte_offset(&characters, index)].trim();
            let tail = item[byte_offset(&characters, index + "DEFAULT".len())..]
                .trim()
                .to_string();
            return (head, Some(tail));
        }
        index += 1;
    }
    (item.trim(), None)
}

fn word_at(characters: &[char], index: usize, word: &str) -> bool {
    let expected: Vec<char> = word.chars().collect();
    if index + expected.len() > characters.len() {
        return false;
    }
    if index > 0 && is_word_char(characters[index - 1]) {
        return false;
    }
    for (offset, expected) in expected.iter().enumerate() {
        if !characters[index + offset].eq_ignore_ascii_case(expected) {
            return false;
        }
    }
    !characters
        .get(index + expected.len())
        .is_some_and(|character| is_word_char(*character))
}

fn is_word_char(character: char) -> bool {
    character.is_alphanumeric() || character == '_' || character == '$'
}

pub(crate) struct Scanner<'a> {
    characters: Vec<char>,
    text: &'a str,
    index: usize,
}

impl<'a> Scanner<'a> {
    pub(crate) fn new(text: &'a str) -> Self {
        Self {
            characters: text.chars().collect(),
            text,
            index: 0,
        }
    }

    pub(crate) fn rest(&self) -> &'a str {
        &self.text[byte_offset(&self.characters, self.index)..]
    }

    fn skip_whitespace(&mut self) {
        while self
            .characters
            .get(self.index)
            .is_some_and(|character| character.is_whitespace())
        {
            self.index += 1;
        }
    }

    /// Whitespace plus `--` and `/* */` comments.
    pub(crate) fn skip_trivia(&mut self) {
        loop {
            self.skip_whitespace();
            match (
                self.characters.get(self.index),
                self.characters.get(self.index + 1),
            ) {
                (Some('-'), Some('-')) => {
                    self.index += 2;
                    while self
                        .characters
                        .get(self.index)
                        .is_some_and(|character| *character != '\n')
                    {
                        self.index += 1;
                    }
                }
                (Some('/'), Some('*')) => {
                    self.index += 2;
                    while self.index < self.characters.len() {
                        if self.characters.get(self.index) == Some(&'*')
                            && self.characters.get(self.index + 1) == Some(&'/')
                        {
                            self.index += 2;
                            break;
                        }
                        self.index += 1;
                    }
                }
                _ => return,
            }
        }
    }

    pub(crate) fn at_keyword(&self, keyword: &str) -> bool {
        word_at(&self.characters, self.index, keyword)
    }

    /// `true` when every keyword follows at the current position; the cursor
    /// does not move.
    pub(crate) fn at_keywords(&self, keywords: &[&str]) -> bool {
        let mut index = self.index;
        for keyword in keywords {
            while self
                .characters
                .get(index)
                .is_some_and(|character| character.is_whitespace())
            {
                index += 1;
            }
            if !word_at(&self.characters, index, keyword) {
                return false;
            }
            index += keyword.chars().count();
        }
        true
    }

    pub(crate) fn take_keyword(&mut self, keyword: &str) -> bool {
        self.skip_whitespace();
        if !self.at_keyword(keyword) {
            return false;
        }
        self.index += keyword.chars().count();
        true
    }

    pub(crate) fn take_keywords(&mut self, keywords: &[&str]) -> bool {
        let start = self.index;
        for keyword in keywords {
            if !self.take_keyword(keyword) {
                self.index = start;
                return false;
            }
        }
        true
    }

    pub(crate) fn expect_keyword(&mut self, keyword: &str) -> Result<(), EmulatorError> {
        if self.take_keyword(keyword) {
            return Ok(());
        }
        Err(self.unexpected(&format!("where {keyword} is required")))
    }

    pub(crate) fn expect_keywords(&mut self, keywords: &[&str]) -> Result<(), EmulatorError> {
        for keyword in keywords {
            self.expect_keyword(keyword)?;
        }
        Ok(())
    }

    pub(crate) fn take_char(&mut self, expected: char) -> bool {
        self.skip_whitespace();
        if self.characters.get(self.index) == Some(&expected) {
            self.index += 1;
            return true;
        }
        false
    }

    pub(crate) fn expect_char(&mut self, expected: char) -> Result<(), EmulatorError> {
        self.skip_whitespace();
        if self.characters.get(self.index) == Some(&expected) {
            self.index += 1;
            return Ok(());
        }
        Err(self.unexpected(&format!("where '{expected}' is required")))
    }

    pub(crate) fn unexpected(&self, context: &str) -> EmulatorError {
        let rest = self.rest().trim();
        let word: String = rest.chars().take(24).collect();
        if word.is_empty() {
            EmulatorError::Sql(format!("unexpected end of statement {context}"))
        } else {
            EmulatorError::Sql(format!("unexpected '{word}' {context}"))
        }
    }

    /// A bare or double-quoted identifier: bare ones fold to upper case as
    /// Snowflake folds them (a live `DESC FUNCTION` prints `(X NUMBER)` for a
    /// parameter declared `x`), quoted ones keep their case.
    pub(crate) fn take_identifier(&mut self) -> Result<String, EmulatorError> {
        self.skip_whitespace();
        if self.characters.get(self.index) == Some(&'"') {
            return self.take_quoted_identifier();
        }
        let start = self.index;
        while self
            .characters
            .get(self.index)
            .is_some_and(|character| is_word_char(*character))
        {
            self.index += 1;
        }
        if start == self.index {
            return Err(self.unexpected("where an identifier is required"));
        }
        Ok(self.characters[start..self.index]
            .iter()
            .collect::<String>()
            .to_uppercase())
    }

    fn take_quoted_identifier(&mut self) -> Result<String, EmulatorError> {
        self.index += 1;
        let mut value = String::new();
        loop {
            match self.characters.get(self.index) {
                Some('"') if self.characters.get(self.index + 1) == Some(&'"') => {
                    value.push('"');
                    self.index += 2;
                }
                Some('"') => {
                    self.index += 1;
                    return Ok(value);
                }
                Some(character) => {
                    value.push(*character);
                    self.index += 1;
                }
                None => {
                    return Err(EmulatorError::Sql(
                        "unterminated quoted identifier".to_string(),
                    ));
                }
            }
        }
    }

    /// A possibly qualified name (`f`, `schema.f`, `db.schema.f`).
    pub(crate) fn take_object_name(&mut self) -> Result<ObjectName, EmulatorError> {
        let mut parts = Vec::new();
        loop {
            self.skip_whitespace();
            let quoted = self.characters.get(self.index) == Some(&'"');
            let value = self.take_identifier()?;
            parts.push(ObjectNamePart::Identifier(if quoted {
                Ident::with_quote('"', &value)
            } else {
                Ident::new(&value)
            }));
            self.skip_whitespace();
            if self.characters.get(self.index) != Some(&'.') {
                return Ok(ObjectName(parts));
            }
            self.index += 1;
        }
    }

    pub(crate) fn take_optional_object_name(&mut self) -> Result<Vec<String>, EmulatorError> {
        let saved = self.index;
        self.skip_whitespace();
        let Some(next) = self.characters.get(self.index) else {
            return Ok(Vec::new());
        };
        if *next == ';' {
            return Ok(Vec::new());
        }
        match self.take_object_name() {
            Ok(name) => Ok(name
                .0
                .iter()
                .filter_map(ObjectNamePart::as_ident)
                .map(|ident| ident.value.clone())
                .collect()),
            Err(_) => {
                self.index = saved;
                Ok(Vec::new())
            }
        }
    }

    /// `<name>(<arg types>)`, the form `ALTER`, `COMMENT ON`, `DROP` and
    /// `DESCRIBE` use to name one overload.
    fn take_function_target(&mut self) -> Result<FunctionTarget, EmulatorError> {
        let name = self.take_object_name()?;
        let arguments_text = self.take_group()?;
        let mut arguments = Vec::new();
        for item in split_top_level_commas(&arguments_text) {
            arguments.push(parse_type(item)?);
        }
        Ok(FunctionTarget { name, arguments })
    }

    /// The parenthesised text, without the parentheses.
    pub(crate) fn take_group(&mut self) -> Result<String, EmulatorError> {
        self.skip_whitespace();
        if self.characters.get(self.index) != Some(&'(') {
            return Err(self.unexpected("where '(' is required"));
        }
        let close = matching_paren(&self.characters, self.index).ok_or_else(|| {
            EmulatorError::Sql("unbalanced parentheses in a function definition".to_string())
        })?;
        let start = byte_offset(&self.characters, self.index + 1);
        let end = byte_offset(&self.characters, close);
        self.index = close + 1;
        Ok(self.text[start..end].to_string())
    }

    /// Everything up to the next clause keyword at depth zero.
    pub(crate) fn take_before_clause(&mut self) -> String {
        let start = self.index;
        let mut depth = 0usize;
        let mut quote: Option<char> = None;
        while self.index < self.characters.len() {
            let character = self.characters[self.index];
            if let Some(inner) = quote {
                if character == inner {
                    if self.characters.get(self.index + 1) == Some(&inner) {
                        self.index += 2;
                        continue;
                    }
                    quote = None;
                }
                self.index += 1;
                continue;
            }
            match character {
                '\'' | '"' => {
                    quote = Some(character);
                    self.index += 1;
                    continue;
                }
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                _ => {}
            }
            if depth == 0
                && CLAUSE_KEYWORDS
                    .iter()
                    .any(|keyword| self.at_keyword(keyword))
            {
                break;
            }
            self.index += 1;
        }
        self.text[byte_offset(&self.characters, start)..byte_offset(&self.characters, self.index)]
            .trim()
            .to_string()
    }

    /// A `'…'` literal (doubled quotes unescaped) or a `$$…$$` / `$tag$…$tag$`
    /// block (kept verbatim).
    pub(crate) fn take_string(&mut self) -> Result<String, EmulatorError> {
        self.skip_whitespace();
        match self.characters.get(self.index) {
            Some('\'') => self.take_single_quoted(),
            Some('$') => self.take_dollar_quoted(),
            _ => Err(EmulatorError::Sql(
                "the function body must be quoted: AS '…' or AS $$…$$".to_string(),
            )),
        }
    }

    /// A property value: a quoted literal, or a bare word/number.
    pub(crate) fn take_property_value(&mut self) -> Result<String, EmulatorError> {
        self.skip_whitespace();
        match self.characters.get(self.index) {
            Some('\'') | Some('$') => self.take_string(),
            Some(character)
                if is_word_char(*character) || *character == '-' || *character == '.' =>
            {
                let start = self.index;
                while self.characters.get(self.index).is_some_and(|character| {
                    is_word_char(*character) || *character == '-' || *character == '.'
                }) {
                    self.index += 1;
                }
                Ok(self.characters[start..self.index].iter().collect())
            }
            _ => Err(self.unexpected("where a property value is required")),
        }
    }

    fn take_single_quoted(&mut self) -> Result<String, EmulatorError> {
        self.index += 1;
        let mut value = String::new();
        loop {
            match self.characters.get(self.index) {
                Some('\'') if self.characters.get(self.index + 1) == Some(&'\'') => {
                    value.push('\'');
                    self.index += 2;
                }
                Some('\'') => {
                    self.index += 1;
                    return Ok(value);
                }
                Some(character) => {
                    value.push(*character);
                    self.index += 1;
                }
                None => {
                    return Err(EmulatorError::Sql("unterminated function body".to_string()));
                }
            }
        }
    }

    fn take_dollar_quoted(&mut self) -> Result<String, EmulatorError> {
        let fence_start = self.index;
        let mut index = self.index + 1;
        while self
            .characters
            .get(index)
            .is_some_and(|character| character.is_ascii_alphanumeric() || *character == '_')
        {
            index += 1;
        }
        if self.characters.get(index) != Some(&'$') {
            return Err(EmulatorError::Sql("unterminated function body".to_string()));
        }
        let fence: Vec<char> = self.characters[fence_start..=index].to_vec();
        index += 1;
        let body_start = index;
        while index + fence.len() <= self.characters.len() {
            if self.characters[index..index + fence.len()] == fence[..] {
                let body: String = self.characters[body_start..index].iter().collect();
                self.index = index + fence.len();
                return Ok(body);
            }
            index += 1;
        }
        Err(EmulatorError::Sql("unterminated function body".to_string()))
    }

    /// Only whitespace, an optional `;` and comments may follow the body.
    pub(crate) fn expect_end(&mut self, statement: &str) -> Result<(), EmulatorError> {
        self.skip_trivia();
        if self.characters.get(self.index) == Some(&';') {
            self.index += 1;
            self.skip_trivia();
        }
        if self.index >= self.characters.len() {
            return Ok(());
        }
        Err(EmulatorError::Sql(format!(
            "{statement} must be the only statement in a request"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sql: &str) -> ParsedCreateFunction {
        parse_create(sql).expect("the statement parses")
    }

    #[test]
    fn classifies_only_function_statements() {
        assert_eq!(
            classify("CREATE FUNCTION f() RETURNS NUMBER AS '1'"),
            Some(FunctionCommand::Create)
        );
        assert_eq!(
            classify("  create or replace secure function f() RETURNS NUMBER AS '1'"),
            Some(FunctionCommand::Create)
        );
        assert_eq!(
            classify("-- comment\nCREATE OR ALTER FUNCTION f() RETURNS NUMBER AS '1'"),
            Some(FunctionCommand::Create)
        );
        assert_eq!(
            classify("DROP FUNCTION f(NUMBER)"),
            Some(FunctionCommand::Drop)
        );
        assert_eq!(classify("SHOW FUNCTIONS"), Some(FunctionCommand::Show));
        assert_eq!(
            classify("SHOW USER FUNCTIONS"),
            Some(FunctionCommand::ShowUser)
        );
        assert_eq!(
            classify("DESCRIBE FUNCTION f(NUMBER)"),
            Some(FunctionCommand::Describe)
        );
        assert_eq!(
            classify("DESC FUNCTION f(NUMBER)"),
            Some(FunctionCommand::Describe)
        );
        // Anything else must fall through to `sqlparser`.
        assert_eq!(classify("CREATE TABLE t (function VARCHAR)"), None);
        assert_eq!(classify("CREATE EXTERNAL TABLE t (a INT)"), None);
        assert_eq!(classify("SELECT * FROM functions"), None);
        assert_eq!(classify("CREATE VIEW v AS SELECT 1"), None);
        assert_eq!(
            classify("CREATE PROCEDURE p() RETURNS VARCHAR AS 'x'"),
            None
        );
    }

    #[test]
    fn parses_a_scalar_udf() {
        let parsed = create("CREATE FUNCTION addone(x NUMBER) RETURNS NUMBER AS 'x + 1'");
        // Unquoted identifiers fold to upper case, as Snowflake prints them.
        assert_eq!(parsed.name.to_string(), "ADDONE");
        assert_eq!(parsed.arguments.len(), 1);
        assert_eq!(parsed.arguments[0].name, "X");
        assert_eq!(
            parsed.arguments[0].data_type,
            SnowflakeType::Number {
                precision: 38,
                scale: 0
            }
        );
        assert_eq!(
            parsed.returns,
            ParsedReturn::Scalar(SnowflakeType::Number {
                precision: 38,
                scale: 0
            })
        );
        assert_eq!(parsed.body, "x + 1");
        assert!(!parsed.or_replace && !parsed.if_not_exists && !parsed.secure);
    }

    #[test]
    fn a_dollar_quoted_body_keeps_quotes_and_as() {
        let parsed = create(
            "CREATE OR REPLACE FUNCTION f(x VARCHAR) RETURNS VARCHAR AS $$\n  \
             CASE WHEN x = 'a' THEN 'AS' ELSE x END\n$$",
        );
        assert!(parsed.or_replace);
        assert_eq!(parsed.body.trim(), "CASE WHEN x = 'a' THEN 'AS' ELSE x END");
    }

    #[test]
    fn a_tagged_dollar_quote_and_a_doubled_quote_both_parse() {
        let tagged = create("CREATE FUNCTION f() RETURNS NUMBER AS $body$ 'a' $body$");
        assert_eq!(tagged.body, " 'a' ");
        let doubled = create("CREATE FUNCTION f() RETURNS VARCHAR AS 'it''s'");
        assert_eq!(doubled.body, "it's");
    }

    #[test]
    fn parses_arguments_defaults_and_properties() {
        let parsed = create(
            "CREATE SECURE FUNCTION f(a NUMBER(10,2), b VARCHAR DEFAULT 'x,y', c INT DEFAULT 0) \
             RETURNS VARCHAR(10) COMMENT = 'note' COPY GRANTS LANGUAGE SQL \
             CALLED ON NULL INPUT VOLATILE NOT NULL AS 'b'",
        );
        assert!(parsed.secure && parsed.copy_grants);
        assert_eq!(parsed.arguments.len(), 3);
        assert_eq!(parsed.arguments[0].default, None);
        assert_eq!(parsed.arguments[1].default.as_deref(), Some("'x,y'"));
        assert_eq!(parsed.arguments[2].default.as_deref(), Some("0"));
        assert_eq!(parsed.comment.as_deref(), Some("note"));
    }

    #[test]
    fn parses_a_table_return_with_several_columns() {
        let parsed = create(
            "CREATE FUNCTION tf(x NUMBER) RETURNS TABLE (seq NUMBER, value VARCHAR) \
             AS 'SELECT 1, ''a'''",
        );
        match parsed.returns {
            ParsedReturn::Table(columns) => {
                assert_eq!(columns.len(), 2);
                assert_eq!(columns[0].name, "SEQ");
                assert_eq!(columns[1].name, "VALUE");
            }
            other => panic!("expected a table return, got {other:?}"),
        }
    }

    #[test]
    fn parses_a_qualified_name_and_a_timestamp_argument() {
        let parsed = create(
            "CREATE FUNCTION db.schema.f(ts TIMESTAMP_NTZ(9)) RETURNS TIMESTAMP_LTZ AS 'ts'",
        );
        assert_eq!(parsed.name.0.len(), 3);
        assert_eq!(
            parsed.arguments[0].data_type,
            SnowflakeType::TimestampNtz { precision: 9 }
        );
        assert_eq!(
            parsed.returns,
            ParsedReturn::Scalar(SnowflakeType::TimestampLtz { precision: 9 })
        );
    }

    #[test]
    fn rejects_or_replace_with_if_not_exists() {
        let error =
            parse_create("CREATE OR REPLACE FUNCTION IF NOT EXISTS f() RETURNS NUMBER AS '1'")
                .expect_err("mutually exclusive");
        assert!(error.to_string().contains("mutually exclusive"));
    }

    #[test]
    fn rejects_the_variants_outside_the_sql_handler() {
        for (sql, expected) in [
            (
                "CREATE FUNCTION f() RETURNS NUMBER LANGUAGE JAVA HANDLER = 'F.f' AS 'x'",
                "Java UDFs",
            ),
            (
                "CREATE FUNCTION f() RETURNS NUMBER LANGUAGE SCALA AS 'x'",
                "Scala UDFs",
            ),
            (
                "CREATE FUNCTION f() RETURNS NUMBER LANGUAGE PYTHON AS 'x'",
                "Python UDFs",
            ),
            (
                "CREATE AGGREGATE FUNCTION f(x NUMBER) RETURNS NUMBER AS 'x'",
                "aggregate functions",
            ),
            (
                "CREATE EXTERNAL FUNCTION f(x NUMBER) RETURNS NUMBER AS 'https://x'",
                "external functions",
            ),
        ] {
            let error = parse_create(sql).expect_err(sql);
            assert!(
                error.to_string().contains(expected),
                "{sql}: expected '{expected}' in '{error}'"
            );
        }
    }

    #[test]
    fn temporary_and_memoizable_are_recorded_not_rejected() {
        // A live account accepts both; `TEMP` scopes the function to the
        // session and `MEMOIZABLE` is reported as `is_memoizable = 'Y'`.
        let temporary = create("CREATE TEMP FUNCTION f() RETURNS NUMBER AS '1'");
        assert!(temporary.temporary && !temporary.memoizable);
        let memoized = create("CREATE FUNCTION f(x NUMBER) RETURNS NUMBER MEMOIZABLE AS '1'");
        assert!(memoized.memoizable && !memoized.temporary);
        let plain = create("CREATE FUNCTION f() RETURNS NUMBER AS '1'");
        assert!(!plain.temporary && !plain.memoizable);
    }

    #[test]
    fn strict_and_returns_null_on_null_input_are_accepted_and_ignored() {
        // A live account accepts both and still runs the body on NULL, so
        // rejecting the syntax would refuse a working statement.
        for sql in [
            "CREATE FUNCTION f(x NUMBER) RETURNS NUMBER STRICT AS 'coalesce(x, 42)'",
            "CREATE FUNCTION f(x NUMBER) RETURNS NUMBER RETURNS NULL ON NULL INPUT AS 'x'",
        ] {
            let parsed = create(sql);
            assert_eq!(parsed.arguments.len(), 1);
        }
    }

    #[test]
    fn rejects_a_body_over_one_megabyte() {
        let body = "a".repeat(MAX_DEFINITION_BYTES + 1);
        let error = parse_create(&format!("CREATE FUNCTION f() RETURNS VARCHAR AS '{body}'"))
            .expect_err("body too large");
        assert!(error.to_string().contains("limited to"));
    }

    #[test]
    fn a_trailing_comment_is_not_a_second_statement() {
        let commented = create("CREATE FUNCTION f() RETURNS NUMBER AS '1'  -- note");
        assert_eq!(commented.body, "1");
        let block = create("CREATE FUNCTION f() RETURNS NUMBER AS '1' /* note */ ;");
        assert_eq!(block.body, "1");
        // Real trailing SQL still fails.
        let error = parse_create("CREATE FUNCTION f() RETURNS NUMBER AS '1'; SELECT 1")
            .expect_err("one statement per request");
        assert!(error.to_string().contains("only statement"));
    }

    #[test]
    fn rejects_a_trailing_statement() {
        let error = parse_create("CREATE FUNCTION f() RETURNS NUMBER AS '1'; SELECT 1")
            .expect_err("one statement per request");
        assert!(error.to_string().contains("only statement"));
    }

    #[test]
    fn parses_a_copy_grants_spelling_before_and_after_returns() {
        let before = create("CREATE FUNCTION f() COPY GRANTS RETURNS NUMBER AS '1'");
        assert!(before.copy_grants);
        let after = create("CREATE FUNCTION f() RETURNS NUMBER COPY = ( GRANTS ) AS '1'");
        assert!(after.copy_grants);
    }

    #[test]
    fn an_unquoted_body_is_an_error() {
        let error = parse_create("CREATE FUNCTION f() RETURNS NUMBER AS 1 + 1")
            .expect_err("the body must be quoted");
        assert!(error.to_string().contains("must be quoted"));
    }

    #[test]
    fn parses_drop_describe_and_show() {
        let drop = parse_drop("DROP FUNCTION IF EXISTS f(NUMBER, VARCHAR)").expect("parses");
        assert!(drop.if_exists);
        assert_eq!(drop.arguments.len(), 2);
        assert!(parse_drop("DROP FUNCTION f").is_err());

        let describe = parse_describe("DESC FUNCTION f(NUMBER)").expect("parses");
        assert_eq!(describe.name.to_string(), "F");
        assert!(
            parse_describe("DESCRIBE FUNCTION f()")
                .expect("parses")
                .arguments
                .is_empty()
        );

        let show = parse_show("SHOW USER FUNCTIONS LIKE 'ADD%' IN SCHEMA db.s").expect("parses");
        assert_eq!(show.like.as_deref(), Some("ADD%"));
        assert_eq!(
            show.scope,
            FunctionScope::Schema {
                database: Some("DB".to_string()),
                schema: Some("S".to_string())
            }
        );
        // The default scope is the current schema: a live account lists only
        // the current schema, even though the page says "the database".
        assert_eq!(
            parse_show("SHOW FUNCTIONS").expect("parses").scope,
            FunctionScope::Schema {
                database: None,
                schema: None
            }
        );
        assert_eq!(
            parse_show("SHOW FUNCTIONS IN ACCOUNT")
                .expect("parses")
                .scope,
            FunctionScope::Account
        );
    }
}
