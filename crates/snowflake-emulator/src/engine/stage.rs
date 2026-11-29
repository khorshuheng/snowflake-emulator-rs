//! Stage commands: `CREATE/DROP/SHOW/DESCRIBE STAGE`, `PUT`, `GET`, `LIST`, and
//! `REMOVE`.
//!
//! Files are transferred by `snowflake-connector-python` itself: `PUT`/`GET`
//! answer with `stageInfo.locationType = "LOCAL_FS"` and a directory under the
//! emulator's storage root, which the driver reads and writes directly. The
//! server side therefore only has to resolve names, expand globs, and hand the
//! files to `COPY INTO` (see [`super::copy_into`]) and stage queries.

use super::ast_helpers::object_name_text;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use datafusion::sql::sqlparser::ast::{ObjectName, Statement};
use uuid::Uuid;

use crate::catalog::{ResolvedStage, StageDefinition, StageFileFormat, validate_path_identifier};
use crate::engine::nullable_string_result;
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};

use super::session::Session;
use super::stage_file_format::{format_matches_file, option_pairs, read_format, take_named_format};
use super::{Engine, string_result};

/// `PUT`/`GET`/`DESCRIBE STAGE` are not part of the bundled sqlparser grammar,
/// so they are recognised from the statement text before parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TextStageCommand {
    Put(FileTransferText),
    Get(FileTransferText),
    DescribeStage { target: String },
    AlterStage(AlterStageText),
}

/// `ALTER STAGE [ IF EXISTS ] <name> SET …` as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AlterStageText {
    pub name: String,
    pub if_exists: bool,
    /// The parenthesised `FILE_FORMAT = ( … )` group, kept as text so the
    /// statement is parsed by `sqlparser` exactly as `CREATE STAGE` parses it.
    pub file_format: Option<String>,
    /// `Some` sets the comment (`COMMENT = ''` clears it).
    pub comment: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileTransferText {
    pub source: String,
    pub target: String,
    pub options: HashMap<String, String>,
}

impl FileTransferText {
    fn option(&self, name: &str) -> Option<&str> {
        self.options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn bool_option(&self, name: &str) -> Option<bool> {
        self.option(name).map(|value| {
            matches!(
                value.to_uppercase().as_str(),
                "TRUE" | "T" | "YES" | "Y" | "1"
            )
        })
    }
}

/// A stage command read from the statement text, and the statements the request
/// around it declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedStageCommand {
    pub command: TextStageCommand,
    /// `1`, or more when a `;` is followed by another statement. A file transfer
    /// cannot share a request with one, and this count is what the client's
    /// `MULTI_STATEMENT_COUNT` is compared against.
    pub statements: usize,
}

pub(crate) fn parse_text_command(sql: &str) -> Result<Option<ParsedStageCommand>, EmulatorError> {
    let stripped = strip_leading_comments(sql).trim();
    if stripped.is_empty() {
        return Ok(None);
    }
    // This runs before `sqlparser` on *every* statement, so a query is not
    // tokenized at all: the tokenizer is not a SQL lexer, so a `'` inside a
    // comment makes it reject the statement outright.
    if !starts_with_stage_command(stripped) {
        return Ok(None);
    }
    let mut tokens = tokenize(stripped)?;
    // A semicolon terminates the statement it follows; it separates statements
    // only when something comes after it. The terminator is dropped here so
    // `PUT …;` is the one statement it is, and `PUT …; SELECT 1` still reads as
    // two.
    while tokens.last().is_some_and(|token| token == ";") {
        tokens.pop();
    }
    let Some(head) = tokens.first() else {
        return Ok(None);
    };
    let head = head.to_uppercase();
    // `;` only separates statements when something follows it; the count is what
    // a transfer command reports so the caller can compare it with the client's
    // `MULTI_STATEMENT_COUNT`.
    let statements = 1 + tokens
        .iter()
        .skip(1)
        .filter(|token| token.as_str() == ";")
        .count();
    let command = match head.as_str() {
        "PUT" | "GET" => {
            if tokens.len() < 3 {
                return Err(EmulatorError::Sql(format!(
                    "{head} requires a source and a destination"
                )));
            }
            let source = tokens[1].clone();
            let target = tokens[2].clone();
            let mut options = HashMap::new();
            for token in &tokens[3..] {
                if let Some((key, value)) = token.split_once('=') {
                    options.insert(key.trim().to_uppercase(), value.trim().to_string());
                }
            }
            let command = FileTransferText {
                source,
                target,
                options,
            };
            if head == "PUT" {
                TextStageCommand::Put(command)
            } else {
                TextStageCommand::Get(command)
            }
        }
        "ALTER" => match tokens.get(1).map(|token| token.to_uppercase()) {
            Some(second) if second == "STAGE" => {
                TextStageCommand::AlterStage(parse_alter_stage(sql)?)
            }
            _ => return Ok(None),
        },
        "DESC" | "DESCRIBE" => {
            let Some(second) = tokens.get(1) else {
                return Ok(None);
            };
            if !second.eq_ignore_ascii_case("STAGE") {
                return Ok(None);
            }
            let Some(target) = tokens.get(2) else {
                return Err(EmulatorError::Sql(
                    "DESC STAGE requires a stage name".to_string(),
                ));
            };
            // Anything else is text this command does not read, which the parser
            // reports rather than ignoring: `DESC STAGE st; SELECT 1` drops a
            // statement otherwise.
            if tokens.len() > 3 {
                return Err(EmulatorError::Sql(format!(
                    "DESC STAGE takes one stage name, found '{}' as well",
                    tokens[3..].join(" ")
                )));
            }
            TextStageCommand::DescribeStage {
                target: target.clone(),
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(ParsedStageCommand {
        command,
        statements,
    }))
}

/// `ALTER STAGE [ IF EXISTS ] <name> SET { FILE_FORMAT = ( … ) | COMMENT = '…' }`.
///
/// `sqlparser` has no `ALTER STAGE` grammar, so the statement is read from the
/// text like `PUT`/`GET`/`DESC STAGE`. Only the clauses this emulator can honour
/// are accepted; every other documented form (`RENAME TO`, `TAG`,
/// `STAGE_UNDROP_RETENTION_TIME_IN_DAYS`, the external-stage parameters) is
/// rejected by name rather than ignored.
pub(crate) fn parse_alter_stage(sql: &str) -> Result<AlterStageText, EmulatorError> {
    let text = strip_leading_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let after_alter = crate::engine::variables::strip_keyword(text, "ALTER")
        .ok_or_else(|| EmulatorError::Sql("expected ALTER STAGE".to_string()))?;
    let after_stage = crate::engine::variables::strip_keyword(after_alter, "STAGE")
        .ok_or_else(|| EmulatorError::Sql("expected ALTER STAGE".to_string()))?;
    let (if_exists, rest) = match crate::engine::variables::strip_keyword(after_stage, "IF EXISTS")
    {
        Some(rest) => (true, rest),
        None => (false, after_stage),
    };
    // The stage name ends at the first whitespace; quoting is not part of the
    // emulator's stage naming (the sidecar key is the name as written).
    let name_end = rest
        .find(char::is_whitespace)
        .ok_or_else(|| EmulatorError::Sql("ALTER STAGE requires SET …".to_string()))?;
    let name = rest[..name_end].to_string();
    let rest = rest[name_end..].trim_start();
    let rest = match crate::engine::variables::strip_keyword(rest, "SET") {
        Some(rest) => rest.trim(),
        None => {
            // `RENAME TO …`, `UNSET …` and anything else are named as written.
            let clause = rest
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .to_uppercase();
            return Err(EmulatorError::Unsupported(format!(
                "ALTER STAGE {name} {clause} is not supported"
            )));
        }
    };
    if name.is_empty() {
        return Err(EmulatorError::Sql(
            "ALTER STAGE requires a stage name".to_string(),
        ));
    }

    let mut file_format = None;
    let mut comment = None;
    let mut remainder = rest;
    loop {
        let upper = remainder.to_uppercase();
        if let Some(index) = upper.find("FILE_FORMAT") {
            let before = remainder[..index].trim();
            if !before.is_empty() {
                return Err(unsupported_alter_option(before));
            }
            let after = remainder[index + "FILE_FORMAT".len()..].trim_start();
            let after = after.strip_prefix('=').ok_or_else(|| {
                EmulatorError::Sql("ALTER STAGE … FILE_FORMAT expects = ( … )".to_string())
            })?;
            let after = after.trim_start();
            let end = matching_paren(after).ok_or_else(|| {
                EmulatorError::Sql("ALTER STAGE … FILE_FORMAT expects ( … )".to_string())
            })?;
            file_format = Some(after[..=end].to_string());
            remainder = after[end + 1..].trim();
            continue;
        }
        if let Some(index) = upper.find("COMMENT") {
            let before = remainder[..index].trim();
            if !before.is_empty() {
                return Err(unsupported_alter_option(before));
            }
            let after = remainder[index + "COMMENT".len()..].trim_start();
            let after = after.strip_prefix('=').ok_or_else(|| {
                EmulatorError::Sql("ALTER STAGE … COMMENT expects a string".to_string())
            })?;
            let (value, used) = string_literal(after.trim_start())?;
            comment = Some(value);
            remainder = after.trim_start()[used..].trim();
            continue;
        }
        if !remainder.is_empty() {
            return Err(unsupported_alter_option(remainder));
        }
        break;
    }
    Ok(AlterStageText {
        name,
        if_exists,
        file_format,
        comment,
    })
}

/// The option the statement asked for, named as written.
fn unsupported_alter_option(option: &str) -> EmulatorError {
    let option = option.split('=').next().unwrap_or(option).trim();
    EmulatorError::Unsupported(format!("ALTER STAGE … SET {option} is not supported"))
}

/// The index of the `)` matching the `(` at the start of `text`.
fn matching_paren(text: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (index, character) in text.char_indices() {
        match character {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
    }
    None
}

/// A single-quoted literal, with `''` as the escape; returns its value and the
/// number of bytes it consumed.
fn string_literal(text: &str) -> Result<(String, usize), EmulatorError> {
    let mut characters = text.char_indices();
    if !matches!(characters.next(), Some((_, '\''))) {
        return Err(EmulatorError::Sql(
            "ALTER STAGE … COMMENT expects a string in single quotes".to_string(),
        ));
    }
    let mut value = String::new();
    while let Some((index, character)) = characters.next() {
        match character {
            '\'' if text[index + 1..].starts_with('\'') => {
                value.push('\'');
                characters.next();
            }
            '\'' => return Ok((value, index + 1)),
            other => value.push(other),
        }
    }
    Err(EmulatorError::Sql(
        "ALTER STAGE … COMMENT expects a terminated string".to_string(),
    ))
}

pub(crate) fn strip_leading_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(after) = rest.strip_prefix("--") {
            match after.find('\n') {
                Some(index) => rest = after[index + 1..].trim_start(),
                None => return "",
            }
            continue;
        }
        if let Some(after) = rest.strip_prefix("/*") {
            match after.find("*/") {
                Some(index) => rest = after[index + 2..].trim_start(),
                None => return "",
            }
            continue;
        }
        return rest;
    }
}

/// Whether the statement's first word is a stage command.
fn starts_with_stage_command(sql: &str) -> bool {
    // Two words, because `ALTER` is only a stage command when it is
    // `ALTER STAGE`; every other `ALTER` must reach the parser untouched (and
    // must not pay for a tokenizer pass over the whole statement).
    let mut words = sql.split_whitespace();
    let first = words.next().unwrap_or_default().to_uppercase();
    match first.as_str() {
        "PUT" | "GET" | "DESC" | "DESCRIBE" => true,
        "ALTER" => words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("STAGE")),
        _ => false,
    }
}

/// Split a stage command into whitespace-separated tokens, honouring the
/// dialect's literal forms.
///
/// `PUT`/`GET` are recognised from the raw request text, before the engine's
/// literal normalisation runs, so this scanner has to accept what Snowflake
/// accepts: `''` doubling, backslash escapes (`\'`), and `$$…$$` dollar quoting.
/// A naive quote toggle rejects a plain `SELECT 'a\'b'` as "unterminated".
fn tokenize(sql: &str) -> Result<Vec<String>, EmulatorError> {
    let characters: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut index = 0;

    while index < characters.len() {
        let character = characters[index];
        match character {
            '\'' | '"' => {
                // The delimiters are removed and the content kept, which is what
                // the option parser downstream expects (`PATTERN='a b'` becomes
                // `PATTERN=a b`).
                let quote = character;
                index += 1;
                loop {
                    let Some(&inside) = characters.get(index) else {
                        return Err(EmulatorError::Sql(
                            "unterminated quoted string in stage command".to_string(),
                        ));
                    };
                    if inside == '\\' {
                        // `\'` and friends: the escaped character is the value.
                        if let Some(&escaped) = characters.get(index + 1) {
                            current.push(escaped);
                        }
                        index += 2;
                        continue;
                    }
                    if inside == quote {
                        // `''` is an escaped quote, not the end of the literal.
                        if characters.get(index + 1) == Some(&quote) {
                            current.push(quote);
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    current.push(inside);
                    index += 1;
                }
            }
            '$' => {
                // `$$ … $$` (or `$tag$ … $tag$`): opaque until the same fence.
                let mut fence = String::from("$");
                let mut cursor = index + 1;
                while let Some(&next) = characters.get(cursor) {
                    if next == '$' {
                        fence.push('$');
                        cursor += 1;
                        break;
                    }
                    if next.is_ascii_alphanumeric() || next == '_' {
                        fence.push(next);
                        cursor += 1;
                        continue;
                    }
                    break;
                }
                if !fence.ends_with('$') || fence == "$" {
                    current.push(character);
                    index += 1;
                    continue;
                }
                let rest: String = characters[cursor..].iter().collect();
                let Some(position) = rest.find(&fence) else {
                    return Err(EmulatorError::Sql(
                        "unterminated quoted string in stage command".to_string(),
                    ));
                };
                let end = cursor + position + fence.len();
                current.extend(characters[cursor..cursor + position].iter());
                index = end;
            }
            ';' => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                tokens.push(";".to_string());
                index += 1;
            }
            other if other.is_whitespace() => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                index += 1;
            }
            other => {
                current.push(other);
                index += 1;
            }
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

impl Engine {
    pub(crate) async fn execute_text_stage_command(
        &self,
        session: &mut Session,
        command: TextStageCommand,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            TextStageCommand::Put(command) => self.put_files(session, command).await,
            TextStageCommand::Get(command) => self.get_files(session, command).await,
            TextStageCommand::DescribeStage { target } => {
                self.describe_stage(session, &target).await
            }
            TextStageCommand::AlterStage(command) => self.alter_stage(session, command).await,
        }
    }

    pub(crate) async fn create_stage(
        &self,
        session: &Session,
        statement: &Statement,
    ) -> Result<QueryResult, EmulatorError> {
        let Statement::CreateStage {
            or_replace,
            temporary,
            if_not_exists,
            name,
            stage_params,
            file_format,
            comment,
            ..
        } = statement
        else {
            return Err(EmulatorError::Unsupported(
                "expected CREATE STAGE".to_string(),
            ));
        };
        if *temporary {
            return Err(EmulatorError::Unsupported(
                "temporary stages are not implemented".to_string(),
            ));
        }
        if *or_replace && *if_not_exists {
            return Err(EmulatorError::IncompatibleCreateOptions);
        }
        let parts = object_name_text(name);
        let (database, schema, stage_name) = split_schema_object_name(&parts, session, "stage")?;
        // `FILE_FORMAT = (FORMAT_NAME = 'fmt' TYPE = …)` is the same resolution a
        // read performs, so a stage created this way stores the options it will be
        // read with rather than a reference to the object. Parsed before the
        // existence check, because a live account answers an invalid option ahead
        // of a duplicate.
        let (named, inline) = take_named_format(option_pairs(file_format)?)?;
        let read = read_format(
            &self.catalog,
            session,
            &StageFileFormat::default(),
            false,
            named.as_deref(),
            &inline,
        )
        .await?;
        // The spelling the statement used, which is what Snowflake reports for a
        // quoted stage, and the name the duplicate answers with.
        let display = crate::model::ident::display_object_last(name);
        if !*or_replace
            && let Some(existing) = self
                .catalog
                .stage_definition(&database, &schema, &stage_name)
                .await
        {
            let stored = existing.display_name();
            if *if_not_exists {
                // Measured: `CREATE STAGE IF NOT EXISTS …."StgMixed"` answers
                // `StgMixed already exists, statement succeeded.`
                return Ok(status_result(
                    StatementKind::CreateStage,
                    &format!("{stored} already exists, statement succeeded."),
                ));
            }
            // Measured: `CREATE STAGE …."StgMixed"` twice answers
            // `Object '….\"StgMixed\"' already exists.` — as written, qualified
            // only as far as the statement qualified it.
            return Err(EmulatorError::ObjectExists(
                crate::model::ident::resolved_object_name(name),
            ));
        }
        let definition = StageDefinition {
            name: stage_name.clone(),
            display: Some(display.clone()),
            url: stage_params.url.clone(),
            file_format: read.format,
            file_type_stated: read.type_stated,
            comment: comment.clone(),
            created_on: Some(Utc::now().timestamp_millis()),
        };
        self.catalog
            .create_stage(&database, &schema, definition, *or_replace)
            .await
            // The catalog's own duplicate answer is reachable only when another
            // session creates the stage between the check above and this write, so
            // it is mapped to the same sentence rather than a bare key.
            .map_err(|error| match error {
                EmulatorError::ObjectExists(_) => {
                    EmulatorError::ObjectExists(crate::model::ident::resolved_object_name(name))
                }
                other => other,
            })?;
        Ok(status_result(
            StatementKind::CreateStage,
            &format!("Stage area {display} successfully created."),
        ))
    }

    pub(crate) async fn drop_stage(
        &self,
        session: &Session,
        names: &[ObjectName],
        if_exists: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let mut dropped: Vec<String> = Vec::new();
        for name in names {
            let parts = object_name_text(name);
            let (database, schema, stage_name) =
                split_schema_object_name(&parts, session, "stage")?;
            // The stored spelling, which is what a live account reports for the
            // stage it dropped (`StgMixed successfully dropped.`).
            let display = self
                .catalog
                .stage_definition(&database, &schema, &stage_name)
                .await
                .map(|definition| definition.display_name())
                .unwrap_or_else(|| crate::model::ident::display_object_last(name));
            let removed = self
                .catalog
                .drop_stage(&database, &schema, &stage_name)
                .await?;
            if removed {
                dropped.push(display);
            } else if !if_exists {
                return Err(EmulatorError::ObjectNotFound(format!(
                    "{database}.{schema}.{stage_name}"
                )));
            }
        }
        let message = match dropped.as_slice() {
            [] => "Statement executed successfully.".to_string(),
            [only] => format!("{only} successfully dropped."),
            _ => "Stage area successfully dropped.".to_string(),
        };
        Ok(status_result(StatementKind::DropStage, &message))
    }

    pub(crate) async fn show_stages(
        &self,
        session: &Session,
        pattern: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let names = self
            .catalog
            .stage_names(&session.database, &session.schema)
            .await;
        let mut rows = Vec::with_capacity(names.len());
        for name in names {
            let Some(definition) = self
                .catalog
                .stage_definition(&session.database, &session.schema, &name)
                .await
            else {
                continue;
            };
            if !pattern.is_none_or(|pattern| {
                crate::engine::str_semantics::like_match(&name, pattern, None, true)
            }) {
                continue;
            }
            // A live account labels the `type` column `INTERNAL` or `EXTERNAL`;
            // `Internal Named` is `INFORMATION_SCHEMA.STAGES.STAGE_TYPE`'s
            // vocabulary, not this one. A stage with a `URL` is the emulator's
            // external one (it reads a local directory), and an internal stage has
            // no credentials, no encryption key, no directory table and no region
            // or cloud, which is what a live account reports for it (NULL for the
            // region, cloud, storage integration and endpoint).
            let external = definition.url.is_some();
            rows.push(vec![
                Some(format_created_on(definition.created_on, &session.timezone)),
                Some(definition.display_name()),
                Some(session.database.clone()),
                Some(session.schema.clone()),
                Some(definition.url.clone().unwrap_or_default()),
                Some("N".to_string()), // has_credentials
                Some("N".to_string()), // has_encryption_key
                Some("EMULATOR_USER".to_string()),
                definition.comment.clone(),
                None, // region
                Some(if external { "EXTERNAL" } else { "INTERNAL" }.to_string()),
                None, // cloud
                None, // notification_channel
                None, // storage_integration
                None, // endpoint
                Some("ROLE".to_string()),
                Some("N".to_string()), // directory_enabled
            ]);
        }
        Ok(nullable_string_result(
            StatementKind::Show,
            &[
                "created_on",
                "name",
                "database_name",
                "schema_name",
                "url",
                "has_credentials",
                "has_encryption_key",
                "owner",
                "comment",
                "region",
                "type",
                "cloud",
                "notification_channel",
                "storage_integration",
                "endpoint",
                "owner_role_type",
                "directory_enabled",
            ],
            rows,
        ))
    }

    /// `ALTER STAGE [ IF EXISTS ] <name> SET …`: the sidecar is rewritten in
    /// place, so `CREATED` and the data directory survive and the next
    /// `COPY INTO` / stage read uses the new format.
    pub(crate) async fn alter_stage(
        &self,
        session: &Session,
        command: AlterStageText,
    ) -> Result<QueryResult, EmulatorError> {
        let target = format!("@{}", command.name);
        let reference =
            crate::catalog::parse_stage_reference(&target, &session.database, &session.schema)?;
        if reference.is_user() || reference.is_table() {
            return Err(EmulatorError::Unsupported(
                "ALTER STAGE supports named stages only".to_string(),
            ));
        }
        let Some(mut definition) = self
            .catalog
            .stage_definition(&reference.database, &reference.schema, &reference.name)
            .await
        else {
            if command.if_exists {
                return Ok(status_result(
                    StatementKind::AlterStage,
                    &format!("Stage area {} does not exist.", command.name),
                ));
            }
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}.{}.{}",
                reference.database, reference.schema, reference.name
            )));
        };
        if let Some(group) = &command.file_format {
            // `sqlparser` parses `CREATE STAGE … FILE_FORMAT = ( … )`, so the
            // group is handed to it verbatim: one option parser for both
            // statements, and an option the emulator cannot honour fails the
            // same way it fails at creation.
            // The group text is exactly what follows `FILE_FORMAT =` in the
            // statement, so it goes back into a statement `sqlparser` knows.
            let sql = format!("CREATE STAGE __alter FILE_FORMAT = {group}");
            let mut statements = datafusion::sql::sqlparser::parser::Parser::parse_sql(
                &datafusion::sql::sqlparser::dialect::SnowflakeDialect {},
                &sql,
            )?;
            let Some(datafusion::sql::sqlparser::ast::Statement::CreateStage {
                file_format, ..
            }) = statements.pop()
            else {
                return Err(EmulatorError::Sql(
                    "ALTER STAGE … FILE_FORMAT did not parse".to_string(),
                ));
            };
            // A named format is expanded the same way a read expands it, so
            // `ALTER STAGE … SET FILE_FORMAT = (FORMAT_NAME = 'x')` stores the
            // options the stage will be read with.
            let (named, inline) = take_named_format(option_pairs(&file_format)?)?;
            let read = read_format(
                &self.catalog,
                session,
                &StageFileFormat::default(),
                false,
                named.as_deref(),
                &inline,
            )
            .await?;
            definition.file_format = read.format;
            definition.file_type_stated = read.type_stated;
        }
        if let Some(comment) = &command.comment {
            definition.comment = Some(comment.clone());
        }
        self.catalog
            .create_stage(&reference.database, &reference.schema, definition, true)
            .await?;
        Ok(status_result(
            StatementKind::AlterStage,
            &format!("Stage area {} successfully altered.", command.name),
        ))
    }

    pub(crate) async fn describe_stage(
        &self,
        session: &Session,
        target: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let target = target.trim();
        let target = if target.starts_with('@') {
            target.to_string()
        } else {
            format!("@{target}")
        };
        let reference =
            crate::catalog::parse_stage_reference(&target, &session.database, &session.schema)?;
        let (file_format, url) = if reference.is_user() || reference.is_table() {
            (StageFileFormat::default(), String::new())
        } else {
            let definition = self
                .catalog
                .stage_definition(&reference.database, &reference.schema, &reference.name)
                .await
                .ok_or_else(|| {
                    EmulatorError::ObjectNotFound(format!(
                        "{}.{}.{}",
                        reference.database, reference.schema, reference.name
                    ))
                })?;
            (definition.file_format, definition.url.unwrap_or_default())
        };
        let mut rows = vec![
            vec![
                "STAGE_FILE_FORMAT".to_string(),
                "TYPE".to_string(),
                "String".to_string(),
                file_format.file_type.as_str().to_string(),
                "CSV".to_string(),
            ],
            vec![
                "STAGE_FILE_FORMAT".to_string(),
                "SKIP_HEADER".to_string(),
                "Integer".to_string(),
                file_format.skip_header.to_string(),
                "0".to_string(),
            ],
        ];
        if let Some(delimiter) = &file_format.field_delimiter {
            rows.push(vec![
                "STAGE_FILE_FORMAT".to_string(),
                "FIELD_DELIMITER".to_string(),
                "String".to_string(),
                delimiter.clone(),
                ",".to_string(),
            ]);
        }
        fn push_option(
            rows: &mut Vec<Vec<String>>,
            name: &str,
            value: &str,
            kind: &str,
            default: &str,
        ) {
            rows.push(vec![
                "STAGE_FILE_FORMAT".to_string(),
                name.to_string(),
                kind.to_string(),
                value.to_string(),
                default.to_string(),
            ]);
        }
        if let Some(delimiter) = &file_format.record_delimiter {
            push_option(&mut rows, "RECORD_DELIMITER", delimiter, "String", "\\n");
        }
        if let Some(character) = &file_format.field_optionally_enclosed_by {
            push_option(
                &mut rows,
                "FIELD_OPTIONALLY_ENCLOSED_BY",
                character,
                "String",
                "\"",
            );
        }
        if let Some(character) = &file_format.escape {
            push_option(&mut rows, "ESCAPE", character, "String", "NONE");
        }
        if let Some(character) = &file_format.escape_unenclosed_field {
            push_option(
                &mut rows,
                "ESCAPE_UNENCLOSED_FIELD",
                character,
                "String",
                "\\",
            );
        }
        if !file_format.null_if.is_empty() {
            push_option(
                &mut rows,
                "NULL_IF",
                &file_format.null_if.join(","),
                "List",
                "[\\N]",
            );
        }
        if file_format.trim_space {
            push_option(&mut rows, "TRIM_SPACE", "TRUE", "Boolean", "FALSE");
        }
        if !file_format.empty_field_as_null {
            push_option(&mut rows, "EMPTY_FIELD_AS_NULL", "FALSE", "Boolean", "TRUE");
        }
        if file_format.skip_blank_lines {
            push_option(&mut rows, "SKIP_BLANK_LINES", "TRUE", "Boolean", "FALSE");
        }
        if !file_format.error_on_column_count_mismatch {
            push_option(
                &mut rows,
                "ERROR_ON_COLUMN_COUNT_MISMATCH",
                "FALSE",
                "Boolean",
                "TRUE",
            );
        }
        if let Some(value) = &file_format.binary_format {
            push_option(&mut rows, "BINARY_FORMAT", value, "String", "HEX");
        }
        if let Some(value) = &file_format.date_format {
            push_option(&mut rows, "DATE_FORMAT", value, "String", "AUTO");
        }
        if let Some(value) = &file_format.time_format {
            push_option(&mut rows, "TIME_FORMAT", value, "String", "AUTO");
        }
        if let Some(value) = &file_format.timestamp_format {
            push_option(&mut rows, "TIMESTAMP_FORMAT", value, "String", "AUTO");
        }
        if let Some(value) = &file_format.encoding {
            push_option(&mut rows, "ENCODING", value, "String", "UTF8");
        }
        if let Some(value) = &file_format.file_extension {
            push_option(&mut rows, "FILE_EXTENSION", value, "String", "");
        }
        if file_format.multi_line {
            push_option(&mut rows, "MULTI_LINE", "TRUE", "Boolean", "FALSE");
        }
        if file_format.strip_outer_array {
            push_option(&mut rows, "STRIP_OUTER_ARRAY", "TRUE", "Boolean", "FALSE");
        }
        if file_format.strip_null_values {
            push_option(&mut rows, "STRIP_NULL_VALUES", "TRUE", "Boolean", "FALSE");
        }
        if file_format.replace_invalid_characters {
            push_option(
                &mut rows,
                "REPLACE_INVALID_CHARACTERS",
                "TRUE",
                "Boolean",
                "FALSE",
            );
        }
        if !file_format.validate_utf8 {
            push_option(&mut rows, "VALIDATE_UTF8", "FALSE", "Boolean", "TRUE");
        }
        if let Some(compression) = &file_format.compression {
            rows.push(vec![
                "STAGE_FILE_FORMAT".to_string(),
                "COMPRESSION".to_string(),
                "String".to_string(),
                compression.clone(),
                "AUTO".to_string(),
            ]);
        }
        rows.push(vec![
            "STAGE_LOCATION".to_string(),
            "URL".to_string(),
            "String".to_string(),
            url,
            String::new(),
        ]);
        rows.push(vec![
            "STAGE".to_string(),
            "NAME".to_string(),
            "String".to_string(),
            reference.display_name(),
            String::new(),
        ]);
        Ok(string_result(
            StatementKind::Describe,
            &[
                "parent_property",
                "property",
                "property_type",
                "property_value",
                "property_default",
            ],
            rows,
        ))
    }

    /// `PUT <files> @stage[/path]`
    async fn put_files(
        &self,
        session: &mut Session,
        command: FileTransferText,
    ) -> Result<QueryResult, EmulatorError> {
        let stage = self.resolve_stage(session, &command.target).await?;
        let local_sources = expand_local_files(&command.source)?;
        std::fs::create_dir_all(&stage.directory)?;
        let auto_compress = command.bool_option("AUTO_COMPRESS").unwrap_or(true);
        let overwrite = command.bool_option("OVERWRITE").unwrap_or(false);
        let parallel = command
            .option("PARALLEL")
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(4);
        let sources = local_sources
            .iter()
            .map(|path| path.to_string_lossy().to_string())
            .collect::<Vec<_>>();
        let payload = serde_json::json!({
            "command": "UPLOAD",
            "src_locations": sources,
            "stageInfo": {
                "locationType": "LOCAL_FS",
                "location": stage.directory.to_string_lossy(),
                "creds": {},
            },
            "autoCompress": auto_compress,
            "sourceCompression": "AUTO_DETECT",
            "overwrite": overwrite,
            "parallel": parallel,
        });
        Ok(
            QueryResult::empty(Uuid::new_v4().to_string(), StatementKind::PutStage)
                .with_extra(payload),
        )
    }

    /// `GET @stage[/path] <local directory>`
    async fn get_files(
        &self,
        session: &mut Session,
        command: FileTransferText,
    ) -> Result<QueryResult, EmulatorError> {
        let stage = self.resolve_stage(session, &command.source).await?;
        let target = command.target.trim();
        let local_dir = crate::catalog::file_url_path(target).ok_or_else(|| {
            EmulatorError::Unsupported(format!(
                "GET destination '{target}' must be a local file:// path"
            ))
        })?;
        std::fs::create_dir_all(&local_dir)?;
        // `snowflake-connector-python` joins `stageInfo.location` with each of
        // these names, so they are relative to the stage's *root*, as Snowflake's
        // own payload carries them. A location that named the file itself would be
        // taken for a directory the client may create, which it is not.
        let sources = selected_files(&stage, None)?
            .into_iter()
            .map(|(relative, _)| relative)
            .collect::<Vec<_>>();
        if sources.is_empty() {
            return Err(EmulatorError::Sql(format!(
                "No files found for stage path '{}'",
                command.source
            )));
        }
        let payload = serde_json::json!({
            "command": "DOWNLOAD",
            "src_locations": sources,
            "localLocation": local_dir.to_string_lossy(),
            "stageInfo": {
                "locationType": "LOCAL_FS",
                "location": stage.root.to_string_lossy(),
                "creds": {},
            },
        });
        // No result columns, like `PUT`: the client performs the transfer and
        // reads the metadata from `data`. Snowflake's client-side `PUT`/`GET`
        // output is not a server result set, and the docs publish no column set
        // for it, so there is nothing to mirror here.
        Ok(
            QueryResult::empty(Uuid::new_v4().to_string(), StatementKind::GetStage)
                .with_extra(payload),
        )
    }

    pub(crate) async fn list_stage(
        &self,
        session: &mut Session,
        stage: &ObjectName,
        pattern: Option<&String>,
    ) -> Result<QueryResult, EmulatorError> {
        let target = object_name_text(stage);
        let resolved = self.resolve_stage(session, &target).await?;
        let entries = selected_files(&resolved, pattern.map(String::as_str))?;
        let mut rows = Vec::with_capacity(entries.len());
        for (relative, path) in entries {
            let (size, modified) = file_metadata(&path);
            rows.push(vec![
                staged_display_name(&resolved, &relative),
                size.to_string(),
                String::new(),
                modified,
            ]);
        }
        Ok(string_result(
            StatementKind::ListStage,
            &["name", "size", "md5", "last_modified"],
            rows,
        ))
    }

    pub(crate) async fn remove_stage_files(
        &self,
        session: &mut Session,
        stage: &ObjectName,
        pattern: Option<&String>,
    ) -> Result<QueryResult, EmulatorError> {
        let target = object_name_text(stage);
        let resolved = self.resolve_stage(session, &target).await?;
        let entries = selected_files(&resolved, pattern.map(String::as_str))?;
        let mut rows = Vec::with_capacity(entries.len());
        for (relative, path) in entries {
            let (size, modified) = file_metadata(&path);
            std::fs::remove_file(&path)?;
            rows.push(vec![
                staged_display_name(&resolved, &relative),
                size.to_string(),
                String::new(),
                modified,
                "removed".to_string(),
            ]);
        }
        Ok(string_result(
            StatementKind::RemoveStage,
            &["name", "size", "md5", "last_modified", "result"],
            rows,
        ))
    }
    pub(crate) async fn resolve_stage(
        &self,
        session: &Session,
        target: &str,
    ) -> Result<ResolvedStage, EmulatorError> {
        self.catalog
            .resolve_stage(&session.database, &session.schema, &session.user, target)
            .await
    }
}

fn status_result(kind: StatementKind, message: &str) -> QueryResult {
    QueryResult::status(Uuid::new_v4().to_string(), kind, message)
}

/// `db.schema.name` / `schema.name` / `name` as a validated (database, schema,
/// name) triple; `kind` names the object in the path-validation message.
pub(crate) fn split_schema_object_name(
    text: &str,
    session: &Session,
    kind: &str,
) -> Result<(String, String, String), EmulatorError> {
    let parts = text
        .split('.')
        .map(|part| part.trim().trim_matches('"').to_string())
        .collect::<Vec<_>>();
    let resolved = match parts.as_slice() {
        [name] => (
            session.database.clone(),
            session.schema.clone(),
            name.to_uppercase(),
        ),
        [schema, name] => (
            session.database.clone(),
            schema.to_uppercase(),
            name.to_uppercase(),
        ),
        [database, schema, name] => (
            database.to_uppercase(),
            schema.to_uppercase(),
            name.to_uppercase(),
        ),
        _ => return Err(EmulatorError::InvalidIdentifier(text.to_string())),
    };
    validate_path_identifier("database", &resolved.0)?;
    validate_path_identifier("schema", &resolved.1)?;
    validate_path_identifier(kind, &resolved.2)?;
    Ok(resolved)
}

/// Expand `file://` globs the way `PUT` expects: absolute paths, sorted.
fn expand_local_files(source: &str) -> Result<Vec<PathBuf>, EmulatorError> {
    let pattern = crate::catalog::file_url_path(source).ok_or_else(|| {
        EmulatorError::Unsupported(format!(
            "PUT source '{source}' must be a local file:// path"
        ))
    })?;
    let pattern = pattern.to_string_lossy().to_string();
    let options = glob::MatchOptions {
        case_sensitive: true,
        require_literal_separator: false,
        require_literal_leading_dot: false,
    };
    let mut files = Vec::new();
    let entries = glob::glob_with(&pattern, options).map_err(|error| {
        EmulatorError::Sql(format!("invalid PUT source pattern '{source}': {error}"))
    })?;
    for entry in entries {
        let path = entry.map_err(|error| {
            EmulatorError::Sql(format!("cannot expand PUT source '{source}': {error}"))
        })?;
        if path.is_file() {
            files.push(path);
        }
    }
    files.sort();
    if files.is_empty() {
        return Err(EmulatorError::Sql(format!("File doesn't exist: {pattern}")));
    }
    Ok(files)
}

/// The files a stage reference selects: its path is a *prefix*, not a directory.
///
/// "`<path>` is an optional case-sensitive path for files in the cloud storage
/// location (i.e. files have names that begin with a common string)"
/// (`sql-reference/sql/list`, and the same wording on the `COPY INTO` page, which
/// adds that the path "performs a prefix match against the file name"), so
/// `@stage/x.json` reads `x.json.gz` as well as `x.json`.
pub(crate) fn selected_files(
    stage: &ResolvedStage,
    pattern: Option<&str>,
) -> Result<Vec<(String, PathBuf)>, EmulatorError> {
    let prefix = stage
        .reference
        .sub_path()
        .to_string_lossy()
        .replace('\\', "/");
    staged_file_names(&stage.root, &prefix, pattern)
}

/// Files under a stage directory, relative to it, sorted by name.
///
/// `prefix` keeps only the names that begin with it. Snowflake's `<path>` on a
/// stage reference is such a prefix — "files have names that begin with a common
/// string" (`sql-reference/sql/get`) — so `@stage/report` selects
/// `report.csv` as well as `report/2024.csv`, and a `GET` reports the survivors
/// relative to the stage root.
pub(crate) fn staged_file_names(
    directory: &Path,
    prefix: &str,
    pattern: Option<&str>,
) -> Result<Vec<(String, PathBuf)>, EmulatorError> {
    // A stage path may name a single file (`LIST @stage/file.csv`).
    if !directory.is_dir() && !directory.is_file() {
        return Ok(Vec::new());
    }
    if directory.is_file() {
        return Ok(vec![(
            directory
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default(),
            directory.to_path_buf(),
        )]);
    }
    let matcher = pattern
        .map(|pattern| {
            regex::Regex::new(pattern).map_err(|error| {
                EmulatorError::Sql(format!("invalid PATTERN '{pattern}': {error}"))
            })
        })
        .transpose()?;
    let mut entries = Vec::new();
    collect_stage_files(directory, directory, prefix, matcher.as_ref(), &mut entries)?;
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(entries)
}

fn collect_stage_files(
    root: &Path,
    directory: &Path,
    prefix: &str,
    matcher: Option<&regex::Regex>,
    entries: &mut Vec<(String, PathBuf)>,
) -> Result<(), EmulatorError> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_stage_files(root, &path, prefix, matcher, entries)?;
            continue;
        }
        let relative = path.strip_prefix(root).unwrap_or(&path);
        if relative
            .components()
            .any(|component| component.as_os_str().to_string_lossy().starts_with('.'))
        {
            // Catalog sidecars (`*.sfemu_*.json`) are not stage files.
            continue;
        }
        let name = relative.to_string_lossy().replace('\\', "/");
        if !name.starts_with(prefix) {
            continue;
        }
        if matcher.is_some_and(|matcher| !matcher.is_match(&name)) {
            continue;
        }
        entries.push((name, path));
    }
    Ok(())
}

fn file_metadata(path: &Path) -> (u64, String) {
    let metadata = std::fs::metadata(path).ok();
    let size = metadata
        .as_ref()
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let modified = metadata
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs() as i64)
        .map(|seconds| {
            DateTime::from_timestamp(seconds, 0)
                .map(|instant| instant.format("%Y-%m-%d %H:%M:%S").to_string())
                .unwrap_or_default()
        })
        .unwrap_or_default();
    (size, modified)
}

/// `STAGE/path/file.csv` display name for a file of a resolved stage.
///
/// The name is the stage's own name followed by the file's path relative to the
/// stage root, whatever the reference's prefix was: `LIST @stage/x.json` reports
/// the file `x.json.gz` as `STAGE/x.json.gz`, not as `STAGE/x.json/x.json.gz`.
pub(crate) fn staged_display_name(stage: &ResolvedStage, relative: &str) -> String {
    format!("{}/{relative}", stage.reference.name)
}

/// Files of a resolved stage that match its file format.
pub(crate) fn stage_files(
    stage: &ResolvedStage,
    format: &StageFileFormat,
) -> Result<Vec<(String, PathBuf)>, EmulatorError> {
    let entries = selected_files(stage, None)?;
    let matched = entries
        .iter()
        .filter(|(name, _)| format_matches_file(format, name))
        .cloned()
        .collect::<Vec<_>>();
    if matched.is_empty() && stage.directory.is_file() {
        // `FROM @stage/file.csv` names one file directly, whatever its
        // extension says.
        let name = stage
            .directory
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_default();
        return Ok(vec![(name, stage.directory.clone())]);
    }
    Ok(matched)
}

/// The files a read of `stage` would consider, before its file type narrows them.
///
/// `FILES = (...)` names files relative to the stage path, so those are the
/// candidates; otherwise the location itself (honouring `PATTERN`) is. A name that
/// does not exist is kept here so that the type inference sees the extension it
/// was asked for, and [`super::copy_into`] reports the missing file once.
pub(crate) fn stage_candidates(
    stage: &ResolvedStage,
    files: Option<&[String]>,
    pattern: Option<&String>,
) -> Result<Vec<(String, PathBuf)>, EmulatorError> {
    let Some(names) = files else {
        return selected_files(stage, pattern.map(String::as_str));
    };
    Ok(names
        .iter()
        .map(|name| {
            let relative = name.trim_matches('\'').trim_start_matches('/').to_string();
            let path = stage.directory.join(&relative);
            (relative, path)
        })
        .collect())
}

/// `created_on` as a live account renders a `TIMESTAMP_LTZ`: in the session's
/// timezone with its offset, like every other `SHOW` timestamp.
pub(crate) fn format_created_on(created_on: Option<i64>, timezone: &str) -> String {
    let Some(millis) = created_on else {
        return String::new();
    };
    DateTime::from_timestamp_millis(millis)
        .map(|instant| super::show_timestamp(instant, timezone))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_put_and_get_text() {
        let put = parse_text_command("PUT file:///tmp/*.csv @stage/sub AUTO_COMPRESS=FALSE")
            .unwrap()
            .unwrap()
            .command;
        match put {
            TextStageCommand::Put(command) => {
                assert_eq!(command.source, "file:///tmp/*.csv");
                assert_eq!(command.target, "@stage/sub");
                assert_eq!(command.bool_option("AUTO_COMPRESS"), Some(false));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let get = parse_text_command("/* c */ get @stage/sub file:///tmp/out")
            .unwrap()
            .unwrap()
            .command;
        assert!(matches!(get, TextStageCommand::Get(_)));

        let describe = parse_text_command("DESC STAGE my_stage")
            .unwrap()
            .unwrap()
            .command;
        assert!(matches!(describe, TextStageCommand::DescribeStage { .. }));

        assert!(parse_text_command("SELECT 1").unwrap().is_none());
        // A second statement is counted, and reported by the count check, not by
        // this parser.
        let two = parse_text_command("PUT file:///tmp/a.csv @s; SELECT 1")
            .unwrap()
            .unwrap();
        assert_eq!(two.statements, 2);
        // The terminator of a single statement is not a second statement.
        for terminated in [
            "PUT file:///tmp/a.csv @s;",
            "PUT file:///tmp/a.csv @s; ",
            "PUT file:///tmp/a.csv @s;;",
            "GET @s file:///tmp/out;",
        ] {
            let parsed = parse_text_command(terminated)
                .unwrap_or_else(|error| panic!("{terminated}: {error}"))
                .unwrap_or_else(|| panic!("{terminated}: not a stage command"));
            assert_eq!(parsed.statements, 1, "{terminated}");
            assert!(
                matches!(
                    parsed.command,
                    TextStageCommand::Put(_) | TextStageCommand::Get(_)
                ),
                "{terminated}: {:?}",
                parsed.command
            );
        }
    }

    #[test]
    fn tokenizes_dialect_literals() {
        // `PUT`/`GET` are detected from the raw SQL, before literal
        // normalisation, so the scanner must accept Snowflake's escapes and
        // dollar quoting instead of reporting "unterminated".
        let escaped = tokenize("SELECT 'a\\'b'").expect("a backslash escape is balanced");
        assert_eq!(escaped, vec!["SELECT".to_string(), "a'b".to_string()]);
        let doubled = tokenize("SELECT 'a''b'").expect("doubling is balanced");
        assert_eq!(doubled, vec!["SELECT".to_string(), "a'b".to_string()]);
        let dollar = tokenize("SELECT $$a'b$$").expect("dollar quoting is opaque");
        assert_eq!(dollar, vec!["SELECT".to_string(), "a'b".to_string()]);
        // A quoted option value keeps its space but loses its delimiters.
        let option = tokenize("PUT file:///t/a.csv @s PATTERN='a b'").unwrap();
        assert_eq!(
            option,
            vec![
                "PUT".to_string(),
                "file:///t/a.csv".to_string(),
                "@s".to_string(),
                "PATTERN=a b".to_string(),
            ]
        );
    }

    #[test]
    fn tokenizes_quoted_arguments() {
        let tokens = tokenize("PUT file:///tmp/a b.csv @s PATTERN='a b'").unwrap();
        assert_eq!(
            tokens,
            vec![
                "PUT".to_string(),
                "file:///tmp/a".to_string(),
                "b.csv".to_string(),
                "@s".to_string(),
                "PATTERN=a b".to_string(),
            ]
        );
    }
}
