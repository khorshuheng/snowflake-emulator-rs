//! Named file formats: `CREATE`/`DROP`/`SHOW FILE FORMATS`.
//!
//! `sqlparser` has no grammar for any of the three statements (`CREATE FILE
//! FORMAT` fails with "Expected: an object type after CREATE", and `SHOW FILE
//! FORMATS LIKE 'A%'` parses as `SHOW VARIABLE FILE FORMATS` with the pattern
//! dropped), so they are read from the statement text. That is the same
//! convention `PUT`/`GET` and the function family already use, and it is why the
//! option pairs go straight to `engine/stage_file_format` — the table that parses
//! `CREATE STAGE ... FILE_FORMAT = (...)` and `COPY INTO ... FILE_FORMAT` — rather
//! than a second option parser existing for this statement.
//!
//! The resolution order a read follows is inline options, then the named format,
//! then the stage's own default, then the files' extensions; see
//! [`super::stage_file_format::read_format`] and
//! [`super::stage_file_format::infer_file_type`].

use chrono::Utc;
use datafusion::sql::sqlparser::ast::{ObjectName, ObjectNamePart};

use crate::catalog::{FileFormatDefinition, StageFileFormat};
use crate::engine::function_parse::Scanner;
use crate::engine::show_scope::{self, Scope};
use crate::engine::stage_file_format::apply_option_pairs;
use crate::engine::text_scan::split_top_level_commas;
use crate::engine::variables::strip_comments;
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};

use super::session::Session;
use super::stage::split_schema_object_name;
use super::{Engine, string_result};

/// Which of the three statements a request text is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileFormatCommand {
    Create,
    Drop,
    Show,
    /// `DESCRIBE FILE FORMAT` / `DESC FILE FORMAT`: recognised only so that the
    /// request gets a named error instead of a `sqlparser` message about a
    /// missing comma.
    Describe,
    /// `ALTER FILE FORMAT`, likewise.
    Alter,
}

/// The columns `SHOW FILE FORMATS` answers with: its documented output. The
/// `format_options` column the same page also lists is not modelled yet, and the
/// README says so.
const SHOW_FILE_FORMATS_COLUMNS: [&str; 8] = [
    "created_on",
    "name",
    "database_name",
    "schema_name",
    "type",
    "owner",
    "comment",
    "owner_role_type",
];

/// Recognise `CREATE [OR REPLACE] FILE FORMAT`, `DROP FILE FORMAT` and
/// `SHOW FILE FORMATS` from the statement text.
pub(crate) fn classify(sql: &str) -> Option<FileFormatCommand> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    if scanner.take_keyword("CREATE") {
        // Both modifiers are classified here so that `parse_create` can reject
        // `OR ALTER` by name instead of the request failing in the parser.
        let _ = scanner.take_keywords(&["OR", "REPLACE"]);
        let _ = scanner.take_keywords(&["OR", "ALTER"]);
        return scanner
            .at_keywords(&["FILE", "FORMAT"])
            .then_some(FileFormatCommand::Create);
    }
    if scanner.take_keyword("DROP") {
        return scanner
            .at_keywords(&["FILE", "FORMAT"])
            .then_some(FileFormatCommand::Drop);
    }
    if scanner.take_keyword("ALTER") {
        return scanner
            .at_keywords(&["FILE", "FORMAT"])
            .then_some(FileFormatCommand::Alter);
    }
    if scanner.take_keyword("DESCRIBE") || scanner.take_keyword("DESC") {
        return scanner
            .at_keywords(&["FILE", "FORMAT"])
            .then_some(FileFormatCommand::Describe);
    }
    if scanner.take_keyword("SHOW") {
        // The output modifiers sqlparser itself accepts after SHOW are stepped
        // over so that `SHOW TERSE FILE FORMATS` reaches `parse_show` and is named
        // there, instead of falling through to the `SHOW VARIABLE` planner error.
        while ["TERSE", "EXTENDED", "FULL", "EXTERNAL", "SESSION", "GLOBAL"]
            .iter()
            .any(|keyword| scanner.take_keyword(keyword))
        {}
        return scanner
            .at_keywords(&["FILE", "FORMATS"])
            .then_some(FileFormatCommand::Show);
    }
    None
}

#[derive(Debug, Clone)]
struct ParsedCreateFileFormat {
    or_replace: bool,
    if_not_exists: bool,
    /// `db.schema.name` as written; [`split_schema_object_name`] resolves it.
    name: String,
    pairs: Vec<(String, String)>,
    comment: Option<String>,
}

#[derive(Debug, Clone)]
struct ParsedDropFileFormat {
    if_exists: bool,
    names: Vec<String>,
}

/// The `SHOW FILE FORMATS` clauses, resolved later against the catalog.
#[derive(Debug, Clone)]
enum ShowFileFormatScope {
    /// No `IN`: the session database, as the docs describe for a database in use.
    Default,
    Account,
    Database(Option<String>),
    /// The parts as written: one is a schema of the session database, two are
    /// `database.schema`. Kept apart so a quoted name containing a dot cannot be
    /// mistaken for a qualified one.
    Schema(Vec<String>),
}

impl Engine {
    pub(crate) async fn execute_file_format_command(
        &self,
        session: &Session,
        command: FileFormatCommand,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            FileFormatCommand::Create => self.create_file_format(session, sql).await,
            FileFormatCommand::Drop => self.drop_file_format(session, sql).await,
            FileFormatCommand::Show => self.show_file_formats(session, sql).await,
            FileFormatCommand::Describe => Err(EmulatorError::Unsupported(
                "DESCRIBE FILE FORMAT is not implemented".to_string(),
            )),
            FileFormatCommand::Alter => Err(EmulatorError::Unsupported(
                "ALTER FILE FORMAT is not implemented".to_string(),
            )),
        }
    }

    async fn create_file_format(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = parse_create_file_format(sql)?;
        let (database, schema, name) =
            split_schema_object_name(&parsed.name, session, "file format")?;
        let format = apply_option_pairs(&StageFileFormat::default(), &parsed.pairs)?;
        let definition = FileFormatDefinition {
            name: name.clone(),
            format,
            comment: parsed.comment,
            created_on: Some(Utc::now().timestamp_millis()),
        };
        // `IF NOT EXISTS` on an existing object succeeds without changing it, which
        // the status message says so a caller can tell the two apart.
        let existed = parsed.if_not_exists
            && self
                .catalog
                .file_format_definition(&database, &schema, &name)
                .await
                .is_some();
        let stored = self
            .catalog
            .define_file_format(
                &database,
                &schema,
                definition,
                parsed.or_replace,
                parsed.if_not_exists,
            )
            .await?;
        let message = if existed {
            format!(
                "File format {} already exists, statement succeeded.",
                stored.name
            )
        } else {
            format!("File format {} successfully created.", stored.name)
        };
        Ok(QueryResult::status(
            uuid::Uuid::new_v4().to_string(),
            StatementKind::CreateFileFormat,
            &message,
        ))
    }

    async fn drop_file_format(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = parse_drop_file_format(sql)?;
        for name in &parsed.names {
            let (database, schema, format_name) =
                split_schema_object_name(name, session, "file format")?;
            let removed = self
                .catalog
                .drop_file_format(&database, &schema, &format_name)
                .await;
            if !removed && !parsed.if_exists {
                return Err(EmulatorError::Sql(format!(
                    "File format '{database}.{schema}.{format_name}' does not exist or not \
                     authorized."
                )));
            }
        }
        Ok(QueryResult::status(
            uuid::Uuid::new_v4().to_string(),
            StatementKind::DropFileFormat,
            "File format successfully dropped.",
        ))
    }

    async fn show_file_formats(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let (pattern, requested) = parse_show_file_formats(sql)?;
        let scope = self.file_format_scope(session, requested).await?;
        let pattern = pattern.as_deref();
        let mut rows = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                if schema.eq_ignore_ascii_case(crate::catalog::INFORMATION_SCHEMA_SCHEMA) {
                    continue;
                }
                for definition in self
                    .catalog
                    .file_format_definitions(&database, &schema)
                    .await
                {
                    if !pattern.is_none_or(|pattern| {
                        crate::engine::str_semantics::like_match(
                            &definition.name,
                            pattern,
                            None,
                            true,
                        )
                    }) {
                        continue;
                    }
                    // `created_on` is a TIMESTAMP_LTZ, as every SHOW timestamp
                    // is: rendered in the session timezone with its offset.
                    let created_on = definition
                        .created_on
                        .and_then(chrono::DateTime::from_timestamp_millis)
                        .map(|time| super::show_timestamp(time, &session.timezone))
                        .unwrap_or_default();
                    rows.push(vec![
                        created_on,
                        definition.name.clone(),
                        database.to_uppercase(),
                        schema.to_uppercase(),
                        definition.format.file_type.as_str().to_string(),
                        "EMULATOR_USER".to_string(),
                        definition.comment.clone().unwrap_or_default(),
                        "ROLE".to_string(),
                    ]);
                }
            }
        }
        rows.truncate(show_scope::ROW_LIMIT);
        Ok(string_result(
            StatementKind::Show,
            &SHOW_FILE_FORMATS_COLUMNS,
            rows,
        ))
    }

    /// Resolve the `IN …` clause of `SHOW FILE FORMATS` into a validated scope.
    async fn file_format_scope(
        &self,
        session: &Session,
        requested: ShowFileFormatScope,
    ) -> Result<Scope, EmulatorError> {
        match requested {
            ShowFileFormatScope::Default => Ok(Scope {
                databases: Some(vec![session.database.clone()]),
                schema: None,
            }),
            ShowFileFormatScope::Account => Ok(Scope {
                databases: None,
                schema: None,
            }),
            ShowFileFormatScope::Database(database) => {
                let database = database.unwrap_or_else(|| session.database.clone());
                self.require_database(&database).await?;
                Ok(Scope {
                    databases: Some(vec![database]),
                    schema: None,
                })
            }
            ShowFileFormatScope::Schema(parts) => {
                // The docs allow a bare schema name and a fully qualified
                // `db.schema`; both land in the same place.
                let (database, schema) = match parts.as_slice() {
                    [] => (session.database.clone(), session.schema.clone()),
                    [schema] => (session.database.clone(), schema.clone()),
                    [database, schema] => (database.clone(), schema.clone()),
                    more => {
                        return Err(EmulatorError::Sql(format!(
                            "SHOW FILE FORMATS IN SCHEMA expects a schema name, not '{}'",
                            more.join(".")
                        )));
                    }
                };
                self.require_schema(&database, &schema).await?;
                Ok(Scope {
                    databases: Some(vec![database]),
                    schema: Some(schema),
                })
            }
        }
    }
}

fn parse_create_file_format(sql: &str) -> Result<ParsedCreateFileFormat, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("CREATE")?;
    if scanner.at_keywords(&["OR", "ALTER"]) {
        return Err(EmulatorError::Unsupported(
            "CREATE OR ALTER FILE FORMAT is not implemented".to_string(),
        ));
    }
    let or_replace = scanner.take_keywords(&["OR", "REPLACE"]);
    if ["TEMP", "TEMPORARY", "VOLATILE"]
        .iter()
        .any(|keyword| scanner.take_keyword(keyword))
    {
        return Err(EmulatorError::Unsupported(
            "temporary file formats are not implemented".to_string(),
        ));
    }
    scanner.expect_keywords(&["FILE", "FORMAT"])?;
    let if_not_exists = scanner.take_keywords(&["IF", "NOT", "EXISTS"]);
    if if_not_exists && or_replace {
        return Err(EmulatorError::Sql(
            "CREATE OR REPLACE and IF NOT EXISTS are mutually exclusive".to_string(),
        ));
    }
    let name = object_name_text(&scanner.take_object_name()?);
    let mut pairs = Vec::new();
    let mut comment = None;
    loop {
        // The docs write the options space separated; a comma is accepted too.
        while scanner.take_char(',') {}
        let rest = scanner.rest().trim();
        // A trailing `;` ends the statement, and `expect_end` accepts it.
        if rest.is_empty() || rest.starts_with(';') {
            break;
        }
        let key = scanner.take_identifier()?;
        scanner.expect_char('=')?;
        // `COMMENT` is a top-level clause of the statement, not a format option;
        // every other key belongs to the one shared option table.
        if key.eq_ignore_ascii_case("COMMENT") {
            comment = Some(scanner.take_property_value()?);
            continue;
        }
        if scanner.rest().trim_start().starts_with('(') {
            // `NULL_IF = ('\N', 'NULL')`: a list contributes one pair per element.
            let group = scanner.take_group()?;
            for item in split_top_level_commas(&group) {
                pairs.push((key.clone(), unquote_option(item)));
            }
            continue;
        }
        pairs.push((key, scanner.take_property_value()?));
    }
    scanner.expect_end("CREATE FILE FORMAT")?;
    Ok(ParsedCreateFileFormat {
        or_replace,
        if_not_exists,
        name,
        pairs,
        comment,
    })
}

fn parse_drop_file_format(sql: &str) -> Result<ParsedDropFileFormat, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("DROP")?;
    scanner.expect_keywords(&["FILE", "FORMAT"])?;
    let if_exists = scanner.take_keywords(&["IF", "EXISTS"]);
    let mut names = Vec::new();
    loop {
        names.push(object_name_text(&scanner.take_object_name()?));
        if !scanner.take_char(',') {
            break;
        }
    }
    scanner.expect_end("DROP FILE FORMAT")?;
    Ok(ParsedDropFileFormat { if_exists, names })
}

fn parse_show_file_formats(
    sql: &str,
) -> Result<(Option<String>, ShowFileFormatScope), EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("SHOW")?;
    scanner.expect_keywords(&["FILE", "FORMATS"])?;
    let mut pattern = None;
    let mut scope = ShowFileFormatScope::Default;
    loop {
        if scanner.take_keyword("LIKE") {
            if pattern.is_some() {
                return Err(EmulatorError::Sql(
                    "SHOW FILE FORMATS takes one LIKE pattern".to_string(),
                ));
            }
            pattern = Some(scanner.take_property_value()?);
            continue;
        }
        if scanner.take_keyword("IN") {
            if !matches!(scope, ShowFileFormatScope::Default) {
                return Err(EmulatorError::Sql(
                    "SHOW FILE FORMATS takes one IN clause".to_string(),
                ));
            }
            scope = parse_show_file_format_scope(&mut scanner)?;
            continue;
        }
        break;
    }
    // The documented clause set is `LIKE` and `IN`; anything else (`STARTS WITH`,
    // `LIMIT`, `TERSE`) is named instead of silently listing the session schema.
    let trailing = scanner
        .rest()
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_string();
    if !trailing.is_empty() {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW FILE FORMATS clause '{trailing}' is not documented"
        )));
    }
    Ok((pattern, scope))
}

fn parse_show_file_format_scope(
    scanner: &mut Scanner<'_>,
) -> Result<ShowFileFormatScope, EmulatorError> {
    if scanner.take_keyword("ACCOUNT") {
        return Ok(ShowFileFormatScope::Account);
    }
    if scanner.take_keyword("DATABASE") {
        return Ok(ShowFileFormatScope::Database(
            scanner.take_optional_object_name()?.last().cloned(),
        ));
    }
    // `APPLICATION` and `APPLICATION PACKAGE` are documented scopes; the emulator
    // models neither, and reading one as a bare schema name would answer
    // "schema APPLICATION does not exist".
    if scanner.take_keyword("APPLICATION") {
        return Err(EmulatorError::Unsupported(
            "SHOW FILE FORMATS IN APPLICATION is not implemented".to_string(),
        ));
    }
    let schema_keyword = scanner.take_keyword("SCHEMA");
    let name = scanner.take_optional_object_name()?;
    match (schema_keyword, name.is_empty()) {
        // `IN <schema_name>` is documented for this statement.
        (false, true) => {
            Err(scanner.unexpected("where ACCOUNT, DATABASE or a schema name is required"))
        }
        (_, true) => Ok(ShowFileFormatScope::Schema(Vec::new())),
        (_, false) => Ok(ShowFileFormatScope::Schema(name)),
    }
}

/// The text of an object name, keeping the case of a quoted part.
fn object_name_text(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => ident.value.clone(),
            other => other.to_string(),
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// `'NULL'` -> `NULL` for a list element; the shared option table unescapes the
/// rest (`\t`, `\\`), as it does for the AST path.
fn unquote_option(item: &str) -> String {
    item.trim()
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .map(|value| value.replace("''", "'"))
        .unwrap_or_else(|| item.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sql: &str) -> ParsedCreateFileFormat {
        parse_create_file_format(sql).expect("the statement parses")
    }

    fn format_of(parsed: &ParsedCreateFileFormat) -> StageFileFormat {
        apply_option_pairs(&StageFileFormat::default(), &parsed.pairs).expect("the options apply")
    }

    #[test]
    fn classifies_the_three_statements() {
        assert_eq!(
            classify("CREATE FILE FORMAT f1 TYPE = CSV"),
            Some(FileFormatCommand::Create)
        );
        assert_eq!(
            classify("  create or replace file format f1"),
            Some(FileFormatCommand::Create)
        );
        assert_eq!(
            classify("-- note\nDROP FILE FORMAT IF EXISTS f1"),
            Some(FileFormatCommand::Drop)
        );
        assert_eq!(
            classify("SHOW FILE FORMATS LIKE 'A%'"),
            Some(FileFormatCommand::Show)
        );
        // The statements this module does not implement are still recognised, so
        // they answer by name rather than with a parser message.
        assert_eq!(
            classify("ALTER FILE FORMAT f SET COMMENT = 'x'"),
            Some(FileFormatCommand::Alter)
        );
        assert_eq!(
            classify("DESC FILE FORMAT f"),
            Some(FileFormatCommand::Describe)
        );
        // A table named `file_format` is not this family.
        assert_eq!(classify("CREATE TABLE file_format (a INT)"), None);
        assert_eq!(classify("SELECT * FROM file_formats"), None);
    }

    #[test]
    fn parses_create_options_and_comment() {
        let parsed = create(
            "CREATE FILE FORMAT my_fmt TYPE = CSV SKIP_HEADER = 1 \
             FIELD_DELIMITER = '|' NULL_IF = ('NULL', 'null') COMMENT = 'kept'",
        );
        assert!(!parsed.or_replace);
        assert_eq!(parsed.name, "MY_FMT");
        assert_eq!(parsed.comment.as_deref(), Some("kept"));
        let format = format_of(&parsed);
        assert_eq!(format.skip_header, 1);
        assert_eq!(format.field_delimiter.as_deref(), Some("|"));
        assert_eq!(format.null_if, vec!["NULL".to_string(), "null".to_string()]);
    }

    #[test]
    fn parses_comma_separated_options_and_qualified_names() {
        let parsed = create(
            "CREATE OR REPLACE FILE FORMAT db.s.\"My Fmt\" TYPE=JSON, STRIP_OUTER_ARRAY=TRUE",
        );
        assert!(parsed.or_replace);
        assert_eq!(parsed.name, "DB.S.My Fmt");
        assert_eq!(format_of(&parsed).file_type.as_str(), "JSON");
        assert!(format_of(&parsed).strip_outer_array);
    }

    #[test]
    fn rejects_temporary_or_alter_and_conflicting_modifiers() {
        let temp = parse_create_file_format("CREATE TEMPORARY FILE FORMAT f").unwrap_err();
        assert!(
            temp.to_string().contains("temporary file formats"),
            "{temp}"
        );
        let alter = parse_create_file_format("CREATE OR ALTER FILE FORMAT f").unwrap_err();
        assert!(alter.to_string().contains("CREATE OR ALTER"), "{alter}");
        let both =
            parse_create_file_format("CREATE OR REPLACE FILE FORMAT IF NOT EXISTS f").unwrap_err();
        assert!(both.to_string().contains("mutually exclusive"), "{both}");
    }

    #[test]
    fn parses_show_like_and_scope() {
        assert_eq!(
            parse_show_file_formats("SHOW FILE FORMATS").unwrap().0,
            None
        );
        let (pattern, scope) =
            parse_show_file_formats("SHOW FILE FORMATS LIKE 'a%' IN SCHEMA other").unwrap();
        assert_eq!(pattern.as_deref(), Some("a%"));
        assert!(matches!(
            scope,
            ShowFileFormatScope::Schema(parts) if parts == vec!["OTHER".to_string()]
        ));
        let (_, scope) = parse_show_file_formats("SHOW FILE FORMATS IN DATABASE db1").unwrap();
        assert!(matches!(scope, ShowFileFormatScope::Database(Some(name)) if name == "DB1"));
        let (_, scope) = parse_show_file_formats("SHOW FILE FORMATS IN ACCOUNT").unwrap();
        assert!(matches!(scope, ShowFileFormatScope::Account));
        let error = parse_show_file_formats("SHOW FILE FORMATS STARTS WITH 'a'").unwrap_err();
        assert!(error.to_string().contains("STARTS WITH"), "{error}");
    }

    #[test]
    fn parses_drop_names() {
        let parsed = parse_drop_file_format("DROP FILE FORMAT IF EXISTS a, b").unwrap();
        assert!(parsed.if_exists);
        assert_eq!(parsed.names, vec!["A".to_string(), "B".to_string()]);
    }
}
