//! `RESAMPLE` — time-based gap filling.
//!
//! `RESAMPLE` is a `FROM` clause (`sql-reference/constructs/resample`) that
//! `sqlparser` cannot parse, so it is rewritten at the statement-text level into
//! equivalent SQL:
//!
//! ```sql
//! FROM t RESAMPLE(USING ts INCREMENT BY 1)
//! ```
//!
//! becomes a recursive series of epoch-aligned buckets per partition, left-joined
//! against the input rows:
//!
//! ```sql
//! WITH RECURSIVE src AS (SELECT *, <bucket> AS b FROM t),
//!      range AS (SELECT MIN(b) lo, MAX(b) hi FROM src),
//!      series AS (SELECT lo AS b FROM range
//!                 UNION ALL SELECT b + 1 FROM series, range WHERE b + 1 <= hi)
//! SELECT ... FROM series s LEFT JOIN src ON src.b = s.b
//! ```
//!
//! Input rows keep their own values; a bucket with no input row contributes one
//! generated row whose non-partition columns are `NULL` and whose time column is
//! the bucket start, as documented.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;

use crate::engine::session::Session;
use crate::error::EmulatorError;

/// The increment of a `RESAMPLE` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Increment {
    /// A numeric increment, for a numeric time column.
    Number(String),
    /// An `INTERVAL` increment, in seconds, for a date/time column.
    Seconds(i64),
}

/// A metadata column requested by the clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Metadata {
    IsGenerated(String),
    BucketStart(String),
}

/// A parsed `RESAMPLE(...)` clause.
#[derive(Debug, Clone)]
pub struct Clause {
    pub using: String,
    pub increment: Increment,
    pub partition_by: Vec<String>,
    pub metadata: Vec<Metadata>,
}

/// One `RESAMPLE(...)` occurrence: the factor it applies to and the clause text.
struct Found {
    /// Byte range of `factor RESAMPLE(...)` in the statement.
    start: usize,
    end: usize,
    factor: String,
    alias: Option<String>,
    clause: Clause,
}

fn find_clause(sql: &str) -> Result<Option<Found>, EmulatorError> {
    let characters: Vec<char> = sql.chars().collect();
    let mut index = 0;
    let mut quote: Option<char> = None;
    while index < characters.len() {
        let character = characters[index];
        if let Some(open) = quote {
            if character == open {
                quote = None;
            }
            index += 1;
            continue;
        }
        if character == '\'' || character == '"' {
            quote = Some(character);
            index += 1;
            continue;
        }
        if character.is_ascii_alphabetic() || character == '_' {
            let start = index;
            while index < characters.len()
                && (characters[index].is_ascii_alphanumeric() || characters[index] == '_')
            {
                index += 1;
            }
            let word: String = characters[start..index].iter().collect();
            if !word.eq_ignore_ascii_case("resample") {
                continue;
            }
            let mut open = index;
            while open < characters.len() && characters[open].is_whitespace() {
                open += 1;
            }
            if characters.get(open) != Some(&'(') {
                return Err(EmulatorError::Sql(
                    "RESAMPLE must be followed by a parenthesised clause".to_string(),
                ));
            }
            let close = matching_paren(&characters, open)?;
            let clause_text: String = characters[open + 1..close].iter().collect();
            let clause = parse_clause(&clause_text)?;
            let (factor_start, factor, alias) = factor_before(&characters, start)?;
            return Ok(Some(Found {
                start: byte_offset(&characters, factor_start),
                end: byte_offset(&characters, close + 1),
                factor,
                alias,
                clause,
            }));
        }
        index += 1;
    }
    Ok(None)
}

fn byte_offset(characters: &[char], index: usize) -> usize {
    characters[..index]
        .iter()
        .map(|character| character.len_utf8())
        .sum()
}

fn matching_paren(characters: &[char], open: usize) -> Result<usize, EmulatorError> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut index = open;
    while index < characters.len() {
        let character = characters[index];
        if let Some(inner) = quote {
            if character == inner {
                quote = None;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => quote = Some(character),
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Ok(index);
                }
            }
            _ => {}
        }
        index += 1;
    }
    Err(EmulatorError::Sql(
        "RESAMPLE clause is missing its closing parenthesis".to_string(),
    ))
}

/// The object reference (and optional alias) that `RESAMPLE` applies to.
///
/// Both `FROM t RESAMPLE(…)`, `FROM t x RESAMPLE(…)`, `FROM t AS x RESAMPLE(…)`
/// and `FROM (SELECT …) x RESAMPLE(…)` are accepted.
fn factor_before(
    characters: &[char],
    resample_start: usize,
) -> Result<(usize, String, Option<String>), EmulatorError> {
    fn skip_back(characters: &[char], index: &mut usize) {
        while *index > 0 && characters[*index - 1].is_whitespace() {
            *index -= 1;
        }
    }
    fn keyword(text: &str) -> bool {
        matches!(
            text.trim_matches('"').to_uppercase().as_str(),
            "FROM" | "JOIN" | "SELECT" | "WHERE" | "ON" | "USING" | "AS" | "LATERAL" | "TABLE"
        )
    }
    fn take_object(characters: &[char], end: usize) -> Result<(usize, String), EmulatorError> {
        if end > 0 && characters[end - 1] == ')' {
            let open = matching_open_paren(characters, end - 1)?;
            return Ok((open, characters[open..end].iter().collect()));
        }
        let start = word_start(characters, end);
        if start == end {
            return Err(EmulatorError::Sql(
                "RESAMPLE must follow a table or subquery".to_string(),
            ));
        }
        Ok((start, characters[start..end].iter().collect()))
    }

    let mut index = resample_start;
    skip_back(characters, &mut index);
    let (start, text) = take_object(characters, index)?;
    if text.starts_with('(') || keyword(&text) {
        return Ok((start, text, None));
    }

    // `AS alias`
    let mut before = start;
    skip_back(characters, &mut before);
    let as_start = word_start(characters, before);
    let previous: String = characters[as_start..before].iter().collect();
    if previous.eq_ignore_ascii_case("AS") {
        let mut object_end = as_start;
        skip_back(characters, &mut object_end);
        let (object_start, object) = take_object(characters, object_end)?;
        return Ok((object_start, object, Some(text)));
    }

    // Bare alias: `t x`. The token before it must not be a keyword.
    let mut object_end = start;
    skip_back(characters, &mut object_end);
    if object_end > 0
        && let Ok((object_start, object)) = take_object(characters, object_end)
        && !keyword(&object)
        && !object.is_empty()
    {
        return Ok((object_start, object, Some(text)));
    }
    Ok((start, text, None))
}

/// Matching `(` for the `)` at `close`.
fn matching_open_paren(characters: &[char], close: usize) -> Result<usize, EmulatorError> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut index = close;
    loop {
        let character = characters[index];
        if let Some(inner) = quote {
            if character == inner {
                quote = None;
            }
        } else {
            match character {
                '\'' | '"' => quote = Some(character),
                ')' => depth += 1,
                '(' => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(index);
                    }
                }
                _ => {}
            }
        }
        if index == 0 {
            return Err(EmulatorError::Sql(
                "unbalanced parentheses before RESAMPLE".to_string(),
            ));
        }
        index -= 1;
    }
}

/// Start of the identifier (or dotted name) ending at `end`.
fn word_start(characters: &[char], end: usize) -> usize {
    let mut index = end;
    while index > 0 {
        let character = characters[index - 1];
        if character.is_ascii_alphanumeric()
            || character == '_'
            || character == '.'
            || character == '"'
        {
            index -= 1;
        } else {
            break;
        }
    }
    index
}

/// Parse `USING … INCREMENT BY … [PARTITION BY …] [METADATA_COLUMNS …]`.
pub fn parse_clause(text: &str) -> Result<Clause, EmulatorError> {
    let tokens = tokenize(text)?;
    let mut position = 0;
    expect_word(&tokens, &mut position, "USING")?;
    let using = expect_identifier(&tokens, &mut position)?.to_string();
    expect_word(&tokens, &mut position, "INCREMENT")?;
    expect_word(&tokens, &mut position, "BY")?;
    let increment = parse_increment(&tokens, &mut position)?;
    let mut partition_by = Vec::new();
    let mut metadata = Vec::new();
    while position < tokens.len() {
        match &tokens[position] {
            Token::Word(word) if word.eq_ignore_ascii_case("PARTITION") => {
                position += 1;
                expect_word(&tokens, &mut position, "BY")?;
                loop {
                    partition_by.push(expect_identifier(&tokens, &mut position)?.to_string());
                    if matches!(tokens.get(position), Some(Token::Comma)) {
                        position += 1;
                    } else {
                        break;
                    }
                }
            }
            Token::Word(word) if word.eq_ignore_ascii_case("METADATA_COLUMNS") => {
                position += 1;
                loop {
                    metadata.push(parse_metadata(&tokens, &mut position)?);
                    if matches!(tokens.get(position), Some(Token::Comma)) {
                        position += 1;
                    } else {
                        break;
                    }
                }
            }
            other => {
                return Err(EmulatorError::Sql(format!(
                    "unexpected token '{other}' in RESAMPLE clause"
                )));
            }
        }
    }
    Ok(Clause {
        using,
        increment,
        partition_by,
        metadata,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Word(String),
    Number(String),
    Literal(String),
    Comma,
    Open,
    Close,
}

impl std::fmt::Display for Token {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Token::Word(word) => write!(formatter, "{word}"),
            Token::Number(number) => write!(formatter, "{number}"),
            Token::Literal(text) => write!(formatter, "'{text}'"),
            Token::Comma => write!(formatter, ","),
            Token::Open => write!(formatter, "("),
            Token::Close => write!(formatter, ")"),
        }
    }
}

fn tokenize(text: &str) -> Result<Vec<Token>, EmulatorError> {
    let characters: Vec<char> = text.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        match character {
            character if character.is_whitespace() => index += 1,
            ',' => {
                tokens.push(Token::Comma);
                index += 1;
            }
            '(' => {
                tokens.push(Token::Open);
                index += 1;
            }
            ')' => {
                tokens.push(Token::Close);
                index += 1;
            }
            '\'' => {
                let mut value = String::new();
                index += 1;
                loop {
                    match characters.get(index) {
                        None => {
                            return Err(EmulatorError::Sql(
                                "unterminated string in RESAMPLE clause".to_string(),
                            ));
                        }
                        Some('\'') => {
                            if characters.get(index + 1) == Some(&'\'') {
                                value.push('\'');
                                index += 2;
                            } else {
                                index += 1;
                                break;
                            }
                        }
                        Some(other) => {
                            value.push(*other);
                            index += 1;
                        }
                    }
                }
                tokens.push(Token::Literal(value));
            }
            character if character.is_ascii_digit() || character == '-' || character == '.' => {
                let start = index;
                while index < characters.len()
                    && (characters[index].is_ascii_digit() || characters[index] == '.')
                {
                    index += 1;
                }
                tokens.push(Token::Number(characters[start..index].iter().collect()));
            }
            _ => {
                let start = index;
                while index < characters.len()
                    && (characters[index].is_ascii_alphanumeric()
                        || characters[index] == '_'
                        || characters[index] == '.'
                        || characters[index] == '"')
                {
                    index += 1;
                }
                if start == index {
                    return Err(EmulatorError::Sql(format!(
                        "unexpected character '{character}' in RESAMPLE clause"
                    )));
                }
                tokens.push(Token::Word(characters[start..index].iter().collect()));
            }
        }
    }
    Ok(tokens)
}

fn expect_word(
    tokens: &[Token],
    position: &mut usize,
    expected: &str,
) -> Result<(), EmulatorError> {
    match tokens.get(*position) {
        Some(Token::Word(word)) if word.eq_ignore_ascii_case(expected) => {
            *position += 1;
            Ok(())
        }
        other => Err(EmulatorError::Sql(format!(
            "RESAMPLE clause expects {expected}, found {}",
            other.map(|token| token.to_string()).unwrap_or_default()
        ))),
    }
}

fn expect_identifier<'a>(
    tokens: &'a [Token],
    position: &mut usize,
) -> Result<&'a str, EmulatorError> {
    match tokens.get(*position) {
        Some(Token::Word(word)) => {
            *position += 1;
            Ok(word)
        }
        other => Err(EmulatorError::Sql(format!(
            "RESAMPLE clause expects a column name, found {}",
            other.map(|token| token.to_string()).unwrap_or_default()
        ))),
    }
}

fn parse_increment(tokens: &[Token], position: &mut usize) -> Result<Increment, EmulatorError> {
    match tokens.get(*position) {
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("INTERVAL") => {
            *position += 1;
            let text = match tokens.get(*position) {
                Some(Token::Literal(text)) => {
                    *position += 1;
                    text.clone()
                }
                other => {
                    return Err(EmulatorError::Sql(format!(
                        "RESAMPLE INCREMENT BY expects an interval literal, found {}",
                        other.map(|token| token.to_string()).unwrap_or_default()
                    )));
                }
            };
            Ok(Increment::Seconds(interval_seconds(&text)?))
        }
        Some(Token::Number(number)) => {
            let number = number.clone();
            *position += 1;
            let value = number.parse::<f64>().map_err(|_| {
                EmulatorError::Sql(format!("invalid RESAMPLE increment '{number}'"))
            })?;
            if value <= 0.0 {
                return Err(EmulatorError::Sql(
                    "RESAMPLE INCREMENT BY must be positive".to_string(),
                ));
            }
            Ok(Increment::Number(number))
        }
        other => Err(EmulatorError::Sql(format!(
            "RESAMPLE INCREMENT BY expects a number or an interval, found {}",
            other.map(|token| token.to_string()).unwrap_or_default()
        ))),
    }
}

/// `INTERVAL '5 minutes'` (or `INTERVAL '1 day, 2 hours'`) in seconds.
fn interval_seconds(text: &str) -> Result<i64, EmulatorError> {
    let mut total = 0i64;
    let mut found = false;
    for part in text.split(',') {
        let part = part.trim();
        let mut pieces = part.split_whitespace();
        let Some(amount) = pieces.next() else {
            continue;
        };
        let amount = amount.parse::<i64>().map_err(|_| {
            EmulatorError::Sql(format!("invalid interval amount '{amount}' in RESAMPLE"))
        })?;
        let unit = pieces.next().unwrap_or("seconds");
        let unit = unit.trim_end_matches('s').to_lowercase();
        let factor = match unit.as_str() {
            "second" => 1,
            "minute" => 60,
            "hour" => 3_600,
            "day" => 86_400,
            "week" => 604_800,
            "month" | "quarter" | "year" => {
                return Err(EmulatorError::Unsupported(format!(
                    "RESAMPLE: intervals in {unit}s are not supported; use days or smaller units"
                )));
            }
            other => {
                return Err(EmulatorError::Sql(format!(
                    "unknown interval unit '{other}' in RESAMPLE"
                )));
            }
        };
        total += amount * factor;
        found = true;
    }
    if !found {
        return Err(EmulatorError::Sql(
            "RESAMPLE INCREMENT BY interval is empty".to_string(),
        ));
    }
    if total < 1 {
        return Err(EmulatorError::Sql(
            "RESAMPLE intervals must be at least one second".to_string(),
        ));
    }
    Ok(total)
}

fn parse_metadata(tokens: &[Token], position: &mut usize) -> Result<Metadata, EmulatorError> {
    let name = expect_identifier(tokens, position)?.to_string();
    // `IS_GENERATED()` / `BUCKET_START()`
    if matches!(tokens.get(*position), Some(Token::Open)) {
        *position += 1;
        if !matches!(tokens.get(*position), Some(Token::Close)) {
            return Err(EmulatorError::Sql(format!(
                "RESAMPLE: {name}() takes no arguments"
            )));
        }
        *position += 1;
    }
    let alias = match tokens.get(*position) {
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("AS") => {
            *position += 1;
            Some(expect_identifier(tokens, position)?.to_string())
        }
        Some(Token::Word(word)) => {
            let word = word.clone();
            *position += 1;
            Some(word)
        }
        _ => None,
    };
    Ok(match name.to_uppercase().as_str() {
        "IS_GENERATED" => {
            Metadata::IsGenerated(alias.unwrap_or_else(|| "IS_GENERATED".to_string()))
        }
        "BUCKET_START" => {
            Metadata::BucketStart(alias.unwrap_or_else(|| "BUCKET_START".to_string()))
        }
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "RESAMPLE: unknown metadata column {other}"
            )));
        }
    })
}

// ---------------------------------------------------------------------------
// Materialisation
// ---------------------------------------------------------------------------

/// Rewrite every clause, returning the rewritten SQL and the temporary tables it
/// registered (which the caller drops when the statement ends).
pub async fn rewrite(session: &Session, sql: &str) -> Result<(String, Vec<String>), EmulatorError> {
    let mut sql = sql.to_string();
    let mut registered = Vec::new();
    while let Some(found) = find_clause(&sql)? {
        let (name, tables) = materialize(session, &found).await?;
        registered.extend(tables);
        let mut replacement = format!("\"{name}\"");
        if let Some(alias) = &found.alias {
            replacement.push_str(&format!(" AS \"{alias}\""));
        }
        sql.replace_range(found.start..found.end, &replacement);
    }
    Ok((sql, registered))
}

/// Run the clause and register its result as a temporary table.
async fn materialize(
    session: &Session,
    found: &Found,
) -> Result<(String, Vec<String>), EmulatorError> {
    let clause = &found.clause;
    // `RESAMPLE` is evaluated over the source object, so the rows are read first.
    let read = format!("SELECT * FROM {}", found.factor);
    let frame = session.context.sql(&read).await?;
    // The plan's schema survives an empty source, unlike the collected batches.
    let source_schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await?;
    let input = if batches.is_empty() {
        RecordBatch::new_empty(Arc::clone(&source_schema))
    } else {
        datafusion::arrow::compute::concat_batches(&source_schema, &batches)?
    };
    let columns = source_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let index_of = |name: &str| {
        columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(&unqualified(name)))
    };
    let using_index = index_of(&clause.using).ok_or_else(|| {
        EmulatorError::InvalidIdentifier(format!(
            "invalid identifier '{}' in RESAMPLE(USING …)",
            clause.using
        ))
    })?;
    let mut partition_indices = Vec::new();
    for partition in &clause.partition_by {
        partition_indices.push(index_of(partition).ok_or_else(|| {
            EmulatorError::InvalidIdentifier(format!(
                "invalid identifier '{partition}' in RESAMPLE(PARTITION BY …)"
            ))
        })?);
    }

    let rows = sample_rows(&input, using_index, &clause.increment)?;
    // Group the input rows by partition, keeping first-seen order.
    // Partition key (column index + value) and the rows belonging to it.
    type Group = (Vec<(usize, ScalarValue)>, Vec<usize>);
    let mut groups: Vec<Group> = Vec::new();
    for row in 0..input.num_rows() {
        let key = partition_indices
            .iter()
            .map(|index| value_at(input.column(*index), row).unwrap_or(ScalarValue::Null))
            .collect::<Vec<_>>();
        let position = groups.iter().position(|(existing, _)| {
            existing.len() == key.len()
                && existing
                    .iter()
                    .zip(&key)
                    .all(|((_, left), right)| left == right)
        });
        match position {
            Some(index) => groups[index].1.push(row),
            None => {
                let entries = partition_indices
                    .iter()
                    .zip(key)
                    .map(|(index, value)| (*index, value))
                    .collect();
                groups.push((entries, vec![row]));
            }
        }
    }

    // Build the output: for every bucket of every partition, the input rows that
    // fall into it, or one generated row.
    let mut planned: Vec<PlannedRow> = Vec::new();
    for (partition, rows_in_group) in &groups {
        let mut buckets: Vec<(i64, Vec<usize>)> = Vec::new();
        for row in rows_in_group {
            let bucket = rows.get(*row).copied().unwrap_or_default();
            match buckets.iter_mut().find(|(existing, _)| *existing == bucket) {
                Some((_, rows)) => rows.push(*row),
                None => buckets.push((bucket, vec![*row])),
            }
        }
        buckets.sort_by_key(|(bucket, _)| *bucket);
        let (low, _) = buckets.first().expect("at least one bucket").clone();
        let (high, _) = buckets.last().expect("at least one bucket").clone();
        let mut bucket = low;
        // Guard against a pathological range.
        let mut emitted = 0usize;
        while bucket <= high {
            emitted += 1;
            if emitted > 10_000_000 {
                return Err(EmulatorError::Sql(
                    "RESAMPLE generated too many rows".to_string(),
                ));
            }
            match buckets.iter().find(|(existing, _)| *existing == bucket) {
                Some((_, rows)) => {
                    for row in rows {
                        planned.push(PlannedRow::Existing { row: *row, bucket });
                    }
                }
                None => planned.push(PlannedRow::Generated {
                    bucket,
                    partition: partition.clone(),
                }),
            }
            bucket += 1;
        }
    }

    // Turn the plan into columns.
    let using_type = input.column(using_index).data_type().clone();
    let mut fields = source_schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    for metadata in &clause.metadata {
        fields.push(match metadata {
            Metadata::IsGenerated(alias) => Field::new(alias.clone(), DataType::Boolean, true),
            Metadata::BucketStart(alias) => Field::new(alias.clone(), using_type.clone(), true),
        });
    }
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (index, field) in source_schema.fields().iter().enumerate() {
        let mut values = Vec::with_capacity(planned.len());
        for row in &planned {
            values.push(match row {
                PlannedRow::Existing { row, .. } => value_at(input.column(index), *row)?,
                PlannedRow::Generated { bucket, partition } => {
                    if index == using_index {
                        bucket_value(*bucket, &clause.increment, &using_type)?
                    } else if let Some((_, value)) =
                        partition.iter().find(|(position, _)| *position == index)
                    {
                        value.clone()
                    } else {
                        ScalarValue::try_from(field.data_type())?
                    }
                }
            });
        }
        arrays.push(column_from_scalars(&values, field.data_type())?);
    }
    for metadata in &clause.metadata {
        let values = planned
            .iter()
            .map(|row| match metadata {
                Metadata::IsGenerated(_) => {
                    ScalarValue::Boolean(Some(matches!(row, PlannedRow::Generated { .. })))
                }
                Metadata::BucketStart(_) => match row {
                    PlannedRow::Existing { bucket, .. } | PlannedRow::Generated { bucket, .. } => {
                        bucket_value(*bucket, &clause.increment, &using_type)
                            .unwrap_or(ScalarValue::Null)
                    }
                },
            })
            .collect::<Vec<_>>();
        let data_type = match metadata {
            Metadata::IsGenerated(_) => DataType::Boolean,
            Metadata::BucketStart(_) => using_type.clone(),
        };
        arrays.push(column_from_scalars(&values, &data_type)?);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays)?;
    let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]])
        .map_err(EmulatorError::from)?;
    let name = format!("__sf_hidden_resample_{}", uuid::Uuid::new_v4().simple());
    session
        .context
        .register_table(name.as_str(), Arc::new(table))?;
    Ok((name.clone(), vec![name]))
}

enum PlannedRow {
    Existing {
        row: usize,
        bucket: i64,
    },
    Generated {
        bucket: i64,
        partition: Vec<(usize, ScalarValue)>,
    },
}

/// The bucket index of every input row.
fn sample_rows(
    input: &RecordBatch,
    using: usize,
    increment: &Increment,
) -> Result<Vec<i64>, EmulatorError> {
    let column = input.column(using);
    let mut buckets = Vec::with_capacity(input.num_rows());
    for row in 0..input.num_rows() {
        let value = value_at(column, row)?;
        buckets.push(bucket_of(&value, increment)?);
    }
    Ok(buckets)
}

/// Bucket index of a timestamp or numeric value, aligned to 1970-01-01.
fn bucket_of(value: &ScalarValue, increment: &Increment) -> Result<i64, EmulatorError> {
    match increment {
        Increment::Number(number) => {
            let step = number.parse::<f64>().map_err(|_| {
                EmulatorError::Sql(format!("invalid RESAMPLE increment '{number}'"))
            })?;
            let value = numeric(value)?;
            Ok((value / step).floor() as i64)
        }
        Increment::Seconds(seconds) => {
            let (ticks, per_second) = timestamp_ticks(value)?;
            let step = seconds.saturating_mul(per_second);
            Ok(ticks.div_euclid(step))
        }
    }
}

/// The value a generated row carries in the time column.
fn bucket_value(
    bucket: i64,
    increment: &Increment,
    data_type: &DataType,
) -> Result<ScalarValue, EmulatorError> {
    let value = match increment {
        Increment::Number(number) => {
            let step = number.parse::<f64>().map_err(|_| {
                EmulatorError::Sql(format!("invalid RESAMPLE increment '{number}'"))
            })?;
            ScalarValue::Float64(Some(bucket as f64 * step))
        }
        Increment::Seconds(seconds) => {
            let per_second = match data_type {
                DataType::Timestamp(unit, _) => ticks_per_second(unit),
                DataType::Date32 => 86_400,
                _ => {
                    return Err(EmulatorError::Sql(format!(
                        "RESAMPLE: an interval increment needs a date/time column, found                          {data_type}"
                    )));
                }
            };
            ScalarValue::Int64(Some(
                bucket.saturating_mul(*seconds).saturating_mul(per_second),
            ))
        }
    };
    Ok(value
        .cast_to(data_type)
        .unwrap_or(ScalarValue::try_from(data_type)?))
}

fn numeric(value: &ScalarValue) -> Result<f64, EmulatorError> {
    match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => Ok(value),
        _ => Err(EmulatorError::Sql(format!(
            "RESAMPLE: cannot use a {value} value as a time series column"
        ))),
    }
}

fn ticks_per_second(unit: &datafusion::arrow::datatypes::TimeUnit) -> i64 {
    use datafusion::arrow::datatypes::TimeUnit;
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// The timestamp's ticks since the epoch and how many ticks a second has.
fn timestamp_ticks(value: &ScalarValue) -> Result<(i64, i64), EmulatorError> {
    Ok(match value {
        ScalarValue::TimestampSecond(Some(ticks), _) => (*ticks, 1),
        ScalarValue::TimestampMillisecond(Some(ticks), _) => (*ticks, 1_000),
        ScalarValue::TimestampMicrosecond(Some(ticks), _) => (*ticks, 1_000_000),
        ScalarValue::TimestampNanosecond(Some(ticks), _) => (*ticks, 1_000_000_000),
        ScalarValue::Date32(Some(days)) => ((*days as i64) * 86_400, 1),
        ScalarValue::Date64(Some(millis)) => (*millis, 1_000),
        ScalarValue::TimestampSecond(None, _)
        | ScalarValue::TimestampMillisecond(None, _)
        | ScalarValue::TimestampMicrosecond(None, _)
        | ScalarValue::TimestampNanosecond(None, _) => (0, 1),
        other => {
            return Err(EmulatorError::Sql(format!(
                "RESAMPLE: an interval increment needs a date/time column, found {other}"
            )));
        }
    })
}

fn value_at(array: &ArrayRef, row: usize) -> Result<ScalarValue, EmulatorError> {
    Ok(ScalarValue::try_from_array(array, row)?)
}

fn column_from_scalars(
    values: &[ScalarValue],
    data_type: &DataType,
) -> Result<ArrayRef, EmulatorError> {
    if values.is_empty() {
        return Ok(datafusion::arrow::array::new_empty_array(data_type));
    }
    Ok(ScalarValue::iter_to_array(values.to_vec())?)
}

fn unqualified(name: &str) -> String {
    name.rsplit('.').next().unwrap_or(name).to_string()
}
