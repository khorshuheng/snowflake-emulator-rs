use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;

use chrono::{DateTime, Duration};
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::sql::sqlparser::ast::{
    CastKind, DataType as SqlDataType, Expr, Ident, Insert, ObjectName, SetExpr, Statement,
    Value as SqlValue, Visit, VisitMut, Visitor, VisitorMut,
};
use serde_json::Value;

/// Prefix used for the internal placeholder names a positional bind is given.
///
/// The AST-level rewriter gives every client placeholder a stable identity
/// before query rewrites can duplicate an expression. Positional placeholders
/// cannot use `$1`, `$2`, ... because Snowflake also reads `$1` as a column
/// position (stage columns and `VALUES` columns); a named internal placeholder
/// keeps the two apart while the query is rewritten.
pub const POSITIONAL_PLACEHOLDER_PREFIX: &str = "__sfemu_bind_";

fn positional_placeholder_name(position: usize) -> String {
    format!("{POSITIONAL_PLACEHOLDER_PREFIX}{position}")
}

/// Rewrite client placeholders in a parsed statement to the stable form the
/// planner executes.
///
/// `?` (and `?N`) become internal named placeholders numbered in statement
/// order; `:1` becomes the internal placeholder for binding 1; `:name` becomes
/// the named placeholder `$name`. Existing `$<n>` column positions and session
/// `$<name>` references are left alone. Running this before the query rewrites
/// means a rewrite that duplicates an expression duplicates the same placeholder
/// identity, so one client binding still supplies every copy.
pub fn normalize_placeholders(statement: &mut Statement) -> HashMap<String, usize> {
    struct Normalizer<'a> {
        next_positional: &'a mut usize,
        numeric: bool,
        named_positions: &'a mut HashMap<String, usize>,
    }

    impl VisitorMut for Normalizer<'_> {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::Placeholder(placeholder) = &mut value.value else {
                return ControlFlow::Continue(());
            };
            normalize_placeholder(
                placeholder,
                self.next_positional,
                self.numeric,
                self.named_positions,
            );
            ControlFlow::Continue(())
        }
    }

    fn normalize_placeholder(
        placeholder: &mut String,
        next: &mut usize,
        numeric: bool,
        named_positions: &mut HashMap<String, usize>,
    ) {
        let Some(rest) = placeholder.strip_prefix('?') else {
            if let Some(rest) = placeholder.strip_prefix(':') {
                if !rest.is_empty() && rest.chars().all(|character| character.is_ascii_digit()) {
                    match rest.parse::<usize>() {
                        Ok(0) => *placeholder = "$0".to_string(),
                        Ok(position) if numeric => *placeholder = format!("${position}"),
                        Ok(position) => {
                            *placeholder = format!("${}", positional_placeholder_name(position));
                        }
                        Err(_) => *placeholder = format!("${rest}"),
                    }
                } else if numeric {
                    let position = if let Some(position) = named_positions.get(rest) {
                        *position
                    } else {
                        *next += 1;
                        named_positions.insert(rest.to_string(), *next);
                        *next
                    };
                    *placeholder = format!("${position}");
                } else {
                    *placeholder = format!("${rest}");
                }
            }
            return;
        };
        if rest.is_empty() {
            *next += 1;
            *placeholder = if numeric {
                format!("${next}")
            } else {
                format!("${}", positional_placeholder_name(*next))
            };
        } else if rest.chars().all(|character| character.is_ascii_digit()) {
            match rest.parse::<usize>() {
                Ok(0) => *placeholder = "$0".to_string(),
                Ok(position) if numeric => *placeholder = format!("${position}"),
                Ok(position) => {
                    *placeholder = format!("${}", positional_placeholder_name(position));
                }
                Err(_) => *placeholder = format!("$?{rest}"),
            }
        }
    }

    // DataFusion reads a placeholder inside INSERT ... VALUES as a positional
    // `$N` during insert type inference, including one inside a rewrite wrapper
    // such as the BINARY decoder, so that shape keeps numeric names. Every other
    // statement uses the internal named placeholder so it cannot collide with a
    // Snowflake `$N` column position.
    let numeric = matches!(
        statement,
        Statement::Insert(insert)
            if insert
                .source
                .as_deref()
                .is_some_and(|source| matches!(source.body.as_ref(), SetExpr::Values(_)))
    );
    let mut next = 0;
    let mut named_positions = HashMap::new();
    let mut normalizer = Normalizer {
        next_positional: &mut next,
        numeric,
        named_positions: &mut named_positions,
    };
    let _ = statement.visit(&mut normalizer);
    named_positions
}

/// Rename the positional placeholders in an AST before the TZ rewrites consume
/// them selectively.
///
/// The rewrite must know each placeholder's position in the original statement
/// even when the placeholder sits inside a nested expression and is left for the
/// query planner; otherwise a later direct placeholder consumes the wrong
/// positional entry. `:name` is normalized to `$name` at the same time so the
/// named lookup is not confused by the colon.
pub fn name_bind_placeholders<T: VisitMut>(node: &mut T) {
    struct Namer {
        next: usize,
    }

    impl VisitorMut for Namer {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::Placeholder(placeholder) = &mut value.value else {
                return ControlFlow::Continue(());
            };
            if let Some(rest) = placeholder.strip_prefix('?') {
                if rest.is_empty() {
                    self.next += 1;
                    *placeholder = format!("${}", positional_placeholder_name(self.next));
                } else if let Ok(position) = rest.parse::<usize>() {
                    if position > 0 {
                        *placeholder = format!("${}", positional_placeholder_name(position));
                    }
                }
            } else if let Some(rest) = placeholder.strip_prefix(':') {
                if !rest.is_empty() && rest.chars().all(|character| character.is_ascii_digit()) {
                    if let Ok(position) = rest.parse::<usize>()
                        && position > 0
                    {
                        *placeholder = format!("${}", positional_placeholder_name(position));
                    }
                } else {
                    *placeholder = format!("${rest}");
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut namer = Namer { next: 0 };
    let _ = node.visit(&mut namer);
}

/// Re-encode the unconsumed positional bind entries under their internal
/// placeholder names, so placeholders left in the AST still name their own
/// binding after a selective rewrite.
pub fn encode_remaining_positional_bindings(
    entries: &[BindEntry],
    consumed: &[bool],
) -> Option<Value> {
    let mut bindings = serde_json::Map::new();
    for (index, entry) in entries.iter().enumerate() {
        if consumed.get(index).copied().unwrap_or(false) {
            continue;
        }
        bindings.insert(
            positional_placeholder_name(index + 1),
            serde_json::json!({ "type": entry.type_name, "value": entry.value }),
        );
    }
    if bindings.is_empty() {
        None
    } else {
        Some(Value::Object(bindings))
    }
}

/// Error for an array/batch bind outside the one statement shape Snowflake
/// supports.
pub fn array_bind_unsupported_error() -> EmulatorError {
    EmulatorError::Unsupported(
        "array bind parameters are only supported for INSERT ... VALUES with a single row of bind variables"
            .to_string(),
    )
}

/// Whether an `INSERT` has the one shape Snowflake allows array binds on: a
/// single `VALUES` row whose cells are all bind variables.
pub fn insert_supports_array_bind(insert: &Insert) -> bool {
    let Some(source) = insert.source.as_deref() else {
        return false;
    };
    let SetExpr::Values(values) = source.body.as_ref() else {
        return false;
    };
    values.rows.len() == 1
        && values.rows[0].content.iter().all(|value| {
            matches!(
                value,
                Expr::Value(value) if matches!(value.value, SqlValue::Placeholder(_))
            )
        })
}

/// Count the client bind variables in a statement before rewrites duplicate
/// expressions or normalize the placeholder text.
///
/// `?` counts occurrences; numeric `:N` counts the highest referenced binding;
/// named `:name` counts distinct names (a named bind is reusable). `$N` column
/// positions and `$name` session variables are not client binds.
pub fn count_placeholders<T: Visit>(node: &T) -> usize {
    struct Counter {
        positional: usize,
        numeric: usize,
        named: BTreeSet<String>,
    }

    impl Visitor for Counter {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::Placeholder(placeholder) = &value.value else {
                return ControlFlow::Continue(());
            };
            if let Some(rest) = placeholder.strip_prefix('?') {
                if rest.is_empty() {
                    self.positional += 1;
                } else if let Ok(position) = rest.parse::<usize>() {
                    self.numeric = self.numeric.max(position);
                }
            } else if let Some(rest) = placeholder.strip_prefix(':') {
                if rest.is_empty() {
                    return ControlFlow::Continue(());
                }
                if rest.chars().all(|character| character.is_ascii_digit()) {
                    if let Ok(position) = rest.parse::<usize>() {
                        self.numeric = self.numeric.max(position);
                    }
                } else {
                    self.named.insert(rest.to_string());
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut counter = Counter {
        positional: 0,
        numeric: 0,
        named: BTreeSet::new(),
    };
    let _ = node.visit(&mut counter);
    if !counter.named.is_empty() && counter.positional == 0 && counter.numeric == 0 {
        counter.named.len()
    } else {
        counter.positional + counter.numeric + counter.named.len()
    }
}

/// Replace a typed `TIMESTAMP_TZ` bind with the cast expression the planner
/// already understands, preserving both the instant and the encoded offset.
///
/// An Arrow timestamp scalar carries only an instant and a zone name, while a
/// Snowflake `TIMESTAMP_TZ` value carries a fixed minute offset per value. The
/// engine's timestamp-with-zone rewrites already carry that offset when they see
/// a `CAST('... +hh:mm' AS TIMESTAMP_TZ)` expression, so a typed bind is inlined
/// as that expression instead of being handed to DataFusion as a UTC scalar.
pub fn inline_typed_placeholders<T: VisitMut>(
    node: &mut T,
    bindings: Option<&Value>,
) -> Result<(), EmulatorError> {
    let decoded = decode_bindings(bindings)?;
    let (positional, named) = match &decoded {
        DecodedBindings::Positional(entries) => (Some(entries.as_slice()), None),
        DecodedBindings::Named(entries) => (None, Some(entries.as_slice())),
        DecodedBindings::None | DecodedBindings::Batch(_) => (None, None),
    };
    if positional.is_none() && named.is_none() {
        return Ok(());
    }

    struct Inliner<'a> {
        positional: Option<&'a [BindEntry]>,
        named: Option<&'a [(String, BindEntry)]>,
        error: Option<EmulatorError>,
    }

    impl VisitorMut for Inliner<'_> {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::Placeholder(placeholder) = &value.value else {
                return ControlFlow::Continue(());
            };
            let Some(rest) = placeholder.strip_prefix('$') else {
                return ControlFlow::Continue(());
            };
            let entry = if let Some(position) = rest
                .strip_prefix(POSITIONAL_PLACEHOLDER_PREFIX)
                .and_then(|position| position.parse::<usize>().ok())
            {
                self.positional
                    .and_then(|entries| entries.get(position.wrapping_sub(1)))
            } else {
                self.named.and_then(|entries| {
                    entries
                        .iter()
                        .find(|(name, _)| name == rest)
                        .map(|(_, entry)| entry)
                })
            };
            let Some(entry) = entry else {
                return ControlFlow::Continue(());
            };
            match timestamp_tz_expression(entry) {
                Ok(Some(replacement)) => *expr = replacement,
                Ok(None) => {}
                Err(error) => {
                    self.error = Some(error);
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut inliner = Inliner {
        positional,
        named,
        error: None,
    };
    let _ = node.visit(&mut inliner);
    match inliner.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn timestamp_tz_expression(entry: &BindEntry) -> Result<Option<Expr>, EmulatorError> {
    if entry.type_name == "TIMESTAMP_LTZ" {
        return timestamp_ltz_expression(entry);
    }
    if entry.type_name != "TIMESTAMP_TZ" {
        return Ok(None);
    }
    let data_type = SqlDataType::Custom(
        ObjectName::from(vec![Ident::new("TIMESTAMP_TZ")]),
        Vec::new(),
    );
    if entry.value.is_null() {
        return Ok(Some(Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(Expr::Value(SqlValue::Null.into())),
            data_type,
            format: None,
            array: false,
        }));
    }
    let text = value_as_string(&entry.value);
    let (nanos, encoded) = text
        .split_once(' ')
        .ok_or_else(|| bind_value_error("TIMESTAMP_TZ", &entry.value))?;
    let nanos = nanos
        .parse::<i64>()
        .map_err(|_| bind_value_error("TIMESTAMP_TZ", &entry.value))?;
    let encoded = encoded
        .parse::<i64>()
        .map_err(|_| bind_value_error("TIMESTAMP_TZ", &entry.value))?;
    let micros = nanos.div_euclid(1_000);
    let offset_minutes = encoded
        .checked_sub(1440)
        .and_then(|offset| i32::try_from(offset).ok())
        .ok_or_else(|| bind_value_error("TIMESTAMP_TZ", &entry.value))?;
    let instant = DateTime::from_timestamp_micros(micros).unwrap_or_default();
    let local = instant + Duration::minutes(i64::from(offset_minutes));
    let sign = if offset_minutes < 0 { '-' } else { '+' };
    let absolute = offset_minutes.unsigned_abs();
    let rendered = format!(
        "{} {}{:02}:{:02}",
        local.format("%Y-%m-%d %H:%M:%S%.6f"),
        sign,
        absolute / 60,
        absolute % 60
    );
    Ok(Some(Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(SqlValue::SingleQuotedString(rendered).into())),
        data_type,
        format: None,
        array: false,
    }))
}

fn timestamp_ltz_expression(entry: &BindEntry) -> Result<Option<Expr>, EmulatorError> {
    let data_type = SqlDataType::Custom(
        ObjectName::from(vec![Ident::new("TIMESTAMP_LTZ")]),
        Vec::new(),
    );
    if entry.value.is_null() {
        return Ok(Some(Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(Expr::Value(SqlValue::Null.into())),
            data_type,
            format: None,
            array: false,
        }));
    }
    let text = value_as_string(&entry.value);
    let nanos = text
        .parse::<i64>()
        .map_err(|_| bind_value_error("TIMESTAMP_LTZ", &entry.value))?;
    let micros = nanos.div_euclid(1_000);
    let instant = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| bind_value_error("TIMESTAMP_LTZ", &entry.value))?;
    let rendered = format!("{} +00:00", instant.format("%Y-%m-%d %H:%M:%S%.6f"));
    Ok(Some(Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(SqlValue::SingleQuotedString(rendered).into())),
        data_type,
        format: None,
        array: false,
    }))
}

use crate::catalog::parse_time_nanos;
use crate::error::EmulatorError;

const SEMI_STRUCTURED: [&str; 3] = ["VARIANT", "OBJECT", "ARRAY"];

#[derive(Debug, Clone)]
pub struct BindEntry {
    pub type_name: String,
    pub value: Value,
}

#[derive(Debug, Clone)]
pub enum DecodedBindings {
    None,
    Positional(Vec<BindEntry>),
    Named(Vec<(String, BindEntry)>),
    Batch(Vec<Vec<BindEntry>>),
}

pub fn decode_bindings(bindings: Option<&Value>) -> Result<DecodedBindings, EmulatorError> {
    let Some(Value::Object(bindings)) = bindings else {
        return Ok(DecodedBindings::None);
    };
    if bindings.is_empty() {
        return Ok(DecodedBindings::None);
    }

    let entries: Vec<(String, BindEntry)> = bindings
        .iter()
        .map(|(key, value)| {
            let entry = parse_entry(value);
            (key.clone(), entry)
        })
        .collect();

    let all_positional = entries.iter().all(|(key, _)| key.parse::<usize>().is_ok());
    if !all_positional {
        return Ok(DecodedBindings::Named(entries));
    }

    let mut ordered = entries;
    ordered.sort_by_key(|(key, _)| key.parse::<usize>().unwrap_or(0));

    let array_columns = ordered
        .iter()
        .map(|(_, entry)| is_array_column(entry))
        .collect::<Vec<_>>();
    if array_columns.iter().any(|value| *value) {
        if !array_columns.iter().all(|value| *value) {
            return Err(EmulatorError::Sql(
                "Array binding must provide a list value for every column".to_string(),
            ));
        }
        let columns: Vec<Vec<BindEntry>> = ordered
            .into_iter()
            .map(|(_, entry)| {
                let Value::Array(values) = entry.value else {
                    return Vec::new();
                };
                values
                    .into_iter()
                    .map(|value| BindEntry {
                        type_name: entry.type_name.clone(),
                        value,
                    })
                    .collect()
            })
            .collect();
        let row_count = columns.first().map(Vec::len).unwrap_or(0);
        if columns.iter().any(|column| column.len() != row_count) {
            return Err(EmulatorError::Sql(
                "Array binding columns have mismatched lengths".to_string(),
            ));
        }
        let mut batch = Vec::with_capacity(row_count);
        for row in 0..row_count {
            batch.push(
                columns
                    .iter()
                    .map(|column| column[row].clone())
                    .collect::<Vec<_>>(),
            );
        }
        return Ok(DecodedBindings::Batch(batch));
    }

    Ok(DecodedBindings::Positional(
        ordered.into_iter().map(|(_, entry)| entry).collect(),
    ))
}

fn parse_entry(value: &Value) -> BindEntry {
    let type_name = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("TEXT")
        .to_uppercase();
    let value = value.get("value").cloned().unwrap_or(Value::Null);
    BindEntry { type_name, value }
}

fn is_array_column(entry: &BindEntry) -> bool {
    matches!(entry.value, Value::Array(_)) && !SEMI_STRUCTURED.contains(&entry.type_name.as_str())
}

pub fn positional_params(entries: &[BindEntry]) -> Result<ParamValues, EmulatorError> {
    let mut values = Vec::with_capacity(entries.len() * 2);
    for (index, entry) in entries.iter().enumerate() {
        let scalar = to_scalar(entry)?;
        let position = index + 1;
        values.push((position.to_string(), scalar.clone()));
        values.push((positional_placeholder_name(position), scalar));
    }
    Ok(ParamValues::from(values))
}

pub fn named_params(entries: &[(String, BindEntry)]) -> Result<ParamValues, EmulatorError> {
    let values = entries
        .iter()
        .map(|(name, entry)| Ok((name.clone(), to_scalar(entry)?)))
        .collect::<Result<Vec<_>, EmulatorError>>()?;
    Ok(ParamValues::from(values))
}

/// Named bind values, plus numeric aliases for the positions
/// [`normalize_placeholders`] assigned to named placeholders in an
/// `INSERT … VALUES` statement.
pub fn named_params_with_positions(
    entries: &[(String, BindEntry)],
    named_positions: &HashMap<String, usize>,
) -> Result<ParamValues, EmulatorError> {
    let mut values = Vec::with_capacity(entries.len() * 2);
    for (name, entry) in entries {
        let scalar = to_scalar(entry)?;
        values.push((name.clone(), scalar.clone()));
        if let Some(position) = named_positions.get(name) {
            values.push((position.to_string(), scalar));
        }
    }
    Ok(ParamValues::from(values))
}

/// Re-encode positional bind entries in the wire shape the request used, so a
/// rewrite that consumed some entries can hand the rest to the next planner.
pub fn encode_positional_bindings(entries: &[BindEntry]) -> Value {
    let mut bindings = serde_json::Map::new();
    for (index, entry) in entries.iter().enumerate() {
        bindings.insert(
            (index + 1).to_string(),
            serde_json::json!({ "type": entry.type_name, "value": entry.value }),
        );
    }
    Value::Object(bindings)
}

pub fn bind_value_error(bind_type: &str, value: &Value) -> EmulatorError {
    EmulatorError::BindValueNotRecognized {
        bind_type: bind_type.to_string(),
        value: value_as_string(value),
    }
}

/// Validate a bind payload in the inline/merge rewrite paths with the same
/// rules the scalar path uses.
pub fn validate_bind_entry(entry: &BindEntry) -> Result<(), EmulatorError> {
    to_scalar(entry).map(|_| ())
}

fn to_scalar(entry: &BindEntry) -> Result<ScalarValue, EmulatorError> {
    if entry.value.is_null() {
        return Ok(ScalarValue::Null);
    }
    let type_name = entry.type_name.as_str();
    match type_name {
        "FIXED" | "NUMBER" | "DECIMAL" => fixed_scalar(type_name, &entry.value),
        "DECFLOAT" => Err(EmulatorError::Unsupported(
            crate::model::types::DECFLOAT_UNSUPPORTED.to_string(),
        )),
        "REAL" | "FLOAT" | "DOUBLE" => real_scalar(type_name, &entry.value),
        "BOOLEAN" => {
            boolean_scalar(type_name, &entry.value).map(|value| ScalarValue::Boolean(Some(value)))
        }
        "DATE" => date_scalar(type_name, &entry.value),
        "TIME" => time_scalar(type_name, &entry.value),
        "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" | "TIMESTAMP_TZ" => {
            timestamp_scalar(type_name, &entry.value)
        }
        "BINARY" => binary_scalar(type_name, &entry.value),
        _ => Ok(ScalarValue::Utf8(Some(value_as_string(&entry.value)))),
    }
}

/// Break a decimal string into its unscaled value, precision and scale.
///
/// Handles the plain and exponent spellings a SQL API FIXED bind can carry. A
/// trailing zero in the fraction is padding, like a numeric literal (`1.0` is
/// `NUMBER(1,0)`). Snowflake's NUMBER precision and scale cap at 38 and 37.
fn decimal_parts(text: &str) -> Option<(i128, u8, i8)> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => (&text[..index], text[index + 1..].parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (integer.is_empty() && fraction.is_empty())
        || !integer.chars().all(|character| character.is_ascii_digit())
        || !fraction.chars().all(|character| character.is_ascii_digit())
    {
        return None;
    }
    let mut digits = format!("{integer}{fraction}");
    let mut scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    if scale < 0 {
        let zeros = usize::try_from(-scale).ok()?;
        let significant = digits.trim_start_matches('0').len();
        if zeros > 38 || significant.saturating_add(zeros) > 38 {
            return None;
        }
        digits.extend(std::iter::repeat_n('0', zeros));
        scale = 0;
    }
    if scale > 37 {
        return None;
    }
    let digits = digits.trim_start_matches('0');
    if digits.len() > 38 {
        return None;
    }
    let scale = u8::try_from(scale).ok()?;
    let unscaled = if digits.is_empty() {
        0
    } else {
        let value = digits.parse::<i128>().ok()?;
        if negative { -value } else { value }
    };
    let precision = u8::try_from(digits.len().max(usize::from(scale)).max(1)).ok()?;
    Some((unscaled, precision, scale as i8))
}

fn fixed_scalar(type_name: &str, value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(number) = text.parse::<i64>() {
        return Ok(ScalarValue::Int64(Some(number)));
    }
    if let Ok(number) = text.parse::<i128>() {
        return Ok(ScalarValue::Decimal128(Some(number), 38, 0));
    }
    if let Some((number, precision, scale)) = decimal_parts(&text) {
        return Ok(ScalarValue::Decimal128(Some(number), precision, scale));
    }
    Err(bind_value_error(type_name, value))
}

fn real_scalar(type_name: &str, value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    match text.parse::<f64>() {
        Ok(number) => Ok(ScalarValue::Float64(Some(number))),
        Err(_) => Err(bind_value_error(type_name, value)),
    }
}

fn boolean_scalar(type_name: &str, value: &Value) -> Result<bool, EmulatorError> {
    let parsed = match value {
        Value::Bool(value) => Some(*value),
        Value::String(text) => match text.to_ascii_lowercase().as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        },
        Value::Number(number) => number.as_i64().and_then(|number| match number {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }),
        _ => None,
    };
    parsed.ok_or_else(|| bind_value_error(type_name, value))
}

fn date_scalar(type_name: &str, value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    let milliseconds = text
        .parse::<i64>()
        .map_err(|_| bind_value_error(type_name, value))?;
    let days = i32::try_from(milliseconds.div_euclid(86_400_000))
        .map_err(|_| bind_value_error(type_name, value))?;
    Ok(ScalarValue::Date32(Some(days)))
}

/// A typed time bind value: an integer of nanoseconds, or `HH:MM:SS[.fff]` text.
/// The text half is [`parse_time_nanos`], which is also what a statement literal
/// and a stored text value go through - one parser, so a fix lands once.
fn time_scalar(type_name: &str, value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(nanoseconds) = text.parse::<i64>() {
        const NANOSECONDS_PER_DAY: i64 = 86_400_000_000_000;
        if !(0..NANOSECONDS_PER_DAY).contains(&nanoseconds) {
            return Err(bind_value_error(type_name, value));
        }
        return Ok(ScalarValue::Time64Nanosecond(Some(nanoseconds)));
    }
    if let Some(nanoseconds) = parse_time_nanos(&text) {
        return Ok(ScalarValue::Time64Nanosecond(Some(nanoseconds)));
    }
    Err(bind_value_error(type_name, value))
}

fn timestamp_scalar(type_name: &str, value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    let with_timezone = matches!(type_name, "TIMESTAMP_LTZ" | "TIMESTAMP_TZ");
    let timezone = if with_timezone {
        Some("UTC".into())
    } else {
        None
    };
    let nanos = if type_name == "TIMESTAMP_TZ" {
        let (nanos, encoded) = text
            .split_once(' ')
            .ok_or_else(|| bind_value_error(type_name, value))?;
        let nanos = nanos
            .parse::<i64>()
            .map_err(|_| bind_value_error(type_name, value))?;
        let encoded = encoded
            .parse::<i64>()
            .map_err(|_| bind_value_error(type_name, value))?;
        if i32::try_from(encoded.checked_sub(1440).unwrap_or(i64::MAX)).is_err() {
            return Err(bind_value_error(type_name, value));
        }
        nanos
    } else {
        text.parse::<i64>()
            .map_err(|_| bind_value_error(type_name, value))?
    };
    Ok(ScalarValue::TimestampMicrosecond(
        Some(nanos.div_euclid(1_000)),
        timezone,
    ))
}

fn binary_scalar(type_name: &str, value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    match hex::decode(&text) {
        Ok(bytes) => Ok(ScalarValue::Binary(Some(bytes))),
        Err(_) => Err(bind_value_error(type_name, value)),
    }
}
fn value_as_string(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

pub fn rewrite_parameters(sql: &str) -> (String, usize) {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len() + 16);
    let mut index = 0;
    let mut position = 0;
    let mut count = 0;
    let mut single_quote = false;
    let mut double_quote = false;
    let mut line_comment = false;
    let mut block_comment = false;

    while index < characters.len() {
        let character = characters[index];
        let next = characters.get(index + 1).copied();

        if line_comment {
            output.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            output.push(character);
            if character == '*' && next == Some('/') {
                output.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if single_quote {
            output.push(character);
            if character == '\'' {
                if next == Some('\'') {
                    output.push('\'');
                    index += 2;
                    continue;
                }
                single_quote = false;
            }
            index += 1;
            continue;
        }
        if double_quote {
            output.push(character);
            if character == '"' {
                if next == Some('"') {
                    output.push('"');
                    index += 2;
                    continue;
                }
                double_quote = false;
            }
            index += 1;
            continue;
        }
        if character == '$'
            && let Some((content_start, delimiter)) = dollar_quote_start(&characters, index)
        {
            output.extend(&characters[index..content_start]);
            let mut cursor = content_start;
            while cursor < characters.len() {
                if cursor + delimiter.len() <= characters.len()
                    && characters[cursor..cursor + delimiter.len()] == delimiter[..]
                {
                    output.extend(&characters[cursor..cursor + delimiter.len()]);
                    cursor += delimiter.len();
                    break;
                }
                output.push(characters[cursor]);
                cursor += 1;
            }
            index = cursor;
            continue;
        }

        match character {
            '\'' => {
                single_quote = true;
                output.push(character);
                index += 1;
            }
            '"' => {
                double_quote = true;
                output.push(character);
                index += 1;
            }
            '-' if next == Some('-') => {
                line_comment = true;
                output.push(character);
                output.push('-');
                index += 2;
            }
            '/' if next == Some('*') => {
                block_comment = true;
                output.push(character);
                output.push('*');
                index += 2;
            }
            '?' => {
                count += 1;
                position += 1;
                output.push('$');
                output.push_str(&position.to_string());
                index += 1;
            }
            ':' if next == Some(':') => {
                output.push(':');
                output.push(':');
                index += 2;
            }
            ':' if next.map(is_identifier_start).unwrap_or(false)
                && !is_variant_path(&characters, index) =>
            {
                count += 1;
                let mut end = index + 1;
                while end < characters.len() && is_identifier_part(characters[end]) {
                    end += 1;
                }
                let name: String = characters[index + 1..end].iter().collect();
                output.push('$');
                output.push_str(&name);
                index = end;
            }
            '$' if next.map(is_identifier_start).unwrap_or(false) => {
                count += 1;
                let mut end = index + 1;
                while end < characters.len() && is_identifier_part(characters[end]) {
                    end += 1;
                }
                output.push('$');
                output.push_str(&characters[index + 1..end].iter().collect::<String>());
                index = end;
            }
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }

    (output, count)
}

/// The delimiter and content start of a dollar-quoted literal at `index`
/// (`$$…$$` or `$tag$…$tag$`), if the characters there start one.
///
/// The bind rewriter must copy the whole literal untouched: a `?` or `:name`
/// inside string data is data, not a placeholder. The tag grammar matches
/// `sqlparser`/Snowflake: an empty tag (`$$`) or `[A-Za-z0-9_]+`.
fn dollar_quote_start(characters: &[char], index: usize) -> Option<(usize, Vec<char>)> {
    if characters.get(index) != Some(&'$') {
        return None;
    }
    let mut end = index + 1;
    if characters.get(end) == Some(&'$') {
        return Some((end + 1, characters[index..=end].to_vec()));
    }
    while end < characters.len() && (characters[end].is_alphanumeric() || characters[end] == '_') {
        end += 1;
    }
    if end == index + 1 || characters.get(end) != Some(&'$') {
        return None;
    }
    Some((end + 1, characters[index..=end].to_vec()))
}

/// `v:a` is semi-structured traversal, not a named bind: the colon directly
/// follows a value expression (an identifier, a closing bracket/paren, or a
/// quoted identifier).
fn is_variant_path(characters: &[char], index: usize) -> bool {
    index > 0 && {
        let previous = characters[index - 1];
        is_identifier_part(previous) || matches!(previous, ')' | ']' | '"' | '\'')
    }
}

fn is_identifier_start(character: char) -> bool {
    character.is_ascii_alphabetic() || character == '_'
}

fn is_identifier_part(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

#[cfg(test)]
mod tests {
    use super::{ScalarValue, Value, time_scalar};

    fn time_of(value: Value) -> ScalarValue {
        time_scalar("TIME", &value).expect("a valid TIME bind converts")
    }

    #[test]
    fn a_time_bind_value_takes_nine_fraction_characters() {
        assert_eq!(
            time_of("12:00:00.5".into()),
            ScalarValue::Time64Nanosecond(Some(12 * 3600 * 1_000_000_000 + 500_000_000))
        );
        assert_eq!(
            time_of("00:00:01.123456789123".into()),
            ScalarValue::Time64Nanosecond(Some(1_000_000_000 + 123_456_789)),
            "only the first nine digits are nanoseconds"
        );
        // A bind value is arbitrary text: a multibyte fraction is not a time, and
        // must not panic the request on a byte slice at index 9.
        for not_a_time in ["12:00:00.ééééé", "12:00:00.é", "é:00:00"] {
            let error = time_scalar("TIME", &Value::String(not_a_time.to_string()))
                .err()
                .expect("an invalid TIME bind is an error");
            assert!(
                error.to_string().contains(not_a_time),
                "{not_a_time}: {error}"
            );
        }
    }
}
