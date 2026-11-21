//! `MATCH_RECOGNIZE` — row pattern recognition.
//!
//! Snowflake documents the operator as a backtracking regular-expression match
//! over an ordered, partitioned row set
//! (<https://docs.snowflake.com/en/sql-reference/constructs/match_recognize>).
//! That cannot be expressed in SQL, so the emulator materialises the operator
//! itself: the input rows are read, sorted per partition, matched with a
//! backtracking matcher, and the result is registered as a temporary table.
//!
//! Supported: `PARTITION BY`, `ORDER BY`, `MEASURES` (navigation `FIRST`/`LAST`,
//! aggregates, `MATCH_NUMBER()`, `CLASSIFIER()`), `ONE ROW PER MATCH`,
//! `ALL ROWS PER MATCH`, `AFTER MATCH SKIP { PAST LAST ROW | TO NEXT ROW | TO
//! [FIRST|LAST] <symbol> }`, and a `PATTERN` built from symbols, concatenation,
//! alternation, grouping and greedy quantifiers.
//!
//! Rejected with an error rather than guessed: `PERMUTE`, exclusion
//! `{- ... -}`, the `^`/`$` boundary symbols, reluctant quantifiers,
//! `PREV`/`NEXT` navigation inside `DEFINE`/`MEASURES`, `OMIT EMPTY MATCHES` and
//! `WITH UNMATCHED ROWS`.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, new_empty_array};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    AfterMatchSkip, EmptyMatchesMode, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    MatchRecognizePattern, MatchRecognizeSymbol, Measure, OrderByExpr, RowsPerMatch,
    SymbolDefinition, TableFactor,
};

use crate::engine::session::Session;
use crate::error::EmulatorError;

/// How many rows a match produces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsMode {
    /// One summary row per match (Snowflake's default).
    OneRow,
    /// Every row of the match.
    AllRows,
}

/// Where matching resumes after a match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Skip {
    PastLastRow,
    ToNextRow,
    ToFirstRowOf(String),
    ToLastRowOf(String),
}

/// The compiled operator.
#[derive(Debug, Clone)]
pub struct Spec {
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
    pub measures: Vec<(Expr, Ident)>,
    pub mode: RowsMode,
    pub skip: Skip,
    pub pattern: Pattern,
    pub symbols: Vec<Ident>,
    /// Predicate per symbol, parallel to `symbols` (`None` = always true).
    pub defines: Vec<Option<Expr>>,
}

/// A compiled pattern.
#[derive(Debug, Clone)]
pub enum Pattern {
    Symbol(usize),
    Concat(Vec<Pattern>),
    Alternation(Vec<Pattern>),
    Group(Box<Pattern>),
    Repeat {
        inner: Box<Pattern>,
        min: usize,
        max: Option<usize>,
    },
}

/// Build the [`Spec`] from the parsed clause.
pub fn compile(
    partition_by: &[Expr],
    order_by: &[OrderByExpr],
    measures: &[Measure],
    rows_per_match: Option<&RowsPerMatch>,
    after_match_skip: Option<&AfterMatchSkip>,
    pattern: &MatchRecognizePattern,
    definitions: &[SymbolDefinition],
) -> Result<Spec, EmulatorError> {
    let mode = match rows_per_match {
        None | Some(RowsPerMatch::OneRow) => RowsMode::OneRow,
        Some(RowsPerMatch::AllRows(None))
        | Some(RowsPerMatch::AllRows(Some(EmptyMatchesMode::Show))) => RowsMode::AllRows,
        Some(RowsPerMatch::AllRows(Some(EmptyMatchesMode::Omit))) => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: OMIT EMPTY MATCHES is not supported".to_string(),
            ));
        }
        Some(RowsPerMatch::AllRows(Some(EmptyMatchesMode::WithUnmatched))) => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: WITH UNMATCHED ROWS is not supported".to_string(),
            ));
        }
    };
    let skip = match after_match_skip {
        None | Some(AfterMatchSkip::PastLastRow) => Skip::PastLastRow,
        Some(AfterMatchSkip::ToNextRow) => Skip::ToNextRow,
        Some(AfterMatchSkip::ToFirst(symbol)) => Skip::ToFirstRowOf(symbol.value.clone()),
        Some(AfterMatchSkip::ToLast(symbol)) => Skip::ToLastRowOf(symbol.value.clone()),
    };

    // Symbols in declaration order; a symbol used only in the pattern matches
    // every row, as the documentation states.
    let mut symbols: Vec<Ident> = definitions
        .iter()
        .map(|define| define.symbol.clone())
        .collect();
    let mut defines: Vec<Option<Expr>> = definitions
        .iter()
        .map(|define| Some(define.definition.clone()))
        .collect();
    collect_symbols(pattern, &mut symbols);
    defines.resize(symbols.len(), None);

    Ok(Spec {
        partition_by: partition_by.to_vec(),
        order_by: order_by.to_vec(),
        measures: measures
            .iter()
            .map(|measure| (measure.expr.clone(), measure.alias.clone()))
            .collect(),
        mode,
        skip,
        pattern: compile_pattern(pattern, &symbols)?,
        symbols,
        defines,
    })
}

fn collect_symbols(pattern: &MatchRecognizePattern, symbols: &mut Vec<Ident>) {
    fn add(symbols: &mut Vec<Ident>, name: &Ident) {
        if !symbols
            .iter()
            .any(|symbol| symbol.value.eq_ignore_ascii_case(&name.value))
        {
            symbols.push(name.clone());
        }
    }
    match pattern {
        MatchRecognizePattern::Symbol(MatchRecognizeSymbol::Named(name)) => add(symbols, name),
        MatchRecognizePattern::Symbol(_) => {}
        MatchRecognizePattern::Exclude(_) | MatchRecognizePattern::Permute(_) => {}
        MatchRecognizePattern::Concat(patterns) | MatchRecognizePattern::Alternation(patterns) => {
            for pattern in patterns {
                collect_symbols(pattern, symbols);
            }
        }
        MatchRecognizePattern::Group(pattern) => collect_symbols(pattern, symbols),
        MatchRecognizePattern::Repetition(pattern, _) => collect_symbols(pattern, symbols),
    }
}

fn symbol_index(symbols: &[Ident], name: &Ident) -> usize {
    symbols
        .iter()
        .position(|symbol| symbol.value.eq_ignore_ascii_case(&name.value))
        .expect("symbol was collected from the pattern")
}

fn compile_pattern(
    pattern: &MatchRecognizePattern,
    symbols: &[Ident],
) -> Result<Pattern, EmulatorError> {
    use datafusion::sql::sqlparser::ast::RepetitionQuantifier as Quantifier;
    Ok(match pattern {
        MatchRecognizePattern::Symbol(MatchRecognizeSymbol::Named(name)) => {
            Pattern::Symbol(symbol_index(symbols, name))
        }
        MatchRecognizePattern::Symbol(MatchRecognizeSymbol::Start) => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: the ^ boundary symbol is not supported".to_string(),
            ));
        }
        MatchRecognizePattern::Symbol(MatchRecognizeSymbol::End) => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: the $ boundary symbol is not supported".to_string(),
            ));
        }
        MatchRecognizePattern::Exclude(_) => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: exclusion {- ... -} is not supported".to_string(),
            ));
        }
        MatchRecognizePattern::Permute(_) => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: PERMUTE is not supported".to_string(),
            ));
        }
        MatchRecognizePattern::Concat(patterns) => Pattern::Concat(
            patterns
                .iter()
                .map(|pattern| compile_pattern(pattern, symbols))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        MatchRecognizePattern::Alternation(patterns) => Pattern::Alternation(
            patterns
                .iter()
                .map(|pattern| compile_pattern(pattern, symbols))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        MatchRecognizePattern::Group(pattern) => {
            Pattern::Group(Box::new(compile_pattern(pattern, symbols)?))
        }
        MatchRecognizePattern::Repetition(inner, quantifier) => {
            let inner = Box::new(compile_pattern(inner, symbols)?);
            let (min, max) = match quantifier {
                Quantifier::ZeroOrMore => (0, None),
                Quantifier::OneOrMore => (1, None),
                Quantifier::AtMostOne => (0, Some(1)),
                Quantifier::Exactly(count) => (*count as usize, Some(*count as usize)),
                Quantifier::AtLeast(count) => (*count as usize, None),
                Quantifier::AtMost(count) => (0, Some(*count as usize)),
                Quantifier::Range(low, high) => (*low as usize, Some(*high as usize)),
            };
            Pattern::Repeat { inner, min, max }
        }
    })
}

// ---------------------------------------------------------------------------
// Matching
// ---------------------------------------------------------------------------

/// One match: the partition rows it covers and each row's symbol.
#[derive(Debug, Clone, Default)]
pub struct Span {
    pub rows: Vec<usize>,
    pub symbols: Vec<usize>,
}

/// Symbol membership of one partition, `[row][symbol]`.
struct Members<'a> {
    flags: &'a [Vec<bool>],
    rows: usize,
    budget: &'a mut usize,
}

impl Members<'_> {
    fn get(&self, row: usize, symbol: usize) -> bool {
        self.flags
            .get(row)
            .and_then(|row| row.get(symbol))
            .copied()
            .unwrap_or(false)
    }

    fn charge(&mut self) -> Result<(), EmulatorError> {
        *self.budget += 1;
        if *self.budget > 5_000_000 {
            return Err(EmulatorError::Sql(
                "MATCH_RECOGNIZE exceeded its backtracking budget".to_string(),
            ));
        }
        Ok(())
    }
}

fn match_pattern(
    members: &mut Members<'_>,
    pattern: &Pattern,
    position: usize,
    acc: &mut Vec<(usize, usize)>,
) -> Result<Option<usize>, EmulatorError> {
    members.charge()?;
    Ok(match pattern {
        Pattern::Symbol(symbol) => {
            if position < members.rows && members.get(position, *symbol) {
                acc.push((position, *symbol));
                Some(position + 1)
            } else {
                None
            }
        }
        Pattern::Group(inner) => match_pattern(members, inner, position, acc)?,
        Pattern::Concat(patterns) => {
            let mut cursor = position;
            for pattern in patterns {
                match match_pattern(members, pattern, cursor, acc)? {
                    Some(next) => cursor = next,
                    None => return Ok(None),
                }
            }
            Some(cursor)
        }
        Pattern::Alternation(patterns) => {
            for pattern in patterns {
                let saved = acc.len();
                if let Some(next) = match_pattern(members, pattern, position, acc)? {
                    return Ok(Some(next));
                }
                acc.truncate(saved);
            }
            None
        }
        Pattern::Repeat { inner, min, max } => repeat(members, inner, *min, *max, position, acc)?,
    })
}

/// Greedy repetition: take as many repetitions as possible and backtrack only when
/// the rest of the pattern needs it.
fn repeat(
    members: &mut Members<'_>,
    inner: &Pattern,
    min: usize,
    max: Option<usize>,
    position: usize,
    acc: &mut Vec<(usize, usize)>,
) -> Result<Option<usize>, EmulatorError> {
    #[allow(clippy::too_many_arguments)]
    fn go(
        members: &mut Members<'_>,
        inner: &Pattern,
        min: usize,
        max: Option<usize>,
        count: usize,
        position: usize,
        acc: &mut Vec<(usize, usize)>,
    ) -> Result<Option<usize>, EmulatorError> {
        let saved = acc.len();
        if max.is_none_or(|max| count < max)
            && let Some(next) = match_pattern(members, inner, position, acc)?
            && (next > position || count < min)
            && let Some(end) = go(members, inner, min, max, count + 1, next, acc)?
        {
            return Ok(Some(end));
        }
        acc.truncate(saved);
        if count >= min {
            Ok(Some(position))
        } else {
            Ok(None)
        }
    }
    go(members, inner, min, max, 0, position, acc)
}

/// Every match of one partition, in order.
fn match_partition(
    spec: &Spec,
    flags: &[Vec<bool>],
    rows: usize,
) -> Result<Vec<Span>, EmulatorError> {
    let mut budget = 0;
    let mut members = Members {
        flags,
        rows,
        budget: &mut budget,
    };
    let mut spans = Vec::new();
    let mut position = 0;
    while position <= rows {
        let mut acc = Vec::new();
        match match_pattern(&mut members, &spec.pattern, position, &mut acc)? {
            Some(end) => {
                let span = Span {
                    rows: acc.iter().map(|(row, _)| *row).collect(),
                    symbols: acc.iter().map(|(_, symbol)| *symbol).collect(),
                };
                let next = next_position(spec, &span, position, end, rows)?;
                if !span.rows.is_empty() || spec.mode == RowsMode::OneRow {
                    spans.push(span);
                }
                position = next;
            }
            None => position += 1,
        }
    }
    Ok(spans)
}

fn next_position(
    spec: &Spec,
    span: &Span,
    start: usize,
    end: usize,
    rows: usize,
) -> Result<usize, EmulatorError> {
    Ok(match &spec.skip {
        Skip::PastLastRow => {
            if end > start {
                end
            } else {
                start + 1
            }
        }
        Skip::ToNextRow => start + 1,
        Skip::ToFirstRowOf(name) | Skip::ToLastRowOf(name) => {
            let symbol = spec
                .symbols
                .iter()
                .position(|symbol| symbol.value.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "MATCH_RECOGNIZE: AFTER MATCH SKIP refers to the unknown symbol {name}"
                    ))
                })?;
            let found = if matches!(spec.skip, Skip::ToFirstRowOf(_)) {
                span.symbols
                    .iter()
                    .position(|candidate| *candidate == symbol)
            } else {
                span.symbols
                    .iter()
                    .rposition(|candidate| *candidate == symbol)
            };
            let Some(index) = found else {
                return Err(EmulatorError::Sql(format!(
                    "MATCH_RECOGNIZE: no row was matched to the symbol {name}"
                )));
            };
            let row = span.rows[index];
            if row <= start {
                return Err(EmulatorError::Sql(
                    "MATCH_RECOGNIZE: AFTER MATCH SKIP does not advance past the first row of \
                     the match"
                        .to_string(),
                ));
            }
            row.min(rows)
        }
    })
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

/// Read the input rows, run the operator, and return the result as a table.
///
/// All expressions (`PARTITION BY`, `ORDER BY`, `DEFINE`, and the value part of
/// each measure) are evaluated by planning one query over the input source, so
/// DataFusion does the arithmetic and type handling:
///
/// ```sql
/// SELECT <partition>, <order>, <define>, <measure values>, * FROM <source>
/// ```
pub async fn materialize(
    session: &Session,
    factor: &TableFactor,
    spec: &Spec,
) -> Result<Arc<datafusion::datasource::MemTable>, EmulatorError> {
    let projections = plan_columns(spec);
    let sql = projection_query(factor, &projections)?;
    let frame = session.context.sql(&sql).await?;
    // The plan's schema survives an empty input, unlike the collected batches.
    let input_schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await?;
    let batch = if batches.is_empty() {
        RecordBatch::new_empty(input_schema)
    } else {
        concat_batches(&input_schema, &batches)?
    };
    let evaluated = Evaluated::new(spec, &projections, &batch)?;
    let rows = batch.num_rows();

    let (groups, ()) = ordered_rows(&evaluated, spec, rows)?;
    let mut spans: Vec<(Span, usize)> = Vec::new();
    let mut number = 0usize;
    for group in groups {
        let flags = group
            .iter()
            .map(|row| {
                evaluated
                    .members
                    .iter()
                    .map(|column| column.get(*row).copied().unwrap_or(false))
                    .collect::<Vec<bool>>()
            })
            .collect::<Vec<_>>();
        for span in match_partition(spec, &flags, group.len())? {
            number += 1;
            spans.push((
                Span {
                    rows: span.rows.iter().map(|row| group[*row]).collect(),
                    symbols: span.symbols,
                },
                number,
            ));
        }
    }

    let schema = output_schema(&batch, &evaluated, spec)?;
    let mut columns: Vec<ArrayRef> = Vec::new();
    match spec.mode {
        RowsMode::OneRow => {
            for array in &evaluated.partition {
                let values = spans
                    .iter()
                    .map(|(span, _)| match span.rows.first() {
                        Some(row) => value_at(array, *row).unwrap_or(ScalarValue::Null),
                        None => {
                            ScalarValue::try_from(array.data_type()).unwrap_or(ScalarValue::Null)
                        }
                    })
                    .collect::<Vec<_>>();
                columns.push(column_from_scalars(&values, array.data_type())?);
            }
        }
        RowsMode::AllRows => {
            let indices: Vec<u32> = spans
                .iter()
                .flat_map(|(span, _)| span.rows.iter().map(|row| *row as u32))
                .collect();
            let take = datafusion::arrow::array::UInt32Array::from(indices);
            for column in evaluated.input_columns() {
                columns.push(datafusion::arrow::compute::take(
                    column.as_ref(),
                    &take,
                    None,
                )?);
            }
        }
    }
    for measure in &evaluated.measures {
        columns.push(measure_column(measure, &spans, spec)?);
    }
    if columns.len() != schema.fields().len() {
        return Err(EmulatorError::Sql(format!(
            "MATCH_RECOGNIZE: produced {} columns, the schema declares {}",
            columns.len(),
            schema.fields().len()
        )));
    }
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]])
        .map(Arc::new)
        .map_err(EmulatorError::from)
}

/// The expressions the input query must evaluate, in column order.
struct Projection {
    /// Synthetic column name in the input query.
    name: String,
    expr: Expr,
}

fn plan_columns(spec: &Spec) -> Vec<Projection> {
    let mut projections = Vec::new();
    let mut push = |prefix: &str, index: usize, expr: &Expr| {
        projections.push(Projection {
            name: format!("__sf_{prefix}_{index}"),
            expr: expr.clone(),
        });
    };
    for (index, expr) in spec.partition_by.iter().enumerate() {
        push("partition", index, expr);
    }
    for (index, key) in spec.order_by.iter().enumerate() {
        push("order", index, &key.expr);
    }
    for (index, define) in spec.defines.iter().enumerate() {
        if let Some(expr) = define {
            push("define", index, expr);
        }
    }
    for (index, (expr, _)) in spec.measures.iter().enumerate() {
        if let Some(inner) = measure_inner(expr) {
            push("measure", index, inner);
        }
    }
    projections
}

/// The expression a measure reduces over the rows of a match, if it has one.
fn measure_inner(expr: &Expr) -> Option<&Expr> {
    let Expr::Function(function) = expr else {
        return Some(expr);
    };
    let name = function
        .name
        .0
        .iter()
        .filter_map(|part| part.as_ident())
        .next_back()
        .map(|ident| ident.value.to_uppercase())
        .unwrap_or_default();
    match name.as_str() {
        "MATCH_NUMBER" | "CLASSIFIER" => None,
        "COUNT" if is_count_star(function) => None,
        "FIRST" | "LAST" | "SUM" | "AVG" | "MIN" | "MAX" | "COUNT" => first_argument(function),
        _ => Some(expr),
    }
}

fn projection_query(
    factor: &TableFactor,
    projections: &[Projection],
) -> Result<String, EmulatorError> {
    let relation = match factor {
        TableFactor::Derived { alias: None, .. } => {
            return Err(EmulatorError::Unsupported(
                "MATCH_RECOGNIZE: a derived table needs an alias".to_string(),
            ));
        }
        _ => factor.to_string(),
    };
    if projections.is_empty() {
        return Ok(format!("SELECT * FROM {relation}"));
    }
    let selected = projections
        .iter()
        .map(|projection| format!("{} AS \"{}\"", projection.expr, projection.name))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!("SELECT {selected}, * FROM {relation}"))
}

/// The evaluated input: the synthetic columns plus the source's own columns.
struct Evaluated {
    partition: Vec<ArrayRef>,
    order: Vec<ArrayRef>,
    /// `[row][symbol]`.
    members: Vec<Vec<bool>>,
    measures: Vec<MeasureValue>,
    input_start: usize,
    batch: RecordBatch,
}

struct MeasureValue {
    reduction: Reduction,
    /// That column's values.
    array: Option<ArrayRef>,
    /// The measure's output type.
    data_type: DataType,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reduction {
    First,
    Last,
    Sum,
    Average,
    Minimum,
    Maximum,
    Count,
    /// No wrapper: the value comes from the match's last row.
    Final,
    MatchNumber,
    Classifier,
}

impl Evaluated {
    fn new(
        spec: &Spec,
        projections: &[Projection],
        batch: &RecordBatch,
    ) -> Result<Self, EmulatorError> {
        let mut cursor = 0;
        let mut next = || {
            let index = cursor;
            cursor += 1;
            index
        };
        let mut partition = Vec::new();
        for _ in &spec.partition_by {
            partition.push(batch.column(next()).clone());
        }
        let mut order = Vec::new();
        for _ in &spec.order_by {
            order.push(batch.column(next()).clone());
        }
        let mut members = Vec::new();
        for define in &spec.defines {
            match define {
                Some(_) => {
                    let column = batch.column(next()).clone();
                    members.push(boolean_values(&column)?);
                }
                None => members.push(vec![true; batch.num_rows()]),
            }
        }
        let mut measures = Vec::new();
        for (expr, _) in &spec.measures {
            let reduction = measure_reduction(expr);
            let column = measure_inner(expr).map(|_| next());
            let array = column.map(|index| batch.column(index).clone());
            let data_type = measure_type(reduction, array.as_ref());
            measures.push(MeasureValue {
                reduction,
                array,
                data_type,
            });
        }
        let input_start = cursor;
        let _ = projections;
        Ok(Self {
            partition,
            order,
            members,
            measures,
            input_start,
            batch: batch.clone(),
        })
    }

    fn input_columns(&self) -> impl Iterator<Item = &ArrayRef> {
        self.batch.columns()[self.input_start..].iter()
    }
}

fn measure_reduction(expr: &Expr) -> Reduction {
    let Expr::Function(function) = expr else {
        return Reduction::Final;
    };
    let name = function
        .name
        .0
        .iter()
        .filter_map(|part| part.as_ident())
        .next_back()
        .map(|ident| ident.value.to_uppercase())
        .unwrap_or_default();
    match name.as_str() {
        "MATCH_NUMBER" => Reduction::MatchNumber,
        "CLASSIFIER" => Reduction::Classifier,
        "FIRST" => Reduction::First,
        "LAST" => Reduction::Last,
        "SUM" => Reduction::Sum,
        "AVG" => Reduction::Average,
        "MIN" => Reduction::Minimum,
        "MAX" => Reduction::Maximum,
        "COUNT" => Reduction::Count,
        _ => Reduction::Final,
    }
}

fn is_count_star(function: &datafusion::sql::sqlparser::ast::Function) -> bool {
    match &function.args {
        FunctionArguments::List(list) => list
            .args
            .iter()
            .any(|arg| matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Wildcard))),
        _ => false,
    }
}

fn first_argument(function: &datafusion::sql::sqlparser::ast::Function) -> Option<&Expr> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    match list.args.first()? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
        _ => None,
    }
}

fn boolean_values(array: &ArrayRef) -> Result<Vec<bool>, EmulatorError> {
    use datafusion::arrow::array::BooleanArray;
    match array.data_type() {
        DataType::Boolean => {
            let values = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("boolean array");
            Ok((0..values.len()).map(|index| values.value(index)).collect())
        }
        other => Err(EmulatorError::Sql(format!(
            "MATCH_RECOGNIZE: DEFINE must evaluate to BOOLEAN, got {other}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Ordering and output
// ---------------------------------------------------------------------------

/// Row indices grouped by partition, each sorted by `ORDER BY`.
fn ordered_rows(
    evaluated: &Evaluated,
    spec: &Spec,
    rows: usize,
) -> Result<(Vec<Vec<usize>>, ()), EmulatorError> {
    let directions = spec
        .order_by
        .iter()
        .map(|key| (key.options.asc.unwrap_or(true), key.options.nulls_first))
        .collect::<Vec<_>>();
    let mut groups: Vec<(String, Vec<usize>)> = Vec::new();
    for row in 0..rows {
        let mut key = String::new();
        for array in &evaluated.partition {
            key.push_str(
                &value_at(array, row)
                    .map(|value| value.to_string())
                    .unwrap_or_default(),
            );
            key.push('\u{1f}');
        }
        match groups.iter_mut().find(|(existing, _)| *existing == key) {
            Some((_, group)) => group.push(row),
            None => groups.push((key, vec![row])),
        }
    }
    for (_, group) in groups.iter_mut() {
        let mut keys: Vec<Vec<ScalarValue>> = Vec::with_capacity(group.len());
        for row in group.iter() {
            let mut values = Vec::with_capacity(evaluated.order.len());
            for array in &evaluated.order {
                values.push(value_at(array, *row).unwrap_or(ScalarValue::Null));
            }
            keys.push(values);
        }
        let mut indices: Vec<usize> = (0..group.len()).collect();
        indices.sort_by(|left, right| {
            for (index, (ascending, nulls_first)) in directions.iter().enumerate() {
                let left_value = &keys[*left][index];
                let right_value = &keys[*right][index];
                let ordering = match (left_value.is_null(), right_value.is_null()) {
                    (true, true) => std::cmp::Ordering::Equal,
                    (true, false) => {
                        if nulls_first.unwrap_or(!*ascending) {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if nulls_first.unwrap_or(!*ascending) {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        }
                    }
                    (false, false) => left_value
                        .partial_cmp(right_value)
                        .unwrap_or(std::cmp::Ordering::Equal),
                };
                let ordering = if *ascending {
                    ordering
                } else {
                    ordering.reverse()
                };
                if ordering != std::cmp::Ordering::Equal {
                    return ordering;
                }
            }
            std::cmp::Ordering::Equal
        });
        *group = indices.iter().map(|index| group[*index]).collect();
    }
    Ok((groups.into_iter().map(|(_, group)| group).collect(), ()))
}

fn output_schema(
    batch: &RecordBatch,
    evaluated: &Evaluated,
    spec: &Spec,
) -> Result<SchemaRef, EmulatorError> {
    let _ = batch;
    let mut fields = Vec::new();
    match spec.mode {
        RowsMode::OneRow => {
            for (index, expr) in spec.partition_by.iter().enumerate() {
                fields.push(Field::new(
                    expression_name(expr, index),
                    evaluated.partition[index].data_type().clone(),
                    true,
                ));
            }
        }
        RowsMode::AllRows => {
            for column in evaluated.input_columns() {
                let index = fields.len() + evaluated.input_start;
                fields.push(Field::new(
                    batch.schema().field(index).name().clone(),
                    column.data_type().clone(),
                    true,
                ));
            }
        }
    }
    for (index, (_, alias)) in spec.measures.iter().enumerate() {
        let value = &evaluated.measures[index];
        fields.push(Field::new(
            alias.value.clone(),
            value.data_type.clone(),
            true,
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn measure_type(reduction: Reduction, array: Option<&ArrayRef>) -> DataType {
    let inner = array.map(|values| values.data_type().clone());
    match reduction {
        Reduction::MatchNumber | Reduction::Count => DataType::Int64,
        Reduction::Classifier => DataType::Utf8,
        Reduction::Average => DataType::Float64,
        Reduction::Sum => match inner {
            Some(DataType::Decimal128(precision, scale)) => DataType::Decimal128(precision, scale),
            Some(DataType::Int8)
            | Some(DataType::Int16)
            | Some(DataType::Int32)
            | Some(DataType::Int64)
            | Some(DataType::UInt8)
            | Some(DataType::UInt16)
            | Some(DataType::UInt32)
            | Some(DataType::UInt64) => inner.unwrap_or(DataType::Int64),
            Some(data_type) => data_type,
            None => DataType::Float64,
        },
        _ => inner.unwrap_or(DataType::Utf8),
    }
}

fn expression_name(expr: &Expr, index: usize) -> String {
    match expr {
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundIdentifier(idents) => idents
            .last()
            .map(|ident| ident.value.clone())
            .unwrap_or_else(|| format!("column_{index}")),
        _ => format!("column_{index}"),
    }
}

/// One measure column: a value per output row, repeated across the rows of a
/// match in `ALL ROWS PER MATCH`.
fn measure_column(
    measure: &MeasureValue,
    spans: &[(Span, usize)],
    spec: &Spec,
) -> Result<ArrayRef, EmulatorError> {
    let data_type = measure.data_type.clone();
    let mut values = Vec::new();
    for (span, number) in spans {
        match spec.mode {
            RowsMode::OneRow => values.push(measure_value(measure, span, None, *number, spec)?),
            RowsMode::AllRows => {
                for index in 0..span.rows.len() {
                    values.push(measure_value(measure, span, Some(index), *number, spec)?);
                }
            }
        }
    }
    column_from_scalars(&values, &data_type)
}

/// `row` is the position within the match for `ALL ROWS PER MATCH`; measures that
/// are inherently per row (`CLASSIFIER`, a plain value) use it.
fn measure_value(
    measure: &MeasureValue,
    span: &Span,
    row: Option<usize>,
    number: usize,
    spec: &Spec,
) -> Result<ScalarValue, EmulatorError> {
    let value = match measure.reduction {
        Reduction::MatchNumber => ScalarValue::Int64(Some(number as i64)),
        Reduction::Classifier => ScalarValue::Utf8(
            span.symbols
                .get(row.unwrap_or(0))
                .and_then(|symbol| spec.symbols.get(*symbol))
                .map(|symbol| symbol.value.clone()),
        ),
        Reduction::Count => match measure.array.as_ref() {
            Some(array) => {
                let mut count = 0usize;
                for row in &span.rows {
                    if !value_at(array, *row)?.is_null() {
                        count += 1;
                    }
                }
                ScalarValue::Int64(Some(count as i64))
            }
            None => ScalarValue::Int64(Some(span.rows.len() as i64)),
        },
        Reduction::First | Reduction::Last | Reduction::Final => {
            let position = match (measure.reduction, row) {
                // A plain value is taken from the current row in ALL ROWS mode.
                (Reduction::Final, Some(index)) => span.rows.get(index),
                (Reduction::First, _) => span.rows.first(),
                _ => span.rows.last(),
            };
            match (measure.array.as_ref(), position) {
                (Some(array), Some(row)) => value_at(array, *row)?,
                _ => ScalarValue::try_from(&measure.data_type)?,
            }
        }
        Reduction::Sum | Reduction::Average | Reduction::Minimum | Reduction::Maximum => {
            let collected = match measure.array.as_ref() {
                Some(array) => {
                    let mut collected = Vec::with_capacity(span.rows.len());
                    for row in &span.rows {
                        collected.push(value_at(array, *row)?);
                    }
                    collected
                }
                None => Vec::new(),
            };
            reduce(measure.reduction, &collected)?
        }
    };
    // The produced batch must match the declared schema, so each value is coerced
    // into the measure's column type.
    Ok(value
        .cast_to(&measure.data_type)
        .unwrap_or(ScalarValue::try_from(&measure.data_type)?))
}

fn reduce(reduction: Reduction, values: &[ScalarValue]) -> Result<ScalarValue, EmulatorError> {
    let present = values
        .iter()
        .filter(|value| !value.is_null())
        .collect::<Vec<_>>();
    Ok(match reduction {
        Reduction::Minimum | Reduction::Maximum => {
            let mut best: Option<&ScalarValue> = None;
            for value in present {
                best = Some(match best {
                    None => value,
                    Some(current) => {
                        let take = if reduction == Reduction::Minimum {
                            value < current
                        } else {
                            value > current
                        };
                        if take { value } else { current }
                    }
                });
            }
            best.cloned().unwrap_or(ScalarValue::Null)
        }
        Reduction::Sum | Reduction::Average => {
            let numbers = present
                .iter()
                .map(|value| scalar_f64(value))
                .collect::<Result<Vec<_>, _>>()?;
            if numbers.is_empty() {
                ScalarValue::Null
            } else if reduction == Reduction::Sum {
                ScalarValue::Float64(Some(numbers.iter().sum()))
            } else {
                ScalarValue::Float64(Some(numbers.iter().sum::<f64>() / numbers.len() as f64))
            }
        }
        _ => ScalarValue::Null,
    })
}

fn scalar_f64(value: &ScalarValue) -> Result<f64, EmulatorError> {
    match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => Ok(value),
        _ => Err(EmulatorError::Sql(format!(
            "MATCH_RECOGNIZE: cannot aggregate a {value} value"
        ))),
    }
}

fn value_at(array: &ArrayRef, row: usize) -> Result<ScalarValue, EmulatorError> {
    Ok(ScalarValue::try_from_array(array, row)?)
}

fn column_from_scalars(
    values: &[ScalarValue],
    data_type: &DataType,
) -> Result<ArrayRef, EmulatorError> {
    if values.is_empty() {
        return Ok(new_empty_array(data_type));
    }
    Ok(ScalarValue::iter_to_array(values.to_vec())?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::ast::{SetExpr, Statement};
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    /// Compile `pattern`/`define` out of a MATCH_RECOGNIZE statement.
    fn spec(sql: &str) -> Spec {
        let statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        let Statement::Query(query) = &statements[0] else {
            panic!("query")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("select")
        };
        let TableFactor::MatchRecognize {
            partition_by,
            order_by,
            measures,
            rows_per_match,
            after_match_skip,
            pattern,
            symbols,
            ..
        } = &select.from[0].relation
        else {
            panic!("match_recognize")
        };
        compile(
            partition_by.as_slice(),
            order_by.as_slice(),
            measures.as_slice(),
            rows_per_match.as_ref(),
            after_match_skip.as_ref(),
            pattern,
            symbols.as_slice(),
        )
        .expect("compiles")
    }

    fn matches(spec: &Spec, flags: &[Vec<bool>]) -> Vec<Vec<usize>> {
        match_partition(spec, flags, flags.len())
            .expect("matching")
            .into_iter()
            .map(|span| span.rows)
            .collect()
    }

    #[test]
    fn concatenation_is_greedy_but_backtracks() {
        // PATTERN (A B+) with rows a,a,b,b: the match starts at the first A.
        let spec = spec(
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY n PATTERN (A B+) \
             DEFINE A AS a = 1, B AS b = 1)",
        );
        // flags are [row][symbol] with symbols in DEFINE order (A, B).
        let flags = vec![
            vec![true, false],
            vec![true, true],
            vec![false, true],
            vec![false, true],
        ];
        assert_eq!(matches(&spec, &flags), vec![vec![0, 1, 2, 3]]);
    }

    #[test]
    fn past_last_row_prevents_overlapping_matches() {
        // Three descending runs of two rows: PATTERN (A B) finds two matches.
        let spec = spec(
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY n PATTERN (A B) \
             DEFINE A AS down = 1, B AS up = 1)",
        );
        let flags = vec![
            vec![true, false], // A
            vec![false, true], // B
            vec![true, false], // A
            vec![false, true], // B
        ];
        assert_eq!(matches(&spec, &flags), vec![vec![0, 1], vec![2, 3]]);
    }

    #[test]
    fn to_next_row_allows_overlaps() {
        let spec = spec(
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY n AFTER MATCH SKIP TO NEXT ROW \
             PATTERN (A B) DEFINE A AS down = 1, B AS up = 1)",
        );
        let flags = vec![
            vec![true, false],
            vec![false, true],
            vec![true, false],
            vec![false, true],
        ];
        assert_eq!(matches(&spec, &flags), vec![vec![0, 1], vec![2, 3]]);
    }

    #[test]
    fn quantifiers_and_alternation() {
        let spec = spec(
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY n PATTERN ((A | B){2,3}) \
             DEFINE A AS a = 1, B AS b = 1)",
        );
        let flags = vec![
            vec![true, false],
            vec![false, true],
            vec![true, false],
            vec![false, true],
        ];
        // `{2,3}` is greedy: three rows, then only one row is left for the next
        // match, which is below the minimum.
        assert_eq!(matches(&spec, &flags), vec![vec![0, 1, 2]]);
    }

    #[test]
    fn reruns_are_empty_when_nothing_matches() {
        let spec = spec(
            "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY n PATTERN (A B) \
             DEFINE A AS a = 1, B AS b = 1)",
        );
        let flags = vec![vec![false, true], vec![false, true]];
        assert!(matches(&spec, &flags).is_empty());
    }
}
