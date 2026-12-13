//! `FLATTEN` support.
//!
//! DataFusion cannot evaluate a correlated table function, and its SQL parser
//! does not accept `UNNEST(...)` in `FROM`. It *does* support `UNNEST` in a
//! projection, expanding one row per element while repeating the other columns.
//! `FLATTEN` is therefore rewritten into nested derived tables:
//!
//! ```sql
//! -- SELECT p.id, f.value FROM persons p, LATERAL FLATTEN(INPUT => p.c) f
//! SELECT p.id, sf_flat_value(__sf_flatten_1)
//!   FROM (SELECT p.*, UNNEST(sf_flatten_list(p.c, '', FALSE, FALSE, 'BOTH'))
//!                AS __sf_flatten_1
//!           FROM persons p) p
//! ```
//!
//! Each `FLATTEN` adds one nesting level, so chained flattens that reference the
//! previous level's `value` keep working. `f.value` / `f.key` / … become calls to
//! the matching `sf_flat_*` accessor, which keeps the row as a plain struct
//! column (no struct-field SQL syntax is required).

use super::ast_helpers::last_ident_value;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::LazyLock;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement,
    TableAlias, TableFactor, TableWithJoins, Value, VisitMut, VisitorMut,
    WildcardAdditionalOptions,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::ast_helpers::{factor_alias, function_expr};

/// How the generated struct fields map onto Snowflake's output columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowShape {
    /// `FLATTEN` hands out `SEQ, KEY, PATH, INDEX, VALUE, THIS` as-is.
    Flatten,
    /// `SPLIT_TO_TABLE`/`STRTOK_SPLIT_TO_TABLE` reuse the `FLATTEN` struct over
    /// the ARRAY that `SPLIT`/`STRTOK_TO_ARRAY` produce, with two adjustments:
    /// `INDEX` is 1-based, and `VALUE` is the token text rather than its JSON
    /// encoding.
    Split,
}

/// A row-generating table function.
#[derive(Debug)]
struct RowSourceKind {
    /// Table-function names, lowercase.
    names: &'static [&'static str],
    /// Output columns, in Snowflake's order.
    outputs: &'static [&'static str],
    shape: RowShape,
}

const FLATTEN_SOURCE: RowSourceKind = RowSourceKind {
    names: &["flatten"],
    outputs: &["seq", "key", "path", "index", "value", "this"],
    shape: RowShape::Flatten,
};

const SPLIT_SOURCE: RowSourceKind = RowSourceKind {
    names: &["split_to_table", "strtok_split_to_table"],
    outputs: &["seq", "index", "value"],
    shape: RowShape::Split,
};

/// The output columns of a row-generating table function (`FLATTEN`,
/// `SPLIT_TO_TABLE`, …), in Snowflake's order, or `None` when the name is not one.
///
/// This is the one list: the column resolution every wildcard expansion and every
/// name check reads has to agree with the rewrite that produces the columns.
pub(crate) fn row_source_outputs(name: &str) -> Option<&'static [&'static str]> {
    ROW_SOURCES
        .iter()
        .find(|kind| {
            kind.names
                .iter()
                .any(|candidate| candidate.eq_ignore_ascii_case(name))
        })
        .map(|kind| kind.outputs)
}

impl RowSourceKind {
    /// Prefix of the generated `UNNEST` column.
    fn column_prefix(&self) -> &'static str {
        match self.shape {
            RowShape::Flatten => "__sf_flatten_",
            RowShape::Split => "__sf_split_",
        }
    }

    /// Expression that reads `field` out of a generated struct column.
    ///
    /// Both shapes sit on `sf_flat_*` (the `SPLIT` variants unnest the ARRAY the
    /// string functions already produce), so there is exactly one `UNNEST`
    /// generator and one accessor family in the engine.
    fn field_expr(&self, column: &str, rowseq: Option<&str>, field: &str) -> Option<Expr> {
        if !self
            .outputs
            .iter()
            .any(|output| output.eq_ignore_ascii_case(field))
        {
            return None;
        }
        let base = |name: &str| function_expr(name, vec![Expr::Identifier(Ident::new(column))]);
        match (self.shape, field.to_ascii_lowercase().as_str()) {
            // FLATTEN's own fields.
            (RowShape::Flatten, _) => {
                Some(base(&format!("sf_flat_{}", field.to_ascii_lowercase())))
            }
            // A 0-based unnest index becomes Snowflake's 1-based INDEX.
            (RowShape::Split, "index") => Some(Expr::BinaryOp {
                left: Box::new(base("sf_flat_index")),
                op: BinaryOperator::Plus,
                right: Box::new(Expr::Value(Value::Number("1".to_string(), false).into())),
            }),
            // The unnest value is the token's JSON text; the column is VARCHAR.
            (RowShape::Split, "value") => Some(base_value_text(column)),
            // `SEQ` is the input record's 1-based number, which the unnest
            // cannot see (it expands one record's array at a time), so the
            // rewrite adds a `ROW_NUMBER() OVER ()` next to the unnest.
            (RowShape::Split, "seq") => rowseq.map(|rowseq| Expr::Identifier(Ident::new(rowseq))),
            (RowShape::Split, _) => None,
        }
    }

    /// The Snowflake field name a projection expression reads, when it is one of
    /// this kind's accessors.
    fn output_field(
        &self,
        expr: &Expr,
        column: &str,
        rowseq: Option<&str>,
    ) -> Option<&'static str> {
        let rendered = expr.to_string();
        self.outputs.iter().copied().find(|field| {
            self.field_expr(column, rowseq, field)
                .is_some_and(|built| built.to_string() == rendered)
        })
    }
}

/// `sf_json_text(sf_flat_value(column))`: the token, not its JSON encoding.
fn base_value_text(column: &str) -> Expr {
    function_expr(
        "sf_json_text",
        vec![function_expr(
            "sf_flat_value",
            vec![Expr::Identifier(Ident::new(column))],
        )],
    )
}

const ROW_SOURCES: [&RowSourceKind; 2] = [&FLATTEN_SOURCE, &SPLIT_SOURCE];

/// `true` when the rendered SQL mentions any row-generating table function.
///
/// Cheap gate for the statement rewriter: it avoids the catalog lookups that
/// building [`TableColumns`] needs for statements that cannot contain one.
pub fn mentions_row_source(sql: &str) -> bool {
    let text = sql.to_ascii_lowercase();
    ROW_SOURCES
        .iter()
        .flat_map(|kind| kind.names.iter())
        .any(|name| text.contains(name))
}

const BASE_FALLBACK_ALIAS: &str = "__sf_base";

/// Result of rewriting a `SELECT`.
#[derive(Debug, Clone, Default)]
pub struct FlattenContext {
    /// `true` when at least one `FLATTEN` was rewritten.
    pub rewritten: bool,
    /// Row-source alias (lowercase) → its generated `UNNEST` column.
    pub targets: HashMap<String, RowTarget>,
    /// Columns of the base relation, so a bare name that belongs to the table is
    /// never rewritten into a row-source accessor.
    pub base_columns: Vec<String>,
}

/// Column names per referenced relation, keyed by the lowercase table name.
#[derive(Debug, Clone, Default)]
pub struct TableColumns {
    columns: HashMap<String, Vec<String>>,
}

impl TableColumns {
    pub fn insert(&mut self, table: &str, columns: Vec<String>) {
        self.columns.insert(table.to_ascii_lowercase(), columns);
    }

    fn get(&self, table: &str) -> &[String] {
        self.columns
            .get(&table.to_ascii_lowercase())
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

struct Templates {
    select: Select,
    query: Query,
    wildcard: WildcardAdditionalOptions,
}

static TEMPLATES: LazyLock<Templates> = LazyLock::new(|| {
    let statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT * FROM __sf_seed")
        .expect("static template parses");
    let Statement::Query(query) = statements.into_iter().next().expect("one statement") else {
        panic!("static template is a query");
    };
    let SetExpr::Select(select) = query.body.as_ref().clone() else {
        panic!("static template is a select");
    };
    let wildcard = match select.projection.first() {
        Some(SelectItem::Wildcard(options)) => options.clone(),
        _ => panic!("static template projects a wildcard"),
    };
    Templates {
        select: *select,
        query: *query,
        wildcard,
    }
});

#[derive(Debug, Clone)]
struct Spec {
    kind: &'static RowSourceKind,
    alias: Option<String>,
    /// Generator arguments, already ordered and defaulted for this kind.
    args: Vec<Expr>,
}

/// Where an alias's generated column lives, and what kind of row source it is.
#[derive(Debug, Clone)]
pub struct RowTarget {
    column: String,
    kind: &'static RowSourceKind,
    /// The generated `ROW_NUMBER() OVER ()` column a `SPLIT_TO_TABLE` row
    /// carries as its input-record number.
    rowseq: Option<String>,
}

impl RowTarget {
    fn field_expr(&self, field: &str) -> Option<Expr> {
        self.kind
            .field_expr(&self.column, self.rowseq.as_deref(), field)
    }
}

/// Rewrite every `FLATTEN` in a statement, including nested subqueries and the
/// `ORDER BY` of the level that contains it.
pub fn rewrite_statement(statement: &mut Statement, tables: &TableColumns) {
    let mut visitor = FlattenRewriter { tables };
    let _ = statement.visit(&mut visitor);
}

struct FlattenRewriter<'a> {
    tables: &'a TableColumns,
}

impl VisitorMut for FlattenRewriter<'_> {
    type Break = ();

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        // Nested queries were rewritten first (post-order), so a `SELECT` seen
        // here still has its own `FLATTEN` factors.
        let mut context = FlattenContext::default();
        match query.body.as_mut() {
            SetExpr::Select(select) => {
                let base_columns = base_table_name(select)
                    .map(|table| self.tables.get(&table).to_vec())
                    .unwrap_or_default();
                let rewritten = rewrite_select(select, &base_columns);
                context.rewritten = rewritten.rewritten;
                context.targets = rewritten.targets;
                context.base_columns = rewritten.base_columns;
            }
            SetExpr::SetOperation { left, right, .. } => {
                rewrite_branch(left, self.tables, &mut context);
                rewrite_branch(right, self.tables, &mut context);
            }
            _ => {}
        }
        if context.rewritten
            && let Some(order_by) = query.order_by.as_mut()
        {
            rewrite_order_by(order_by, &context);
        }
        ControlFlow::Continue(())
    }
}

/// Set-operation branches are plain `SetExpr`s and have no `Query` node of their
/// own, so they are rewritten from the parent query.
fn rewrite_branch(body: &mut SetExpr, tables: &TableColumns, context: &mut FlattenContext) {
    match body {
        SetExpr::Select(select) => {
            let base_columns = base_table_name(select)
                .map(|table| tables.get(&table).to_vec())
                .unwrap_or_default();
            let rewritten = rewrite_select(select, &base_columns);
            context.rewritten |= rewritten.rewritten;
            context.targets.extend(rewritten.targets);
        }
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_branch(left, tables, context);
            rewrite_branch(right, tables, context);
        }
        _ => {}
    }
}

fn rewrite_order_by(
    order_by: &mut datafusion::sql::sqlparser::ast::OrderBy,
    context: &FlattenContext,
) {
    let mut visitor = RowSourceVisitor {
        targets: &context.targets,
        bare: context
            .targets
            .values()
            .next()
            .filter(|_| context.targets.len() == 1),
        base_columns: &context.base_columns,
    };
    let _ = order_by.visit(&mut visitor);
}

fn base_table_name(select: &Select) -> Option<String> {
    for element in &select.from {
        if is_row_source_factor(&element.relation) {
            continue;
        }
        if let TableFactor::Table { name, .. } = &element.relation {
            return Some(last_ident_value(name));
        }
        return None;
    }
    None
}

/// Rewrite the `FLATTEN` table functions of one `SELECT`.
///
/// `base_columns` supplies the columns of the single base relation, which is what
/// expands `*` without leaking the generated struct column.
pub fn rewrite_select(select: &mut Select, base_columns: &[String]) -> FlattenContext {
    let (specs, mut base) = match classify(&select.from) {
        Some(result) => result,
        None => return FlattenContext::default(),
    };
    if specs.is_empty() {
        return FlattenContext::default();
    }

    // A derived base table without an alias would leave the generated
    // projection's `<alias>.*` unbound ("Invalid qualifier __sf_base"), which
    // is what `FLATTEN` over an unaliased subquery hits, including one that
    // aggregates, e.g. `FLATTEN(INPUT => ARRAY_AGG(x))`.
    if let Some(factor) = base.as_mut()
        && factor_alias(factor).is_none()
    {
        attach_alias(factor, BASE_FALLBACK_ALIAS);
    }
    let base_alias = base.as_ref().and_then(factor_alias);

    let mut current = base;
    let mut level_alias = base_alias.clone();
    let mut targets: HashMap<String, RowTarget> = HashMap::new();
    let mut row_aliases: Vec<String> = Vec::new();

    for (index, spec) in specs.iter().enumerate() {
        let column = format!("{}{}", spec.kind.column_prefix(), index + 1);
        let rowseq_column =
            (spec.kind.shape == RowShape::Split).then(|| format!("__sf_rowseq_{}", index + 1));
        let mut inner = TEMPLATES.select.clone();
        inner.distinct = None;
        inner.projection = Vec::new();
        if current.is_some()
            && let Some(alias) = &level_alias
        {
            inner.projection.push(SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(vec![Ident::new(
                    alias,
                )])),
                TEMPLATES.wildcard.clone(),
            ));
        }
        if let Some(rowseq) = &rowseq_column {
            inner.projection.push(SelectItem::ExprWithAlias {
                expr: row_number_expr(),
                alias: Ident::new(rowseq),
            });
        }
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: function_expr("unnest", vec![generator_call(spec)]),
            alias: Ident::new(&column),
        });
        inner.selection = None;
        inner.having = None;
        inner.qualify = None;
        inner.sort_by = Vec::new();
        inner.from = current
            .take()
            .map(|relation| TableWithJoins {
                relation,
                joins: Vec::new(),
            })
            .into_iter()
            .collect();

        let mut query = TEMPLATES.query.clone();
        query.with = None;
        query.order_by = None;
        query.limit_clause = None;
        query.fetch = None;
        query.locks = Vec::new();
        query.for_clause = None;
        query.settings = None;
        query.format_clause = None;
        query.pipe_operators = Vec::new();
        query.body = Box::new(SetExpr::Select(Box::new(inner)));

        let alias = level_alias
            .clone()
            .unwrap_or_else(|| BASE_FALLBACK_ALIAS.to_string());
        level_alias = Some(alias.clone());
        current = Some(TableFactor::Derived {
            lateral: false,
            subquery: Box::new(query),
            alias: Some(TableAlias {
                explicit: true,
                name: Ident::new(alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        });

        let row_alias = spec.alias.clone().unwrap_or_else(|| format!("row{index}"));
        row_aliases.push(row_alias.clone());
        targets.insert(
            row_alias.to_ascii_lowercase(),
            RowTarget {
                column,
                kind: spec.kind,
                rowseq: rowseq_column.clone(),
            },
        );
    }

    if let Some(relation) = current {
        select.from = vec![TableWithJoins {
            relation,
            joins: Vec::new(),
        }];
    }

    let multi = row_aliases.len() > 1;
    select.projection = select
        .projection
        .iter()
        .flat_map(|item| {
            expand_projection(
                item,
                base_columns,
                &base_alias,
                &row_aliases,
                &targets,
                multi,
            )
        })
        .collect();

    let single = (targets.len() == 1)
        .then(|| targets.values().next())
        .flatten();
    let mut visitor = RowSourceVisitor {
        targets: &targets,
        bare: single,
        base_columns,
    };
    let _ = select.visit(&mut visitor);
    // A bare `f.value` projection should be named VALUE (Snowflake's column
    // name), not after the generated `UNNEST` column.
    select.projection = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(expr) => match row_output_field(expr, &targets) {
                Some(field) => SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: Ident::new(field),
                },
                None => item.clone(),
            },
            other => other.clone(),
        })
        .collect();

    FlattenContext {
        rewritten: true,
        targets,
        base_columns: base_columns.to_vec(),
    }
}

fn classify(from: &[TableWithJoins]) -> Option<(Vec<Spec>, Option<TableFactor>)> {
    if from.is_empty() {
        return None;
    }
    let mut specs = Vec::new();
    let mut base = None;
    for element in from {
        if !element.joins.is_empty() {
            return None;
        }
        match row_source_spec(&element.relation) {
            Some(spec) => specs.push(spec),
            None => {
                if base.is_some() {
                    // Several base relations: not supported.
                    return None;
                }
                base = Some(element.relation.clone());
            }
        }
    }
    Some((specs, base))
}

/// `true` when the table factor is any row-generating table function this
/// rewriter understands (`FLATTEN`, `SPLIT_TO_TABLE`, `STRTOK_SPLIT_TO_TABLE`).
pub fn is_row_source_factor(factor: &TableFactor) -> bool {
    row_source_spec(factor).is_some()
}

/// The columns a row-generating table function exposes, in Snowflake's order, or
/// `None` when the factor is not one.
///
/// The rewrite turns the call into a derived table whose one column is a struct,
/// so these names exist only here: [`select_rewrite`](super::select_rewrite) reads
/// them for the references it resolves before this rewrite runs.
pub fn row_source_columns(factor: &TableFactor) -> Option<Vec<String>> {
    let spec = row_source_spec(factor)?;
    Some(
        spec.kind
            .outputs
            .iter()
            .map(|output| output.to_string())
            .collect(),
    )
}

fn row_source_spec(factor: &TableFactor) -> Option<Spec> {
    let (name, args, alias) = match factor {
        TableFactor::Function {
            lateral: true,
            name,
            args,
            alias,
            ..
        } => (name, args, alias),
        TableFactor::TableFunction {
            expr: Expr::Function(function),
            alias,
            ..
        } => (&function.name, function_arguments(function)?, alias),
        _ => return None,
    };
    let kind = kind_for(name)?;
    let args = args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Named { name, arg, .. } => {
                Some((Some(name.value.clone()), function_arg_expr(arg)?))
            }
            FunctionArg::Unnamed(arg) => Some((None, function_arg_expr(arg)?)),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let alias = alias.as_ref().map(|alias| alias.name.value.clone());
    match kind.shape {
        RowShape::Flatten => flatten_spec(args, alias),
        RowShape::Split => {
            // The matched name, not the kind, decides the semantics: one kind
            // holds both SPLIT_TO_TABLE and STRTOK_SPLIT_TO_TABLE.
            let tokenize = last_ident_value(name).eq_ignore_ascii_case("strtok_split_to_table");
            split_spec(kind, tokenize, args, alias)
        }
    }
}

fn function_arguments(function: &Function) -> Option<&Vec<FunctionArg>> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    Some(&list.args)
}

fn kind_for(name: &ObjectName) -> Option<&'static RowSourceKind> {
    let last = name.0.last().and_then(|part| part.as_ident())?;
    ROW_SOURCES.iter().copied().find(|kind| {
        kind.names
            .iter()
            .any(|name| last.value.eq_ignore_ascii_case(name))
    })
}

fn function_arg_expr(arg: &FunctionArgExpr) -> Option<Expr> {
    match arg {
        FunctionArgExpr::Expr(expr) => Some(expr.clone()),
        _ => None,
    }
}

/// `FLATTEN(INPUT => …, PATH => …, OUTER => …, RECURSIVE => …, MODE => …)`.
fn flatten_spec(args: Vec<(Option<String>, Expr)>, alias: Option<String>) -> Option<Spec> {
    let mut spec = Spec {
        kind: &FLATTEN_SOURCE,
        alias,
        args: vec![Expr::Value(Value::Null.into())],
    };
    let mut slots: [Option<Expr>; 5] = [None, None, None, None, None];
    let mut positional = 0;
    for (name, expr) in args {
        let slot = match name {
            Some(name) => match name.to_ascii_uppercase().as_str() {
                "INPUT" => Some(0),
                "PATH" => Some(1),
                "OUTER" => Some(2),
                "RECURSIVE" => Some(3),
                "MODE" => Some(4),
                _ => None,
            },
            None => {
                positional += 1;
                Some(positional - 1)
            }
        };
        if let Some(slot) = slot
            && let Some(target) = slots.get_mut(slot)
        {
            *target = Some(expr);
        }
    }
    let input = slots[0].take()?;
    spec.args = vec![
        input,
        slots[1]
            .take()
            .unwrap_or_else(|| Expr::Value(Value::SingleQuotedString(String::new()).into())),
        slots[2]
            .take()
            .unwrap_or_else(|| Expr::Value(Value::Boolean(false).into())),
        slots[3]
            .take()
            .unwrap_or_else(|| Expr::Value(Value::Boolean(false).into())),
        slots[4]
            .take()
            .unwrap_or_else(|| Expr::Value(Value::SingleQuotedString("BOTH".to_string()).into())),
    ];
    Some(spec)
}

/// `SPLIT_TO_TABLE(string, delimiter)` / `STRTOK_SPLIT_TO_TABLE(string[,
/// delimiter_set])`.
///
/// The ARRAY these produce is exactly what `FLATTEN` already unnests, so the spec
/// is a `FLATTEN` argument list with the string function composed in: `SPLIT`
/// keeps empty parts (`SPLIT_TO_TABLE('')` is one empty token) while
/// `STRTOK_TO_ARRAY` drops them (`STRTOK_SPLIT_TO_TABLE('')` is no rows).
fn split_spec(
    kind: &'static RowSourceKind,
    tokenize: bool,
    args: Vec<(Option<String>, Expr)>,
    alias: Option<String>,
) -> Option<Spec> {
    let mut positional = args
        .into_iter()
        .filter(|(name, _)| name.is_none())
        .map(|(_, expr)| expr)
        .collect::<Vec<_>>();
    if positional.is_empty() {
        return None;
    }
    let subject = positional.remove(0);
    let mut array_args = vec![subject];
    let function = if tokenize {
        array_args.push(
            positional
                .pop()
                .unwrap_or_else(|| Expr::Value(Value::SingleQuotedString(" ".to_string()).into())),
        );
        "sf_str_strtok_to_array"
    } else {
        // SPLIT_TO_TABLE requires its delimiter.
        array_args.push(positional.pop()?);
        "sf_str_split"
    };
    Some(Spec {
        kind,
        alias,
        args: vec![
            function_expr(function, array_args),
            Expr::Value(Value::SingleQuotedString(String::new()).into()),
            Expr::Value(Value::Boolean(false).into()),
            Expr::Value(Value::Boolean(false).into()),
            Expr::Value(Value::SingleQuotedString("BOTH".to_string()).into()),
        ],
    })
}

/// Both shapes unnest through `sf_flatten_list`; a split spec pre-composes its
/// argument list as `<array expression>, '', FALSE, FALSE, 'BOTH'`.
/// `ROW_NUMBER() OVER ()`: the record number `SPLIT_TO_TABLE.SEQ` reports.
fn row_number_expr() -> Expr {
    use datafusion::sql::sqlparser::ast::{
        FunctionArgumentList, FunctionArguments, NullTreatment, WindowSpec, WindowType,
    };
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new("row_number")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: Vec::new(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None::<NullTreatment>,
        over: Some(WindowType::WindowSpec(WindowSpec {
            window_name: None,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            window_frame: None,
        })),
        within_group: Vec::new(),
    })
}

fn generator_call(spec: &Spec) -> Expr {
    function_expr("sf_flatten_list", spec.args.clone())
}

fn attach_alias(factor: &mut TableFactor, alias: &str) {
    let target = Some(TableAlias {
        explicit: true,
        name: Ident::new(alias),
        columns: Vec::new(),
        at: None,
    });
    match factor {
        TableFactor::Table { alias: slot, .. }
        | TableFactor::Derived { alias: slot, .. }
        | TableFactor::TableFunction { alias: slot, .. } => *slot = target,
        _ => {}
    }
}

fn expand_projection(
    item: &SelectItem,
    base_columns: &[String],
    base_alias: &Option<String>,
    row_aliases: &[String],
    targets: &HashMap<String, RowTarget>,
    multi: bool,
) -> Vec<SelectItem> {
    match item {
        SelectItem::Wildcard(_) => {
            let mut items = base_column_items(base_columns, base_alias.as_deref());
            for (index, alias) in row_aliases.iter().enumerate() {
                let Some(target) = targets.get(&alias.to_ascii_lowercase()) else {
                    continue;
                };
                items.extend(row_output_items(target, index, multi));
            }
            items
        }
        SelectItem::QualifiedWildcard(kind, _) => {
            let SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                return vec![item.clone()];
            };
            let qualifier = last_ident_value(name);
            let lower = qualifier.to_ascii_lowercase();
            if let Some(target) = targets.get(&lower) {
                let index = row_aliases
                    .iter()
                    .position(|alias| alias.eq_ignore_ascii_case(&qualifier))
                    .unwrap_or(0);
                return row_output_items(target, index, multi);
            }
            if base_alias
                .as_deref()
                .is_some_and(|alias| alias.eq_ignore_ascii_case(&qualifier))
            {
                return base_column_items(base_columns, Some(&qualifier));
            }
            vec![item.clone()]
        }
        other => vec![other.clone()],
    }
}

fn base_column_items(base_columns: &[String], alias: Option<&str>) -> Vec<SelectItem> {
    base_columns
        .iter()
        .filter(|column| !column.starts_with(crate::model::types::HIDDEN_OFFSET_PREFIX))
        .map(|column| match alias {
            Some(alias) => SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                Ident::new(alias),
                Ident::new(column),
            ])),
            None => SelectItem::UnnamedExpr(Expr::Identifier(Ident::new(column))),
        })
        .collect()
}

fn row_output_items(target: &RowTarget, index: usize, multi: bool) -> Vec<SelectItem> {
    target
        .kind
        .outputs
        .iter()
        .filter_map(|field| {
            let expr = target.field_expr(field)?;
            Some(SelectItem::ExprWithAlias {
                expr,
                alias: Ident::new(if multi {
                    format!("{field}_{}", index + 1)
                } else {
                    (*field).to_string()
                }),
            })
        })
        .collect()
}

/// The Snowflake field name a projection expression reads, when it came from a
/// row source. Which source produced it is decided by comparing against the
/// expression that source builds for each of its fields.
fn row_output_field(expr: &Expr, targets: &HashMap<String, RowTarget>) -> Option<&'static str> {
    targets.values().find_map(|target| {
        target
            .kind
            .output_field(expr, &target.column, target.rowseq.as_deref())
    })
}

struct RowSourceVisitor<'a> {
    targets: &'a HashMap<String, RowTarget>,
    /// The single row source, when there is exactly one: a bare `value` in
    /// `SELECT value FROM TABLE(SPLIT_TO_TABLE(…))` refers to it.
    bare: Option<&'a RowTarget>,
    /// Columns of the base relation, which win over a bare field name.
    base_columns: &'a [String],
}

impl VisitorMut for RowSourceVisitor<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        // A bare `value`/`index`/`seq`, when only one row source is present and
        // the base relation has no column of that name.
        if let Expr::Identifier(ident) = expr {
            let Some(target) = self.bare else {
                return ControlFlow::Continue(());
            };
            let shadowed = self
                .base_columns
                .iter()
                .any(|column| column.eq_ignore_ascii_case(&ident.value));
            if shadowed {
                return ControlFlow::Continue(());
            }
            if let Some(built) = target.field_expr(&ident.value) {
                *expr = built;
            }
            return ControlFlow::Continue(());
        }
        let Expr::CompoundIdentifier(parts) = expr else {
            return ControlFlow::Continue(());
        };
        if parts.len() != 2 {
            return ControlFlow::Continue(());
        }
        let Some(target) = self.targets.get(&parts[0].value.to_ascii_lowercase()) else {
            return ControlFlow::Continue(());
        };
        let Some(built) = target.field_expr(&parts[1].value) else {
            return ControlFlow::Continue(());
        };
        *expr = built;
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewrite(sql: &str, base_columns: &[&str]) -> String {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        let mut tables = TableColumns::default();
        tables.insert(
            "t",
            base_columns
                .iter()
                .map(|column| (*column).to_string())
                .collect(),
        );
        tables.insert(
            "persons",
            base_columns
                .iter()
                .map(|column| (*column).to_string())
                .collect(),
        );
        rewrite_statement(&mut statement, &tables);
        statement.to_string()
    }

    #[test]
    fn lateral_flatten_becomes_a_derived_unnest_level() {
        let sql = rewrite(
            "SELECT p.id, f.value FROM persons p, LATERAL FLATTEN(INPUT => p.c) f",
            &["id", "c"],
        );
        let lower = sql.to_ascii_lowercase();
        assert!(
            lower.contains("unnest(sf_flatten_list(p.c, '', false, false, 'both'))"),
            "{sql}"
        );
        assert!(lower.contains("sf_flat_value(__sf_flatten_1)"), "{sql}");
        assert!(lower.contains("as __sf_flatten_1"), "{sql}");
    }

    #[test]
    fn wildcard_expands_base_columns_and_flatten_outputs() {
        let sql = rewrite(
            "SELECT * FROM t, LATERAL FLATTEN(INPUT => t.v) f",
            &["id", "v"],
        );
        for column in [
            "t.id", "t.v", "seq", "key", "path", "index", "value", "this",
        ] {
            assert!(
                sql.to_ascii_lowercase()
                    .contains(&column.to_ascii_lowercase()),
                "missing {column} in {sql}"
            );
        }
        assert!(
            !sql.contains("__sf_flatten_1,"),
            "struct column leaked into {sql}"
        );
    }

    #[test]
    fn table_flatten_without_base_relation() {
        let sql = rewrite(
            "SELECT f.key FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{\"a\":1}'))) f",
            &[],
        );
        let lower = sql.to_ascii_lowercase();
        assert!(lower.contains("unnest(sf_flatten_list(parse_json"), "{sql}");
        assert!(lower.contains("sf_flat_key(__sf_flatten_1)"), "{sql}");
    }

    #[test]
    fn chained_flattens_nest_levels() {
        let sql = rewrite(
            "SELECT f1.value:type FROM persons p, LATERAL FLATTEN(INPUT => p.c, PATH => 'contact') f, \
             LATERAL FLATTEN(INPUT => f.value:business) f1",
            &["id", "c"],
        );
        assert!(sql.contains("__sf_flatten_1"), "{sql}");
        assert!(sql.contains("__sf_flatten_2"), "{sql}");
        // The `:type` traversal is rewritten later, by the JSON rewriter.
        assert!(sql.contains("sf_flat_value(__sf_flatten_2):type"), "{sql}");
        assert!(
            sql.contains("sf_flat_value(__sf_flatten_1):business"),
            "{sql}"
        );
    }

    #[test]
    fn named_and_positional_arguments_are_both_accepted() {
        let sql = rewrite(
            "SELECT f.value FROM t, LATERAL FLATTEN(t.v, 'a', TRUE, TRUE, 'ARRAY') f",
            &["v"],
        );
        assert!(
            sql.to_ascii_lowercase()
                .contains("'a', true, true, 'array'"),
            "{sql}"
        );
    }
}

#[cfg(test)]
mod tests_split {
    use super::*;

    fn rewrite(sql: &str) -> String {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(&mut statement, &TableColumns::default());
        statement.to_string()
    }

    #[test]
    fn split_to_table_unnests_the_split_array() {
        let sql = rewrite("SELECT value FROM TABLE(SPLIT_TO_TABLE('a,,c', ','))");
        let lower = sql.to_ascii_lowercase();
        // SPLIT keeps empty parts; STRTOK_TO_ARRAY would drop them.
        assert!(lower.contains("sf_str_split('a,,c', ',')"), "{sql}");
        assert!(lower.contains("unnest(sf_flatten_list("), "{sql}");
        assert!(
            lower.contains("sf_json_text(sf_flat_value(__sf_split_1))"),
            "{sql}"
        );
    }

    #[test]
    fn strtok_split_to_table_unnests_the_token_array() {
        let sql = rewrite("SELECT value FROM TABLE(STRTOK_SPLIT_TO_TABLE('a@b.c', '@.'))");
        let lower = sql.to_ascii_lowercase();
        assert!(
            lower.contains("sf_str_strtok_to_array('a@b.c', '@.')"),
            "{sql}"
        );
        // An omitted delimiter set defaults to a space.
        let default = rewrite("SELECT value FROM TABLE(STRTOK_SPLIT_TO_TABLE('a b'))");
        assert!(
            default
                .to_ascii_lowercase()
                .contains("sf_str_strtok_to_array('a b', ' ')"),
            "{default}"
        );
        // SPLIT_TO_TABLE has no default delimiter.
        assert!(
            !rewrite("SELECT value FROM TABLE(SPLIT_TO_TABLE('a,b'))")
                .to_ascii_lowercase()
                .contains("sf_flatten_list")
        );
    }

    #[test]
    fn index_is_one_based_and_value_is_text() {
        let sql =
            rewrite("SELECT x.index, x.value, x.seq FROM t, LATERAL SPLIT_TO_TABLE(t.s, ',') x");
        let lower = sql.to_ascii_lowercase();
        assert!(
            lower.contains("sf_flat_index(__sf_split_1) + 1 as index"),
            "{sql}"
        );
        assert!(
            lower.contains("sf_json_text(sf_flat_value(__sf_split_1)) as value"),
            "{sql}"
        );
        // SEQ is the input record's number, which the rewrite carries as a
        // row number next to the unnest (the unnest expands one record's array).
        assert!(lower.contains("__sf_rowseq_1 as seq"), "{sql}");
        assert!(
            lower.contains("row_number() over () as __sf_rowseq_1"),
            "{sql}"
        );
    }

    #[test]
    fn wildcard_expands_to_the_three_output_columns() {
        let sql = rewrite("SELECT * FROM TABLE(SPLIT_TO_TABLE('a,b', ','))");
        let lower = sql.to_ascii_lowercase();
        for column in ["as seq", "as index", "as value"] {
            assert!(lower.contains(column), "missing {column} in {sql}");
        }
    }

    #[test]
    fn a_base_column_wins_over_a_bare_field_name() {
        let mut tables = TableColumns::default();
        tables.insert("t", vec!["id".to_string(), "value".to_string()]);
        let mut statement = Parser::parse_sql(
            &SnowflakeDialect {},
            "SELECT value FROM t, LATERAL SPLIT_TO_TABLE(t.id, ',') x",
        )
        .expect("parse")
        .remove(0);
        rewrite_statement(&mut statement, &tables);
        // `value` belongs to `t`, so it must not become the split accessor.
        assert!(
            !statement
                .to_string()
                .to_ascii_lowercase()
                .contains("sf_json_text")
        );
    }
}

#[cfg(test)]
mod order_by_tests {
    use super::*;

    /// `ORDER BY value` must keep referring to the base table's `value` column:
    /// rewriting it into a row-source accessor silently reorders the result.
    #[test]
    fn a_base_column_in_order_by_is_not_rewritten() {
        let mut tables = TableColumns::default();
        tables.insert("rv", vec!["g".into(), "v".into(), "value".into()]);
        let mut statement = Parser::parse_sql(
            &SnowflakeDialect {},
            "SELECT v FROM rv, LATERAL SPLIT_TO_TABLE(rv.v, ',') x ORDER BY value",
        )
        .expect("parse")
        .remove(0);
        rewrite_statement(&mut statement, &tables);
        let sql = statement.to_string();
        let tail = sql.split("ORDER BY").nth(1).unwrap_or_default().trim();
        assert_eq!(tail, "value", "{sql}");
    }

    /// The same statement without a base `value` column does resolve to the row
    /// source, which is what makes the check above meaningful.
    #[test]
    fn a_bare_field_in_order_by_resolves_to_the_row_source() {
        let mut tables = TableColumns::default();
        tables.insert("rv", vec!["g".into(), "v".into()]);
        let mut statement = Parser::parse_sql(
            &SnowflakeDialect {},
            "SELECT v FROM rv, LATERAL SPLIT_TO_TABLE(rv.v, ',') x ORDER BY value",
        )
        .expect("parse")
        .remove(0);
        rewrite_statement(&mut statement, &tables);
        assert!(
            statement
                .to_string()
                .contains("ORDER BY sf_json_text(sf_flat_value(__sf_split_1))"),
            "{statement}"
        );
    }
}
