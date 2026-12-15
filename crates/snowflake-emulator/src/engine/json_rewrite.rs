//! AST rewriting for Snowflake semi-structured access syntax.
//!
//! DataFusion can parse `v:a` (`Expr::JsonAccess`) but cannot execute it: the
//! logical planner turns it into `Operator::Colon`, which the physical planner
//! rejects. Indexing a `VARIANT` column is planned as Arrow array access, which
//! also fails because semi-structured values are `Utf8`. Both forms are
//! therefore rewritten here into calls to the JSON scalar functions:
//!
//! | Snowflake form | Rewritten form |
//! | --- | --- |
//! | `v:a.b[0]` | `sf_json_get(v, 'a.b[0]')` |
//! | `v['a']` | `sf_json_get(v, 'a')` |
//! | `v:a::VARCHAR` | `sf_json_text(sf_json_get(v, 'a'))` |
//! | `v:a = 'x'` | `sf_json_get(v, 'a') = to_variant('x')` |
//!
//! Array literals (`[1, 2]`, `ARRAY[1, 2]`) and casts to `ARRAY`/`OBJECT` are
//! rewritten too: DataFusion plans a literal as an Arrow `List` (which none of
//! the emulator's array functions read) and cannot plan `ARRAY` as a cast target
//! without an element type.

use super::query_names::ProjectionNamer;
use crate::model::types::{SnowflakeType, TimestampTypeMapping, is_semi_structured};
use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    AccessExpr, BinaryOperator, CastKind, DataType as SqlDataType, DuplicateTreatment,
    ExactNumberInfo, Expr, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments,
    JsonPath, JsonPathElem, Query, Statement, Subscript, UnaryOperator, Value, VisitMut,
    VisitorMut,
};

use crate::engine::{array_udf, json_udf};
use crate::error::EmulatorError;

/// Semi-structured columns visible to the statement being rewritten, with the
/// type each was declared as. The type exists for the write-path coercion, which
/// rejects an `OBJECT` for a `VARCHAR` column while accepting a `VARIANT`; every
/// other form is detected structurally, so a column's declared type is only read
/// for a bare column reference.
#[derive(Debug, Clone, Default)]
pub struct JsonContext {
    /// Every semi-structured column the statement mentions, by name, so an
    /// unqualified reference resolves.
    semi_structured: HashMap<String, SnowflakeType>,
    /// The same, per relation qualifier (an alias, a table name, a CTE or a
    /// derived table), so `s.c` is decided by the relation `s` names even when a
    /// sibling relation spells its own `c` differently.
    relations: HashMap<String, HashMap<String, SnowflakeType>>,
    /// Every column of every relation the statement reads, by bare name.
    ///
    /// A name two relations spell differently is dropped: a type that could
    /// belong to either side may not decide a rewrite. The date/time layer uses
    /// this to read a text operand of a comparison as the timestamp it is
    /// compared with.
    typed: HashMap<String, SnowflakeType>,
    /// Names two relations spell with different types, which stay ambiguous even
    /// if a later relation agrees with the first.
    ambiguous: std::collections::HashSet<String>,
    /// The same, per relation qualifier.
    typed_relations: HashMap<String, HashMap<String, SnowflakeType>>,
    /// Every column name each relation exposes, including columns whose type is
    /// not known here. A relation absent from this map has an unknown shape.
    relation_names: HashMap<String, std::collections::HashSet<String>>,
    /// Column names exposed without a qualifier by unaliased derived tables.
    flat_names: std::collections::HashSet<String>,
}

impl JsonContext {
    /// Every column is a `VARIANT`, which is what a test's scratch table usually
    /// needs.
    #[cfg(test)]
    pub fn with_columns<I, S>(columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::with_types(
            columns
                .into_iter()
                .map(|name| (name.into(), SnowflakeType::Variant)),
        )
    }

    pub fn with_types<I, S>(columns: I) -> Self
    where
        I: IntoIterator<Item = (S, SnowflakeType)>,
        S: Into<String>,
    {
        Self {
            semi_structured: columns
                .into_iter()
                .map(|(name, snowflake_type)| (name.into().to_ascii_lowercase(), snowflake_type))
                .collect(),
            relations: HashMap::new(),
            typed: HashMap::new(),
            ambiguous: std::collections::HashSet::new(),
            typed_relations: HashMap::new(),
            relation_names: HashMap::new(),
            flat_names: std::collections::HashSet::new(),
        }
    }

    /// Record every column name one relation exposes, independent of whether its
    /// type is known. An empty list leaves the relation's shape unknown.
    pub(crate) fn insert_relation_names(&mut self, qualifier: &str, names: Vec<String>) {
        self.relation_names.insert(
            qualifier.to_ascii_lowercase(),
            names
                .into_iter()
                .map(|name| name.to_ascii_lowercase())
                .collect(),
        );
    }

    /// Record the column names an unaliased derived table exposes.
    pub(crate) fn insert_flat_names(&mut self, names: Vec<String>) {
        self.flat_names
            .extend(names.into_iter().map(|name| name.to_ascii_lowercase()));
    }

    /// Whether `qualifier` exposes `column`, or `None` when its shape is unknown.
    pub(crate) fn relation_exposes(&self, qualifier: &str, column: &str) -> Option<bool> {
        let names = self.relation_names.get(&qualifier.to_ascii_lowercase())?;
        if names.is_empty() {
            return None;
        }
        Some(names.contains(&column.to_ascii_lowercase()))
    }

    /// Whether an unaliased derived table exposes `column`, or `None` when none
    /// is registered or its shape is unknown.
    pub(crate) fn flat_exposes(&self, column: &str) -> Option<bool> {
        if self.flat_names.is_empty() {
            return None;
        }
        Some(self.flat_names.contains(&column.to_ascii_lowercase()))
    }

    /// Record the semi-structured columns a relation exposes without a qualifier
    /// of its own — an unaliased derived table, whose columns an unqualified
    /// reference still reaches.
    pub(crate) fn insert_flat_columns(&mut self, columns: HashMap<String, SnowflakeType>) {
        for (name, snowflake_type) in columns {
            if is_semi_structured(&snowflake_type) {
                self.semi_structured
                    .entry(name.clone())
                    .or_insert_with(|| snowflake_type.clone());
            }
            self.record_typed(name, snowflake_type);
        }
    }

    /// Remember one column's declared type, unless two relations disagree on it.
    fn record_typed(&mut self, name: String, snowflake_type: SnowflakeType) {
        if self.ambiguous.contains(&name) {
            return;
        }
        match self.typed.entry(name.clone()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(snowflake_type);
            }
            std::collections::hash_map::Entry::Occupied(entry) => {
                if entry.get() != &snowflake_type {
                    entry.remove();
                    self.ambiguous.insert(name);
                }
            }
        }
    }

    /// Record the semi-structured columns one relation exposes, under the
    /// qualifier a reference to it uses.
    pub(crate) fn insert_relation(
        &mut self,
        qualifier: &str,
        columns: HashMap<String, SnowflakeType>,
    ) {
        for (name, snowflake_type) in &columns {
            if is_semi_structured(snowflake_type) {
                self.semi_structured
                    .entry(name.clone())
                    .or_insert_with(|| snowflake_type.clone());
            }
            // A bare name is only usable when every relation agrees on it.
            self.record_typed(name.clone(), snowflake_type.clone());
        }
        self.relations.insert(
            qualifier.to_ascii_lowercase(),
            columns
                .iter()
                .filter(|(_, snowflake_type)| is_semi_structured(snowflake_type))
                .map(|(name, snowflake_type)| (name.clone(), snowflake_type.clone()))
                .collect(),
        );
        self.typed_relations
            .insert(qualifier.to_ascii_lowercase(), columns);
    }

    /// The declared type of any column reference, semi-structured or not.
    ///
    /// A qualified reference is decided by its own relation; a bare one only by a
    /// name every relation agrees on.
    pub(crate) fn column_type(&self, expr: &Expr) -> Option<SnowflakeType> {
        match expr {
            Expr::Identifier(ident) => self.typed.get(&ident.value.to_ascii_lowercase()).cloned(),
            Expr::CompoundIdentifier(parts) => {
                let name = parts.last()?.value.to_ascii_lowercase();
                let qualifier = parts
                    .len()
                    .checked_sub(2)
                    .and_then(|index| parts.get(index))
                    .map(|ident| ident.value.to_ascii_lowercase())?;
                self.typed_relations
                    .get(&qualifier)
                    .and_then(|columns| columns.get(&name))
                    .cloned()
            }
            Expr::Nested(inner) => self.column_type(inner),
            _ => None,
        }
    }

    /// The declared type of a column reference, when it is semi-structured.
    fn declared_type(&self, expr: &Expr) -> Option<SnowflakeType> {
        match expr {
            Expr::Identifier(ident) => self.lookup(None, &ident.value),
            // `q.c` (and `db.schema.t.c`, whose column is still last). A known
            // qualifier decides on its own: a same-named column of a sibling
            // relation must not answer for it.
            Expr::CompoundIdentifier(parts) => {
                let name = &parts.last()?.value;
                let qualifier = parts
                    .len()
                    .checked_sub(2)
                    .and_then(|index| parts.get(index))
                    .map(|ident| ident.value.as_str());
                self.lookup(qualifier, name)
            }
            Expr::Nested(inner) => self.declared_type(inner),
            _ => None,
        }
    }

    fn lookup(&self, qualifier: Option<&str>, name: &str) -> Option<SnowflakeType> {
        if let Some(qualifier) = qualifier
            && let Some(columns) = self.relations.get(&qualifier.to_ascii_lowercase())
        {
            return columns.get(&name.to_ascii_lowercase()).cloned();
        }
        self.semi_structured
            .get(&name.to_ascii_lowercase())
            .cloned()
    }
}

struct JsonVisitor<'a> {
    context: &'a JsonContext,
    /// Original text of each unnamed projection, so a rewritten expression keeps
    /// the column name Snowflake would have shown instead of the UDF's.
    names: ProjectionNamer,
    /// The first statement-level error, which stops the rewrite.
    error: Option<EmulatorError>,
}

impl VisitorMut for JsonVisitor<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        // `ORDER BY v` sorts by Snowflake's VARIANT order, which the sort key
        // encodes; the plain text order would put `[1]` before `{"k":1}` and
        // `10` before `2`.
        for ordering in query.order_by.iter_mut() {
            if let datafusion::sql::sqlparser::ast::OrderByKind::Expressions(expressions) =
                &mut ordering.kind
            {
                for expression in expressions {
                    if is_variant_expression(&expression.expr, self.context) {
                        expression.expr =
                            json_udf_expr("sf_json_sort_key", vec![expression.expr.clone()]);
                    }
                }
            }
        }
        self.names.leave(query.body.as_mut());
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        if let Some(error) = distinct_order_error(expr) {
            self.error = Some(error);
            return ControlFlow::Break(());
        }
        // A key argument has to be text, and the type is only visible before the
        // values are wrapped; live rejects a number or a semi-structured value
        // rather than coercing it (`002270`).
        if let Expr::Function(function) = expr
            && let Some(name) = function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .map(|ident| ident.value.clone())
        {
            if let Err(error) = check_key_argument_types(&name, function, self.context) {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
            if let Err(error) = check_flatten_depth(&name, function) {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
            if let Err(error) = check_date_variant_arguments(&name, function, self.context) {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        }
        // A window's or `WITHIN GROUP`'s ordering is the same VARIANT order as a
        // top-level `ORDER BY`, so it takes the same key.
        if let Expr::Function(function) = expr {
            apply_sort_key_to_orderings(function, self.context);
        }
        if let Some(rewritten) = rewrite_expr(expr, self.context) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

/// Wrap every variant expression in a function's own ordering clauses
/// (`OVER (ORDER BY …)` and `WITHIN GROUP (ORDER BY …)`) with the sort key.
fn apply_sort_key_to_orderings(
    function: &mut datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
) {
    use datafusion::sql::sqlparser::ast::WindowType;

    let wrap = |order_by: &mut Vec<datafusion::sql::sqlparser::ast::OrderByExpr>| {
        for ordering in order_by {
            if is_variant_expression(&ordering.expr, context) {
                ordering.expr = json_udf_expr("sf_json_sort_key", vec![ordering.expr.clone()]);
            }
        }
    };
    if let Some(WindowType::WindowSpec(spec)) = &mut function.over {
        wrap(&mut spec.order_by);
    }
    wrap(&mut function.within_group);
}

/// Rewrite every semi-structured access in `statement` in place.
///
/// Fails on the query shapes Snowflake rejects up front, so the caller can report
/// them instead of running a query that returns a different answer.
pub fn rewrite_statement(
    statement: &mut Statement,
    context: &JsonContext,
) -> Result<(), EmulatorError> {
    let mut visitor = JsonVisitor {
        context,
        names: ProjectionNamer::default(),
        error: None,
    };
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// `ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY y)` — with `y` different from
/// `x` — is a compile error in Snowflake: "[y] is not a valid order by
/// expression". Accepting it would quietly return an array whose deduplication
/// and ordering disagree, so it is rejected here, before planning. `LISTAGG`
/// states the same rule ("both must refer to the same column").
///
/// [docs: `functions/array_agg#usage-notes`, `functions/listagg#usage-notes`]
fn distinct_order_error(expr: &Expr) -> Option<EmulatorError> {
    let Expr::Function(function) = expr else {
        return None;
    };
    let name = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())?
        .value
        .to_ascii_lowercase();
    if name != "array_agg" && name != "listagg" {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment != Some(DuplicateTreatment::Distinct) {
        return None;
    }
    // Both spellings reach the planner: `WITHIN GROUP (ORDER BY …)` and the
    // inline `ARRAY_AGG(DISTINCT x ORDER BY …)`.
    let order_by = if function.within_group.is_empty() {
        list.clauses.iter().find_map(|clause| match clause {
            FunctionArgumentClause::OrderBy(order_by) => Some(order_by),
            _ => None,
        })
    } else {
        Some(&function.within_group)
    }?;
    let arguments: Vec<&Expr> = list
        .args
        .iter()
        .filter_map(|argument| match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect();
    for ordering in order_by {
        if arguments
            .iter()
            .any(|argument| same_expression(argument, &ordering.expr))
        {
            continue;
        }
        let rendered = ordering.expr.to_string();
        return Some(EmulatorError::Sql(format!(
            "{} with DISTINCT: [{rendered}] is not a valid order by expression; \
             the ordering must name the aggregated argument",
            name.to_uppercase()
        )));
    }
    None
}

/// `true` when both expressions name the same thing.
///
/// `ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY t.x)` is legal — the qualifier
/// does not change which column it is — while `a.x` and `b.x` are different
/// columns, so the comparison accepts an unqualified name against a qualified
/// one with the same final identifier and nothing weaker than that.
fn same_expression(argument: &Expr, ordering: &Expr) -> bool {
    if argument.to_string() == ordering.to_string() {
        return true;
    }
    // Only one side may be qualified: `x` and `t.x` name the same column, while
    // `a.x` and `b.x` name two different ones.
    match (argument, ordering) {
        (Expr::Identifier(argument), Expr::CompoundIdentifier(parts))
        | (Expr::CompoundIdentifier(parts), Expr::Identifier(argument)) => parts
            .last()
            .is_some_and(|part| part.value == argument.value),
        _ => false,
    }
}

fn rewrite_expr(expr: &Expr, context: &JsonContext) -> Option<Expr> {
    match expr {
        // `[1, 2]` / `ARRAY[1, 2]`: an ARRAY constant. DataFusion plans these as
        // `make_array(...)`, an Arrow `List`, while every array function here
        // and `FLATTEN` read the JSON-text representation.
        Expr::Array(array) => {
            let mut elements = array.elem.clone();
            for element in &mut elements {
                wrap_element(element, context);
            }
            Some(json_udf_expr("array_construct", elements))
        }
        // `{'a': 1}`: an OBJECT constant. DataFusion plans the dictionary as an
        // Arrow `Struct`, which has no Snowflake value and cannot be cast to
        // text; the constructor yields canonical JSON text under the OBJECT
        // wire type, the same path `OBJECT_CONSTRUCT` already takes.
        Expr::Dictionary(fields) => {
            let mut arguments = Vec::with_capacity(fields.len() * 2);
            for field in fields {
                arguments.push(string_literal(&field.key.value));
                let mut value = (*field.value).clone();
                wrap_element(&mut value, context);
                arguments.push(value);
            }
            Some(json_udf_expr("object_construct", arguments))
        }
        // Array functions that take semi-structured *elements* get those
        // arguments wrapped in `to_variant` when they are SQL-typed: a
        // `VARCHAR` becomes a JSON string, a number stays a number and
        // `PARSE_JSON('null')` stays a JSON null, so the function can parse the
        // element unambiguously.
        Expr::Function(function) => {
            let name = function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .map(|ident| ident.value.clone())?;
            // A `GREATEST`/`LEAST` call whose first non-NULL argument is
            // semi-structured compares JSON documents in Snowflake's VARIANT
            // order; SQL arguments are wrapped as JSON and the call moves to the
            // VARIANT UDF. When the first argument is SQL typed, later
            // semi-structured arguments are converted to that type instead, so
            // the first argument still determines the result type.
            if let Some(target) = super::conditional_udf::GreatestFunction::variant_of_udf(&name)
                && let Some(arguments) = super::ast_helpers::call_arguments(function)
                && arguments
                    .iter()
                    .any(|argument| semi_structured_type(argument, context).is_some())
            {
                let first_structured = arguments
                    .iter()
                    .find(|argument| !is_untyped_null(argument))
                    .and_then(|argument| semi_structured_type(argument, context));
                if first_structured.is_some() {
                    let wrapped = arguments
                        .into_iter()
                        .map(|argument| {
                            if semi_structured_type(&argument, context).is_some() {
                                argument
                            } else {
                                json_udf_expr("to_variant", vec![argument])
                            }
                        })
                        .collect();
                    return Some(json_udf_expr(target, wrapped));
                }
                let first_type = arguments
                    .iter()
                    .find(|argument| !is_untyped_null(argument))
                    .and_then(|argument| {
                        super::try_cast_rules::expression_type(
                            argument,
                            context,
                            TimestampTypeMapping::Ntz,
                        )
                    })?;
                if is_semi_structured(&first_type) {
                    let wrapped = arguments
                        .into_iter()
                        .map(|argument| {
                            if semi_structured_type(&argument, context).is_some() {
                                argument
                            } else {
                                json_udf_expr("to_variant", vec![argument])
                            }
                        })
                        .collect();
                    return Some(json_udf_expr(target, wrapped));
                }
                let mut converted = arguments;
                let mut changed = false;
                for argument in &mut converted {
                    if semi_structured_type(argument, context).is_some() {
                        match coerce_write_value_now(argument, &first_type, "GREATEST", context) {
                            Ok(Some(expression)) => {
                                *argument = expression;
                                changed = true;
                            }
                            Ok(None) => {}
                            Err(_) => return None,
                        }
                    }
                }
                if changed {
                    return Some(json_udf_expr(&name, converted));
                }
            }
            // `TO_VARCHAR(variant[, format])` / `TO_CHAR(variant)` is the
            // value's *text* form, which is what `variant::VARCHAR` gives: a
            // JSON string loses its quotes and a JSON null is SQL NULL. Without
            // this the string layer sees the stored document text and answers
            // `"a"` / `null`.
            let uppercase = name.to_ascii_uppercase();
            if matches!(uppercase.as_str(), "TO_VARCHAR" | "TO_CHAR" | "TO_TEXT")
                && let Some(rewritten) = text_of_variant_argument(function, context)
            {
                return Some(rewritten);
            }
            // `DATE(variant[, format])` converts the variant's *text*, unlike
            // `TO_DATE(variant)`: live answers `1970-01-01` for the JSON number
            // `1` and `100040 Date '…' is not recognized` for unreadable text,
            // which are the VARCHAR rules. Wrapping only the value argument
            // leaves an explicit format in place for the date/time layer.
            if uppercase == "DATE"
                && let Some(rewritten) = text_of_variant_argument(function, context)
            {
                return Some(rewritten);
            }
            // `TO_DATE(variant)` is the same conversion as `variant::DATE`: a
            // VARIANT holding a string "is a string conversion"
            // [docs: `functions/to_date`], which the cast functions already do.
            if let Some(rewritten) = date_of_variant_argument(function, context) {
                return Some(rewritten);
            }
            if uppercase == "HASH" {
                return hash_expr(function, context);
            }
            let elements = array_udf::element_args(&name)?;
            let mut function = function.clone();
            let args = match &mut function.args {
                FunctionArguments::List(list) => &mut list.args,
                _ => return None,
            };
            let mut changed = false;
            for (position, arg) in args.iter_mut().enumerate() {
                let wrap = match elements {
                    array_udf::ElementArgs::All => true,
                    array_udf::ElementArgs::Positions(positions) => positions.contains(&position),
                };
                if !wrap {
                    continue;
                }
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
                    continue;
                };
                if wrap_element(expr, context) {
                    changed = true;
                }
            }
            changed.then_some(Expr::Function(function))
        }
        Expr::JsonAccess { value, path } => {
            let segments = json_path_segments(path)?;
            json_access_expr((**value).clone(), segments)
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            // Snowflake only allows subscripting VARIANT values, so `a[0]` is
            // always semi-structured access here (structured ARRAY/OBJECT
            // types are out of scope).
            let segments = access_chain_segments(access_chain)?;
            json_access_expr((**root).clone(), segments)
        }
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            ..
        } if matches!(
            kind,
            CastKind::Cast | CastKind::DoubleColon | CastKind::TryCast | CastKind::SafeCast
        ) =>
        {
            // A `TRY_CAST` row that cannot be converted is NULL where the strict
            // cast raises [docs: `functions/try_cast`], so it becomes the
            // `sf_try_cast_*` spelling of the same conversion.
            let try_cast = matches!(kind, CastKind::TryCast | CastKind::SafeCast);
            // `CAST(x AS ARRAY)` / `x::ARRAY` is a documented way to validate a
            // semi-structured document, and `ARRAY` has no Arrow equivalent.
            // The assertion helpers keep the canonical text and raise on a
            // document of the wrong shape.
            if let Some(function) = container_cast_function(data_type) {
                if try_cast {
                    // A same-type ARRAY/OBJECT TRY_CAST is an identity; live
                    // refuses every other source, which `try_cast_rules` has
                    // already rejected before this pass.
                    if let Some(target) = cast_to_semi_structured_type(data_type)
                        && semi_structured_type(inner, context) == Some(target)
                    {
                        return Some((**inner).clone());
                    }
                    return None;
                }
                return Some(json_udf_expr(function, vec![(**inner).clone()]));
            }
            if is_variant_cast(data_type) {
                // `CAST(x AS VARIANT)` / `x::VARIANT` is the `::` spelling of
                // TO_VARIANT: the value is *wrapped* as a VARIANT, never parsed
                // [docs: `sql-reference/data-types-semistructured`]. A SQL value
                // is wrapped as its JSON counterpart (a string stays a string, a
                // number a number); a variant operand already holds canonical
                // JSON text, so the cast is an identity and costs nothing.
                if is_variant_expression(inner, context) {
                    return Some((**inner).clone());
                }
                return Some(json_udf_expr("to_variant", vec![(**inner).clone()]));
            }
            // A text-to-`DATE` cast reads `DATE_INPUT_FORMAT`'s AUTO grammar
            // (`TO_DATE`), where Arrow's string-to-date cast accepts four-digit
            // components only. A variant operand keeps the JSON cast below: the
            // JSON layer has its own reading of a JSON number.
            if matches!(data_type, SqlDataType::Date)
                && !is_variant_expression(inner, context)
                && (is_text_literal(inner)
                    || matches!(context.column_type(inner), Some(SnowflakeType::Text { .. })))
            {
                let function = if try_cast { "TRY_TO_DATE" } else { "TO_DATE" };
                return Some(to_date_write((**inner).clone(), function));
            }
            if !is_variant_expression(inner, context) {
                return None;
            }
            if is_text_cast(data_type) {
                return Some(json_udf_expr("sf_json_text", vec![(**inner).clone()]));
            }
            // A JSON string variant keeps its quotes, so extract the text value
            // first for the targets that need plain text; the scalar casts take
            // the *variant* instead, because only then can they tell a JSON
            // string from a number or a container and report the document text
            // the way live does (`Failed to cast variant value "abc" …`).
            let text = json_udf_expr("sf_json_text", vec![(**inner).clone()]);
            // A `TIMESTAMP_TZ`/`TIMESTAMP_LTZ` value carries the offset it was
            // written with, which `dt_rewrite` keeps in `TO_TIMESTAMP_TZ` and the
            // timezone layer reads back as a hidden column.
            if let Some(function) = offset_timestamp_function(data_type) {
                if try_cast {
                    return None;
                }
                return Some(json_udf_expr(function, vec![text]));
            }
            // Bare Snowflake type names map to dedicated functions: DataFusion
            // does not know `NUMBER`, and distinct function names also keep
            // projections of the same expression uniquely named.
            if let Some(expression) = decimal_cast_expr(data_type, inner, try_cast) {
                return Some(expression);
            }
            // Snowflake's integer family is `NUMBER(38,0)`, so a variant cast
            // keeps the full 38-digit range and half-away-from-zero rounding
            // through the same decimal conversion as `::NUMBER(38,0)`.
            if is_integer_cast_target(data_type) {
                return Some(json_udf_expr(
                    if try_cast {
                        "sf_try_cast_decimal"
                    } else {
                        "sf_cast_decimal"
                    },
                    vec![
                        (**inner).clone(),
                        int_literal(crate::model::types::MAX_PRECISION as i64),
                        int_literal(0),
                    ],
                ));
            }
            if let Some(function) = variant_cast_function(data_type, try_cast) {
                return Some(json_udf_expr(function, vec![(**inner).clone()]));
            }
            if try_cast {
                return None;
            }
            let data_type = variant_cast_target(data_type)?;
            Some(Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(text),
                data_type,
                format: None,
                array: false,
            })
        }
        Expr::BinaryOp { left, op, right } => match op {
            // Equality is type-sensitive in Snowflake: the SQL operand is
            // represented as JSON, so `v:a = 'x'` matches a JSON string while
            // `v:a = '1'` does not match the JSON number 1.
            BinaryOperator::Eq | BinaryOperator::NotEq => {
                let (left_variant, right_variant) = (
                    is_variant_expression(left, context),
                    is_variant_expression(right, context),
                );
                if left_variant == right_variant {
                    return None;
                }
                let (variant_side, other) = if left_variant {
                    (left, right)
                } else {
                    (right, left)
                };
                let comparison = json_udf_expr(
                    "sf_json_eq",
                    vec![(**variant_side).clone(), (**other).clone()],
                );
                if matches!(op, BinaryOperator::NotEq) {
                    return Some(Expr::UnaryOp {
                        op: UnaryOperator::Not,
                        expr: Box::new(comparison),
                    });
                }
                Some(comparison)
            }
            // Ordering keeps the numeric coercion, but a plain string literal is
            // compared as a JSON string rather than as bare text.
            BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq => {
                let left_variant = is_variant_expression(left, context);
                let right_variant = is_variant_expression(right, context);
                if !left_variant && !right_variant {
                    return None;
                }
                // Ordering is Snowflake's VARIANT order: type rank first
                // (`BOOLEAN < NUMBER < VARCHAR < OBJECT < ARRAY < NULL`), then
                // the value — numbers numerically, strings by code point. The
                // sort key encodes exactly that, and a plain SQL operand is
                // represented as JSON first so it lands in its own rank.
                let key = |expr: &Expr, variant: bool| {
                    let document = if variant {
                        expr.clone()
                    } else {
                        json_udf_expr("to_variant", vec![expr.clone()])
                    };
                    json_udf_expr("sf_json_sort_key", vec![document])
                };
                Some(Expr::BinaryOp {
                    left: Box::new(key(left, left_variant)),
                    op: op.clone(),
                    right: Box::new(key(right, right_variant)),
                })
            }
            // `v || 'b'` concatenates the value's *text* form, not its JSON
            // encoding: a JSON string loses its quotes, a JSON null makes the
            // whole concatenation NULL (live: `PARSE_JSON('"a"') || 'b'` is
            // `ab`, `PARSE_JSON('null') || 'b'` is NULL).
            BinaryOperator::StringConcat => {
                let left_variant = is_variant_expression(left, context);
                let right_variant = is_variant_expression(right, context);
                if !left_variant && !right_variant {
                    return None;
                }
                let text = |expr: &Expr, variant: bool| {
                    if variant {
                        json_udf_expr("sf_json_text", vec![expr.clone()])
                    } else {
                        expr.clone()
                    }
                };
                Some(Expr::BinaryOp {
                    left: Box::new(text(left, left_variant)),
                    op: op.clone(),
                    right: Box::new(text(right, right_variant)),
                })
            }
            // Arithmetic reads a VARIANT value as a number: live answers
            // `PARSE_JSON('1') + 1` with FLOAT 2.
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => {
                let left_variant = is_variant_expression(left, context);
                let right_variant = is_variant_expression(right, context);
                if !left_variant && !right_variant {
                    return None;
                }
                let numeric = |expr: &Expr, variant: bool| {
                    if variant {
                        json_udf_expr("sf_cast_double", vec![expr.clone()])
                    } else {
                        expr.clone()
                    }
                };
                Some(Expr::BinaryOp {
                    left: Box::new(numeric(left, left_variant)),
                    op: op.clone(),
                    right: Box::new(numeric(right, right_variant)),
                })
            }
            _ => None,
        },
        // `v:a IN ('x', 'y')` compares each element as JSON.
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            if !is_variant_expression(expr, context) || list.is_empty() {
                return None;
            }
            let mut combined: Option<Expr> = None;
            for item in list {
                let equality = json_udf_expr("sf_json_eq", vec![(**expr).clone(), item.clone()]);
                let term = if *negated {
                    Expr::UnaryOp {
                        op: UnaryOperator::Not,
                        expr: Box::new(equality),
                    }
                } else {
                    equality
                };
                combined = Some(match combined {
                    None => term,
                    Some(previous) => Expr::BinaryOp {
                        left: Box::new(previous),
                        op: if *negated {
                            BinaryOperator::And
                        } else {
                            BinaryOperator::Or
                        },
                        right: Box::new(term),
                    },
                });
            }
            combined
        }
        // `v:a LIKE 'x%'` matches the string value, not the JSON text.
        Expr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            if *any || !is_variant_expression(expr, context) {
                return None;
            }
            Some(Expr::Like {
                negated: *negated,
                any: false,
                expr: Box::new(json_udf_expr("sf_json_text", vec![(**expr).clone()])),
                pattern: pattern.clone(),
                escape_char: escape_char.clone(),
            })
        }
        Expr::ILike {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            if *any || !is_variant_expression(expr, context) {
                return None;
            }
            Some(Expr::ILike {
                negated: *negated,
                any: false,
                expr: Box::new(json_udf_expr("sf_json_text", vec![(**expr).clone()])),
                pattern: pattern.clone(),
                escape_char: escape_char.clone(),
            })
        }
        _ => None,
    }
}

/// Precision and scale of a numeric cast target, in either the `Custom` form the
/// Snowflake dialect produces (`NUMBER(10,2)`) or the `Numeric` form
/// `engine::num_rewrite` normalises it to. `None` means "not a numeric type";
/// the inner options are "argument absent".
fn numeric_type_parts(data_type: &SqlDataType) -> Option<(Option<u64>, Option<u64>)> {
    match data_type {
        SqlDataType::Custom(name, arguments) => {
            let canonical = name.to_string().to_uppercase();
            if !matches!(canonical.as_str(), "NUMBER" | "DECIMAL" | "NUMERIC") {
                return None;
            }
            let precision = arguments.first().and_then(|value| value.parse().ok());
            let scale = arguments.get(1).and_then(|value| value.parse().ok());
            Some((precision, scale))
        }
        SqlDataType::Numeric(info) | SqlDataType::Decimal(info) | SqlDataType::Dec(info) => {
            match info {
                ExactNumberInfo::None => Some((None, None)),
                ExactNumberInfo::Precision(precision) => Some((Some(*precision), None)),
                ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                    Some((Some(*precision), u64::try_from(*scale).ok()))
                }
            }
        }
        _ => None,
    }
}

/// `NUMBER(p,s)` with an explicit scale keeps exact precision through
/// `sf_cast_decimal`, whose return type is derived from the literal arguments.
/// The value argument is the variant itself: the conversion reads the document.
fn decimal_cast_expr(data_type: &SqlDataType, value: &Expr, try_cast: bool) -> Option<Expr> {
    let (precision, scale) = numeric_type_parts(data_type)?;
    if precision.is_none() && scale.is_none() {
        return None;
    }
    let precision = precision.unwrap_or(crate::model::types::MAX_PRECISION as u64);
    let scale = scale.unwrap_or(0);
    Some(json_udf_expr(
        if try_cast {
            "sf_try_cast_decimal"
        } else {
            "sf_cast_decimal"
        },
        vec![
            value.clone(),
            int_literal(precision as i64),
            int_literal(scale as i64),
        ],
    ))
}

fn int_literal(value: i64) -> Expr {
    Expr::Value(Value::Number(value.to_string(), false).into())
}

/// The `TO_TIMESTAMP_TZ`/`TO_TIMESTAMP_LTZ` call a variant cast to an
/// offset-bearing timestamp becomes.
///
/// The conversion cannot be a plain function of the text: the offset the value
/// was written with has to survive into the hidden column, and `dt_rewrite` keeps
/// it by rewriting these calls (whose offset the timezone layer then reads).
fn offset_timestamp_function(data_type: &SqlDataType) -> Option<&'static str> {
    let SqlDataType::Custom(name, arguments) = data_type else {
        return None;
    };
    if !arguments.is_empty() {
        return None;
    }
    match name.to_string().to_uppercase().as_str() {
        "TIMESTAMP_TZ" => Some("to_timestamp_tz"),
        "TIMESTAMP_LTZ" => Some("to_timestamp_ltz"),
        _ => None,
    }
}

/// True for a cast target in Snowflake's integer family (`NUMBER(38,0)`).
fn is_integer_cast_target(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::Custom(name, _) => matches!(
            name.to_string().to_uppercase().as_str(),
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT"
        ),
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::BigInt(_)
        | SqlDataType::MediumInt(_) => true,
        _ => false,
    }
}

/// Dedicated function for a Snowflake cast target that DataFusion cannot plan.
fn variant_cast_function(data_type: &SqlDataType, try_cast: bool) -> Option<&'static str> {
    let (strict, lenient) = variant_cast_functions(data_type)?;
    Some(if try_cast { lenient } else { strict })
}

/// The strict and `TRY_` spellings of a variant cast target's conversion.
fn variant_cast_functions(data_type: &SqlDataType) -> Option<(&'static str, &'static str)> {
    const NUMBER: (&str, &str) = ("sf_cast_number", "sf_try_cast_number");
    const DOUBLE: (&str, &str) = ("sf_cast_double", "sf_try_cast_double");
    const INTEGER: (&str, &str) = ("sf_cast_integer", "sf_try_cast_integer");
    const BOOLEAN: (&str, &str) = ("sf_cast_boolean", "sf_try_cast_boolean");
    const DATE: (&str, &str) = ("sf_cast_date", "sf_try_cast_date");
    const TIME: (&str, &str) = ("sf_cast_time", "sf_try_cast_time");
    const TIMESTAMP: (&str, &str) = ("sf_cast_timestamp", "sf_try_cast_timestamp");
    // Bare `NUMBER` (no arguments) is a dedicated function; with arguments it
    // is handled by `decimal_cast_expr`. Accept both the `Custom` form and the
    // `Numeric` form that `num_rewrite` normalises to.
    if let Some((precision, scale)) = numeric_type_parts(data_type) {
        return (precision.is_none() && scale.is_none()).then_some(NUMBER);
    }
    match data_type {
        SqlDataType::Custom(name, arguments) => match name.to_string().to_uppercase().as_str() {
            "NUMBER" | "DECIMAL" | "NUMERIC" if arguments.is_empty() => Some(NUMBER),
            "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL" => Some(DOUBLE),
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => Some(INTEGER),
            "BOOLEAN" => Some(BOOLEAN),
            "DATE" => Some(DATE),
            "TIME" => Some(TIME),
            "TIMESTAMP" | "TIMESTAMP_NTZ" | "DATETIME" => Some(TIMESTAMP),
            _ => None,
        },
        SqlDataType::Double(_) | SqlDataType::DoublePrecision | SqlDataType::Float(_) => {
            Some(DOUBLE)
        }
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::BigInt(_)
        | SqlDataType::MediumInt(_) => Some(INTEGER),
        SqlDataType::Boolean | SqlDataType::Bool => Some(BOOLEAN),
        SqlDataType::Date => Some(DATE),
        SqlDataType::Time(..) => Some(TIME),
        SqlDataType::Timestamp(..) | SqlDataType::TimestampNtz(_) => Some(TIMESTAMP),
        _ => None,
    }
}

/// Translate a Snowflake cast target into a type DataFusion can plan.
fn variant_cast_target(data_type: &SqlDataType) -> Option<SqlDataType> {
    use datafusion::sql::sqlparser::ast::ExactNumberInfo;
    match data_type {
        SqlDataType::Custom(name, arguments) => {
            let canonical = name.to_string().to_uppercase();
            match canonical.as_str() {
                "NUMBER" | "DECIMAL" | "NUMERIC" => {
                    let precision = arguments
                        .first()
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(crate::model::types::MAX_PRECISION as u64);
                    let scale = arguments
                        .get(1)
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(0);
                    Some(SqlDataType::Decimal(ExactNumberInfo::PrecisionAndScale(
                        precision,
                        scale as i64,
                    )))
                }
                "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL" => {
                    Some(SqlDataType::Double(ExactNumberInfo::None))
                }
                "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
                    Some(SqlDataType::BigInt(None))
                }
                "BOOLEAN" => Some(SqlDataType::Boolean),
                _ => None,
            }
        }
        SqlDataType::Boolean | SqlDataType::Bool => Some(SqlDataType::Boolean),
        SqlDataType::Double(_) | SqlDataType::DoublePrecision | SqlDataType::Float(_) => {
            Some(SqlDataType::Double(ExactNumberInfo::None))
        }
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::BigInt(_)
        | SqlDataType::MediumInt(_) => Some(SqlDataType::BigInt(None)),
        SqlDataType::Decimal(_) | SqlDataType::Numeric(_) | SqlDataType::Dec(_) => {
            Some(data_type.clone())
        }
        SqlDataType::Date => Some(SqlDataType::Date),
        SqlDataType::Timestamp(..) | SqlDataType::TimestampNtz(_) => Some(data_type.clone()),
        _ => None,
    }
}

/// The assertion function for a cast to a semi-structured container type.
///
/// `ARRAY` without an element type and `OBJECT` have no Arrow target, and the
/// cast is a shape check rather than a conversion.
fn container_cast_function(data_type: &SqlDataType) -> Option<&'static str> {
    match data_type {
        SqlDataType::Array(datafusion::sql::sqlparser::ast::ArrayElemTypeDef::None) => {
            Some("sf_json_array")
        }
        SqlDataType::Custom(name, arguments) if arguments.is_empty() => {
            match name.to_string().to_uppercase().as_str() {
                "ARRAY" => Some("sf_json_array"),
                "OBJECT" => Some("sf_json_object"),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `true` for a cast target that names the VARIANT type: sqlparser knows neither
/// `VARIANT` (a custom type) nor `JSON` as a semi-structured type, and
/// DataFusion rejects both (`Unsupported SQL type VARIANT`).
fn is_variant_cast(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::JSON => true,
        SqlDataType::Custom(name, arguments) if arguments.is_empty() => {
            matches!(name.to_string().to_uppercase().as_str(), "VARIANT" | "JSON")
        }
        _ => false,
    }
}

fn is_text_cast(data_type: &SqlDataType) -> bool {
    matches!(
        data_type,
        SqlDataType::Varchar(_)
            | SqlDataType::CharVarying(_)
            | SqlDataType::CharacterVarying(_)
            | SqlDataType::Nvarchar(_)
            | SqlDataType::Char(_)
            | SqlDataType::Character(_)
            | SqlDataType::String(_)
            | SqlDataType::Text
    )
}

/// The variant argument as its text: `TO_VARCHAR(variant[, format])`,
/// `TO_CHAR(variant)` and `DATE(variant[, format])` all become the same call
/// over `sf_json_text(variant)`.
///
/// A format model is kept in place: only the value argument becomes text.
fn text_of_variant_argument(
    function: &datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
) -> Option<Expr> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = list.args.first()? else {
        return None;
    };
    if !is_variant_expression(value, context) {
        return None;
    }
    let mut rewritten = function.clone();
    let FunctionArguments::List(list) = &mut rewritten.args else {
        return None;
    };
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = &mut list.args[0] else {
        return None;
    };
    *value = json_udf_expr("sf_json_text", vec![value.clone()]);
    Some(Expr::Function(rewritten))
}

/// `TO_DATE(variant)` → the variant cast to `DATE`, which is the same
/// conversion as `variant::DATE`.
///
/// `functions/to_date` lists the format only on the string spelling, and live
/// agrees at compile time: `TO_DATE(variant, format)` is `000939 too many
/// arguments … expected 1, got 2`. `DATE(variant[, format])` is the other
/// spelling and converts the variant's text instead (handled above);
/// `TRY_TO_DATE(variant)` is refused by [`check_date_variant_arguments`].
fn date_of_variant_argument(
    function: &datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
) -> Option<Expr> {
    let name = function.name.0.last()?.as_ident()?;
    if !name.value.eq_ignore_ascii_case("TO_DATE") {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(value))] = list.args.as_slice() else {
        return None;
    };
    if !is_variant_expression(value, context) {
        return None;
    }
    Some(json_udf_expr("sf_cast_date", vec![value.clone()]))
}

/// The compile-time rules for a VARIANT argument to the date spellings.
///
/// Live (10.44.101) separates the three names:
///
/// * `TO_DATE(variant)` takes one argument; a format is `000939 (22023) too
///   many arguments for function […] expected 1, got 2` (a third argument is
///   reported against the two-argument maximum).
/// * `TRY_TO_DATE` is backed by `TRY_CAST`, which rejects every VARIANT source
///   with `001065 Function TRY_CAST cannot be used with arguments of types
///   VARIANT and DATE`; casting the variant to `VARCHAR` first is accepted.
/// * `DATE(variant[, format])` is the text spelling and is left to the rewrite.
fn check_date_variant_arguments(
    name: &str,
    function: &datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
) -> Result<(), EmulatorError> {
    let uppercase = name.to_ascii_uppercase();
    if !matches!(uppercase.as_str(), "TO_DATE" | "DATE" | "TRY_TO_DATE") {
        return Ok(());
    }
    let FunctionArguments::List(list) = &function.args else {
        return Ok(());
    };
    let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(value))) = list.args.first() else {
        return Ok(());
    };
    if !is_variant_expression(value, context) {
        return Ok(());
    }
    let count = list.args.len();
    let too_many = |expected: usize| EmulatorError::Compile {
        code: "000939",
        sql_state: "22023",
        message: format!(
            "too many arguments for function [{}] expected {expected}, got {count}",
            function
        ),
    };
    match uppercase.as_str() {
        "TO_DATE" => match count {
            1 => Ok(()),
            2 => Err(too_many(1)),
            _ => Err(too_many(2)),
        },
        "DATE" => {
            if count > 2 {
                Err(too_many(2))
            } else {
                Ok(())
            }
        }
        "TRY_TO_DATE" => {
            if count > 2 {
                Err(too_many(2))
            } else {
                Err(EmulatorError::UnsupportedTryCast {
                    from: "VARIANT".to_string(),
                    to: "DATE".to_string(),
                })
            }
        }
        _ => Ok(()),
    }
}

/// `OBJECT_CONSTRUCT`'s key arguments must be `VARCHAR`.
///
/// Live answers `002270 (22000) Function OBJECT_CONSTRUCT does not support
/// NUMBER(1,0) argument type for keys` (and the same for VARIANT) instead of
/// coercing, so the keys are checked before the values are wrapped.
fn check_key_argument_types(
    name: &str,
    function: &datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
) -> Result<(), EmulatorError> {
    if !name.eq_ignore_ascii_case("object_construct")
        && !name.eq_ignore_ascii_case("object_construct_keep_null")
    {
        return Ok(());
    }
    let FunctionArguments::List(list) = &function.args else {
        return Ok(());
    };
    for (position, argument) in list.args.iter().enumerate() {
        // Key, value, key, value …
        if position % 2 == 1 {
            continue;
        }
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = argument else {
            continue;
        };
        let Some(label) = non_text_key_label(expr, context) else {
            continue;
        };
        return Err(EmulatorError::InvalidKeyType {
            function: name.to_uppercase(),
            data_type: label,
        });
    }
    Ok(())
}

/// `ARRAY_FLATTEN(arr, depth)`: the depth is an emulator-only legacy argument
/// and must be a literal integer between 1 and 10. A column, computed
/// expression, NULL or out-of-range value is refused before planning rather
/// than clamped or read per row.
fn check_flatten_depth(
    name: &str,
    function: &datafusion::sql::sqlparser::ast::Function,
) -> Result<(), EmulatorError> {
    if !name.eq_ignore_ascii_case("array_flatten") {
        return Ok(());
    }
    let FunctionArguments::List(list) = &function.args else {
        return Ok(());
    };
    if list.args.len() < 2 {
        return Ok(());
    }
    if list.args.len() > 2 {
        return Err(EmulatorError::Sql(
            "ARRAY_FLATTEN takes an array, and optionally a constant depth".to_string(),
        ));
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(depth)) = &list.args[1] else {
        return Err(flatten_depth_constant_error());
    };
    let depth = flatten_depth_literal(depth)?;
    if !(1..=10).contains(&depth) {
        return Err(EmulatorError::Sql(format!(
            "ARRAY_FLATTEN depth must be between 1 and 10, got {depth}"
        )));
    }
    Ok(())
}

fn flatten_depth_literal(expr: &Expr) -> Result<i64, EmulatorError> {
    match expr {
        Expr::Nested(inner) => flatten_depth_literal(inner),
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => text
                .parse::<i64>()
                .map_err(|_| flatten_depth_constant_error()),
            _ => Err(flatten_depth_constant_error()),
        },
        Expr::UnaryOp { op, expr } if matches!(op, UnaryOperator::Minus | UnaryOperator::Plus) => {
            let value = flatten_depth_literal(expr)?;
            match op {
                UnaryOperator::Minus => Ok(-value),
                _ => Ok(value),
            }
        }
        _ => Err(flatten_depth_constant_error()),
    }
}

fn flatten_depth_constant_error() -> EmulatorError {
    EmulatorError::Sql("ARRAY_FLATTEN depth must be a constant between 1 and 10".to_string())
}

/// The type label of a key argument that cannot be a `VARCHAR`.
fn non_text_key_label(expr: &Expr, context: &JsonContext) -> Option<String> {
    match expr {
        Expr::Nested(inner) => non_text_key_label(inner, context),
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => Some(super::bool_rewrite::number_label(text)),
            Value::Boolean(_) => Some("BOOLEAN".to_string()),
            _ => None,
        },
        // A semi-structured value is not a key, whatever it holds.
        other if is_variant_expression(other, context) => Some("VARIANT".to_string()),
        Expr::Cast { data_type, .. } => match data_type {
            datafusion::sql::sqlparser::ast::DataType::Custom(name, _)
                if name.0.last().is_some_and(|part| {
                    part.as_ident().is_some_and(|ident| {
                        ident.value.eq_ignore_ascii_case("NUMBER")
                            || ident.value.eq_ignore_ascii_case("DECIMAL")
                            || ident.value.eq_ignore_ascii_case("NUMERIC")
                            || ident.value.eq_ignore_ascii_case("INTEGER")
                            || ident.value.eq_ignore_ascii_case("INT")
                    })
                }) =>
            {
                Some("NUMBER".to_string())
            }
            _ => None,
        },
        _ => None,
    }
}

fn is_variant_expression(expr: &Expr, context: &JsonContext) -> bool {
    semi_structured_type(expr, context).is_some()
}

/// The declared type of an expression that produces a semi-structured value.
///
/// A path read is always `VARIANT`, whatever the document holds (`functions/get`:
/// "the VARIANT values are not strings"), while a constructor or a column keeps
/// its own declared type — which is what the write-path coercion below reads
/// before it rejects an `OBJECT` for a `VARCHAR` column.
///
/// A `CAST(x AS <SQL type>)` is no longer semi-structured: the cast converted it.
pub(crate) fn semi_structured_type(expr: &Expr, context: &JsonContext) -> Option<SnowflakeType> {
    match expr {
        Expr::Nested(inner) => semi_structured_type(inner, context),
        Expr::JsonAccess { .. } | Expr::CompoundFieldAccess { .. } => Some(SnowflakeType::Variant),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            data_type,
            ..
        } => cast_to_semi_structured_type(data_type),
        Expr::Function(function) => function
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .and_then(|ident| {
                json_udf::function_type(&ident.value)
                    .or_else(|| array_udf::function_type(&ident.value))
                    .or_else(|| super::conditional_udf::function_type(&ident.value))
            })
            .filter(is_semi_structured),
        _ => context.declared_type(expr),
    }
}

/// `OBJECT`/`ARRAY`/`VARIANT` as a cast *target*, spelled the way sqlparser sees
/// it: `VARIANT` is a custom type because sqlparser does not know it.
fn cast_to_semi_structured_type(data_type: &SqlDataType) -> Option<SnowflakeType> {
    match data_type {
        SqlDataType::Array(datafusion::sql::sqlparser::ast::ArrayElemTypeDef::None) => {
            Some(SnowflakeType::Array)
        }
        SqlDataType::Custom(name, arguments) if arguments.is_empty() => {
            match name.to_string().to_uppercase().as_str() {
                "VARIANT" | "JSON" => Some(SnowflakeType::Variant),
                "OBJECT" => Some(SnowflakeType::Object),
                "ARRAY" => Some(SnowflakeType::Array),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The value a write stores in a declared column for a semi-structured source.
///
/// `sql-reference/data-type-conversion` lists VARIANT as coercible to
/// `BOOLEAN`, `DATE`, `FLOAT`, `NUMBER`, `TIME`, `TIMESTAMP` and `VARCHAR` (and to
/// `OBJECT`/`ARRAY`), each through the `TO_*` function the corresponding `::` cast
/// calls — so the node this returns is the cast itself and the visitor above
/// turns it into `sf_json_text` plus the type's conversion. `OBJECT` and `ARRAY`
/// are *not* coercible to a SQL type, and VARIANT is not coercible to `BINARY`:
/// live answers `002023 (22000) Expression type does not match column data type`
/// rather than converting.
///
/// `TIMESTAMP_LTZ`/`TIMESTAMP_TZ` targets are left to the offset plumbing, which
/// reads the offset off the expression before this pass can produce one.
pub(crate) fn coerce_write_value(
    expr: &Expr,
    target: &SnowflakeType,
    column: &str,
    context: &JsonContext,
) -> Result<Option<Expr>, EmulatorError> {
    // A semi-structured target has its own rule: the value is stored canonical,
    // which `rewrite_insert_variant`/`rewrite_update_variant` already apply.
    if is_semi_structured(target) {
        return Ok(None);
    }
    // The offset-bearing timestamps have to reach the timezone layer as the
    // `TO_TIMESTAMP_TZ`/`TO_TIMESTAMP_LTZ` call it splits into instant + offset,
    // and that pass runs before the JSON one would rewrite a cast into this
    // shape. A cast the user wrote is converted here for the same reason.
    if let Some(converted) = offset_timestamp_value(expr, context) {
        return Ok(Some(converted));
    }
    // A written text value reaches a fixed-point column through Arrow's
    // string-to-decimal cast unless it is converted here, and that cast is not
    // Snowflake's grammar: it rejects `'0e-10'` (zero to Snowflake whatever the
    // exponent) and truncates where Snowflake rounds half away from zero. The
    // cast rewrite makes the same conversion for a literal; the write path can
    // make it for a text column too, because it still knows the column's type.
    if let Some(converted) = fixed_point_text_write(expr, target) {
        return Ok(Some(converted));
    }
    if let Some((precision, scale)) = fixed_point_write_spec(target)
        && matches!(context.column_type(expr), Some(SnowflakeType::Text { .. }))
    {
        return Ok(Some(to_number_write(expr.clone(), precision, scale)));
    }
    // A written date text reaches a `DATE` column through Arrow's
    // string-to-date cast unless it is converted here, and that cast accepts
    // `%Y-%m-%d` only: Snowflake's AUTO grammar reads `'1-01-01'` as
    // `0001-01-01`, the way `TO_DATE` does.
    if let Some(converted) = date_text_write(expr, target) {
        return Ok(Some(converted));
    }
    if matches!(target, SnowflakeType::Date)
        && matches!(context.column_type(expr), Some(SnowflakeType::Text { .. }))
    {
        return Ok(Some(to_date_write(expr.clone(), "TO_DATE")));
    }
    let Some(source) = semi_structured_type(expr, context) else {
        return Ok(None);
    };
    if let Some(function) = offset_timestamp_target(target) {
        return Ok(Some(timestamp_call(function, expr)));
    }
    let unconvertible = || EmulatorError::Compile {
        code: "002023",
        sql_state: "22000",
        message: format!(
            "Expression type does not match column data type, expecting {} but got {} for column {}",
            target.sql_type(),
            source.sql_type(),
            column.to_uppercase()
        ),
    };
    if source != SnowflakeType::Variant {
        return Err(unconvertible());
    }
    let Some(data_type) = write_cast_type(target) else {
        return Err(unconvertible());
    };
    Ok(Some(Expr::Cast {
        kind: CastKind::DoubleColon,
        expr: Box::new(expr.clone()),
        data_type,
        format: None,
        array: false,
    }))
}

/// [`coerce_write_value`] with the conversion already applied.
///
/// A merge splices its values into a generated query as *text*, so a bare
/// `CAST(…)` would have to be recognised again by the JSON pass on the far side —
/// and the source relation it names is a wildcard projection by then, whose
/// column types are not visible. Doing the conversion here keeps the source type
/// that is still in hand.
pub(crate) fn coerce_write_value_now(
    expr: &Expr,
    target: &SnowflakeType,
    column: &str,
    context: &JsonContext,
) -> Result<Option<Expr>, EmulatorError> {
    let Some(written) = coerce_write_value(expr, target, column, context)? else {
        return Ok(None);
    };
    // The offset-bearing timestamps are already produced as calls.
    Ok(Some(rewrite_expr(&written, context).unwrap_or(written)))
}

/// `TO_TIMESTAMP_TZ`/`TO_TIMESTAMP_LTZ` over the value's text, which is how the
/// timezone layer receives an instant together with the offset it was written
/// with.
fn timestamp_call(function: &str, expr: &Expr) -> Expr {
    json_udf_expr(
        function,
        vec![json_udf_expr("sf_json_text", vec![expr.clone()])],
    )
}

/// The function a declared type needs when its value carries an offset.
fn offset_timestamp_target(target: &SnowflakeType) -> Option<&'static str> {
    match target {
        SnowflakeType::TimestampLtz { .. } => Some("to_timestamp_ltz"),
        SnowflakeType::TimestampTz { .. } => Some("to_timestamp_tz"),
        _ => None,
    }
}

/// A cast of a semi-structured value to an offset-bearing timestamp, rewritten
/// into the call the timezone layer understands.
fn offset_timestamp_value(expr: &Expr, context: &JsonContext) -> Option<Expr> {
    let Expr::Cast {
        kind: CastKind::Cast | CastKind::DoubleColon,
        expr: inner,
        data_type,
        ..
    } = expr
    else {
        return None;
    };
    let function = offset_timestamp_function(data_type)?;
    semi_structured_type(inner, context)?;
    Some(timestamp_call(function, inner))
}

/// The `(precision, scale)` a written value has to arrive at, for the two
/// fixed-point types Snowflake has.
fn fixed_point_write_spec(target: &SnowflakeType) -> Option<(u8, u8)> {
    match target {
        SnowflakeType::Integer => Some((crate::model::types::MAX_PRECISION, 0)),
        SnowflakeType::Number { precision, scale } => Some((*precision, *scale)),
        _ => None,
    }
}

/// A text literal written to a fixed-point column, converted by Snowflake's own
/// grammar rather than by Arrow's cast.
///
/// This is the `TO_NUMBER` call `num_rewrite` builds for `'1e3'::NUMBER(10,2)`
/// (`num_rewrite::string_cast_spec`), which is `parse_decimal_outcome`:
/// surrounding whitespace trimmed, a missing mantissa or exponent read as 0, and
/// half-away-from-zero rounding into the target scale.
///
/// A `VALUES` row cannot read a column, so this is all the conversion that form
/// needs, and it costs no resolved source context.
pub(crate) fn fixed_point_text_write(expr: &Expr, target: &SnowflakeType) -> Option<Expr> {
    let (precision, scale) = fixed_point_write_spec(target)?;
    if !is_text_literal(expr) {
        return None;
    }
    Some(to_number_write(expr.clone(), precision, scale))
}

/// A text literal written to a `DATE` column, converted by `DATE_INPUT_FORMAT`'s
/// AUTO grammar rather than Arrow's cast.
///
/// The conversion is `TO_DATE`, which the date/time rewrite turns into
/// `sf_dt_to_date`; a `VALUES` row cannot read a column, so this is all the
/// conversion that form needs.
pub(crate) fn date_text_write(expr: &Expr, target: &SnowflakeType) -> Option<Expr> {
    if !matches!(target, SnowflakeType::Date) || !is_text_literal(expr) {
        return None;
    }
    Some(to_date_write(expr.clone(), "TO_DATE"))
}

fn to_date_write(value: Expr, function: &str) -> Expr {
    json_udf_expr(function, vec![value])
}

fn is_text_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_text_literal(inner),
        Expr::Value(value) => matches!(
            value.value,
            Value::SingleQuotedString(_) | Value::DollarQuotedString(_)
        ),
        _ => false,
    }
}

fn to_number_write(value: Expr, precision: u8, scale: u8) -> Expr {
    let number = |value: u8| Expr::Value(Value::Number(value.to_string(), false).into());
    super::num_udf::call_expr(
        super::num_udf::NumToNumberUdf::udf_name(false),
        vec![value, number(precision), number(scale)],
    )
}

/// The SQL type a write casts a coerced value to, or `None` for a target the
/// coercion cannot produce: `BINARY` (not coercible) and the two offset-bearing
/// timestamp types, whose offsets the timezone layer reads back.
fn write_cast_type(target: &SnowflakeType) -> Option<SqlDataType> {
    use datafusion::sql::sqlparser::ast::{CharacterLength, ExactNumberInfo, TimezoneInfo};
    Some(match target {
        SnowflakeType::Integer => SqlDataType::Decimal(ExactNumberInfo::PrecisionAndScale(
            crate::model::types::MAX_PRECISION as u64,
            0,
        )),
        SnowflakeType::Number { precision, scale } => SqlDataType::Decimal(
            ExactNumberInfo::PrecisionAndScale(*precision as u64, *scale as i64),
        ),
        SnowflakeType::Float => SqlDataType::Double(ExactNumberInfo::None),
        SnowflakeType::Text { length } => {
            SqlDataType::Varchar(Some(CharacterLength::IntegerLength {
                length: length.unwrap_or(crate::model::types::DEFAULT_VARCHAR_LENGTH),
                unit: None,
            }))
        }
        SnowflakeType::Boolean => SqlDataType::Boolean,
        SnowflakeType::Date => SqlDataType::Date,
        SnowflakeType::Time { precision } => {
            SqlDataType::Time(Some(*precision as u64), TimezoneInfo::None)
        }
        SnowflakeType::TimestampNtz { precision } => {
            SqlDataType::TimestampNtz(Some(*precision as u64))
        }
        // The two offset-bearing timestamp types are handled by
        // `offset_timestamp_target`, which builds a call rather than a cast.
        SnowflakeType::Binary { .. }
        | SnowflakeType::TimestampLtz { .. }
        | SnowflakeType::TimestampTz { .. }
        | SnowflakeType::Variant
        | SnowflakeType::Object
        | SnowflakeType::Array
        | SnowflakeType::Geography
        | SnowflakeType::Geometry => return None,
    })
}

fn json_udf_expr(name: &str, args: Vec<Expr>) -> Expr {
    super::ast_helpers::function_expr(name, args)
}

/// Move a HASH call with a semi-structured argument to the variant-aware UDF.
///
/// The UDF cannot tell stored VARIANT text (an Arrow `Utf8` column) from a
/// VARCHAR, so the declared column/function types are read here and passed as a
/// compact `v`/`s` flag string ahead of the arguments. HASH calls whose
/// arguments are all SQL-typed stay on the plain UDF.
fn hash_expr(
    function: &datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
) -> Option<Expr> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    let arguments = super::ast_helpers::call_arguments(function)?;
    if arguments.is_empty() {
        return None;
    }
    let mut flags = String::with_capacity(arguments.len());
    let mut has_variant = false;
    for argument in &arguments {
        let variant =
            super::try_cast_rules::expression_type(argument, context, TimestampTypeMapping::Ntz)
                .is_some_and(|data_type| is_semi_structured(&data_type));
        flags.push(if variant { 'v' } else { 's' });
        has_variant |= variant;
    }
    if !has_variant {
        return None;
    }
    let mut call_arguments = Vec::with_capacity(arguments.len() + 1);
    call_arguments.push(string_literal(&flags));
    call_arguments.extend(arguments);
    Some(json_udf_expr("sf_codec_hash_variant", call_arguments))
}

/// Wrap a SQL-typed element argument in `to_variant` so the array function
/// receives canonical JSON; semi-structured arguments already are.
fn wrap_element(expr: &mut Expr, context: &JsonContext) -> bool {
    if is_variant_expression(expr, context) {
        return false;
    }
    *expr = json_udf_expr("to_variant", vec![expr.clone()]);
    true
}

fn string_literal(text: &str) -> Expr {
    Expr::Value(Value::SingleQuotedString(text.to_string()).into())
}

fn is_untyped_null(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_untyped_null(inner),
        Expr::Value(value) => matches!(value.value, Value::Null),
        _ => false,
    }
}

/// One step of a semi-structured path. `Dynamic` segments are resolved at
/// runtime through `get(value, key)`.
enum Segment {
    Key(String),
    Index(i64),
    /// A key computed at runtime; boxed because it carries a full expression.
    Dynamic(Box<Expr>),
}

fn json_path_segments(path: &JsonPath) -> Option<Vec<Segment>> {
    let mut segments = Vec::with_capacity(path.path.len());
    for element in &path.path {
        match element {
            JsonPathElem::Dot { key, .. } => segments.push(Segment::Key(key.clone())),
            JsonPathElem::Bracket { key } | JsonPathElem::ColonBracket { key } => {
                segments.push(bracket_segment(key)?);
            }
        }
    }
    (!segments.is_empty()).then_some(segments)
}

fn access_chain_segments(chain: &[AccessExpr]) -> Option<Vec<Segment>> {
    let mut segments = Vec::with_capacity(chain.len());
    for element in chain {
        match element {
            AccessExpr::Subscript(Subscript::Index { index }) => {
                segments.push(bracket_segment(index)?);
            }
            AccessExpr::Dot(Expr::Identifier(ident)) => {
                segments.push(Segment::Key(ident.value.clone()));
            }
            _ => return None,
        }
    }
    (!segments.is_empty()).then_some(segments)
}

fn bracket_segment(key: &Expr) -> Option<Segment> {
    match key {
        // A double-quoted bracket key parses as an identifier, e.g. `v["a"]`.
        Expr::Identifier(ident) => Some(Segment::Key(ident.value.clone())),
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => {
                Some(Segment::Key(text.clone()))
            }
            Value::Number(number, _) => Some(Segment::Index(number.parse::<i64>().ok()?)),
            // Placeholders and other value forms are runtime keys.
            _ => Some(Segment::Dynamic(Box::new(key.clone()))),
        },
        Expr::Nested(inner) => bracket_segment(inner),
        // Anything else is a runtime key, resolved by `get(value, key)`.
        other => Some(Segment::Dynamic(Box::new(other.clone()))),
    }
}

/// Build `sf_json_get`/`get` calls for a path, keeping static runs as one path
/// literal and delegating dynamic keys to `get`.
fn json_access_expr(root: Expr, segments: Vec<Segment>) -> Option<Expr> {
    if segments.is_empty() {
        return None;
    }
    let mut current = root;
    let mut path = String::new();
    for segment in segments {
        match segment {
            Segment::Key(key) => {
                if path.is_empty() {
                    push_bare_or_quoted(&mut path, &key);
                } else if is_bare_key(&key) {
                    path.push('.');
                    path.push_str(&key);
                } else {
                    push_key(&mut path, &key);
                }
            }
            Segment::Index(index) => {
                path.push('[');
                path.push_str(&index.to_string());
                path.push(']');
            }
            Segment::Dynamic(key) => {
                if !path.is_empty() {
                    current = json_udf_expr("sf_json_get", vec![current, string_literal(&path)]);
                    path.clear();
                }
                current = json_udf_expr("get", vec![current, *key]);
            }
        }
    }
    if !path.is_empty() {
        current = json_udf_expr("sf_json_get", vec![current, string_literal(&path)]);
    }
    Some(current)
}

/// One bracket-quoted path segment.
///
/// The built path becomes a SQL string literal, so the segment is quoted with
/// whichever quote the key does *not* hold — `["a'b"]` rather than `['a\'b']` —
/// and only a key holding both is escaped inside one. Keeping the pair out of the
/// path is not required for the literal to survive: `str_lex::escape_literals`
/// re-encodes a value that holds a backslash immediately before a quote before
/// the statement is rendered. It keeps the path readable, and [`parse_path`]
/// accepts either spelling.
///
/// [`parse_path`]: crate::model::json::parse_path
fn push_key(output: &mut String, key: &str) {
    let quote = if key.contains('\'') { '"' } else { '\'' };
    output.push('[');
    output.push(quote);
    for character in key.chars() {
        if character == '\\' || character == quote {
            output.push('\\');
        }
        output.push(character);
    }
    output.push(quote);
    output.push(']');
}

fn push_bare_or_quoted(output: &mut String, key: &str) {
    if is_bare_key(key) {
        output.push_str(key);
    } else {
        push_key(output, key);
    }
}

fn is_bare_key(key: &str) -> bool {
    !key.is_empty()
        && !key.contains(char::is_whitespace)
        && !key.contains('.')
        // `:` is a path separator in `GET_PATH`, so a key that contains one has
        // to be emitted as a quoted `['a:b']` segment; otherwise a quoted key
        // `v:"a:b"` would be re-read as the nested path `a` → `b`.
        && !key.contains(':')
        && !key.contains('[')
        && !key.contains(']')
        && !key.contains('\'')
        && !key.contains('"')
        && !key.contains('\\')
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn rewrite(sql: &str, columns: &[&str]) -> String {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(
            &mut statement,
            &JsonContext::with_columns(columns.iter().copied()),
        )
        .expect("rewrite");
        statement.to_string()
    }

    fn rewrite_error(sql: &str, columns: &[&str]) -> Option<String> {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(
            &mut statement,
            &JsonContext::with_columns(columns.iter().copied()),
        )
        .err()
        .map(|error| error.to_string())
    }

    #[test]
    fn dot_notation_becomes_json_get() {
        assert_eq!(
            rewrite("SELECT v:a.b FROM t", &["v"]),
            "SELECT sf_json_get(v, 'a.b') AS \"v:a.b\" FROM t"
        );
    }

    #[test]
    fn array_index_becomes_json_get() {
        assert_eq!(
            rewrite("SELECT v:a[0].b FROM t", &["v"]),
            "SELECT sf_json_get(v, 'a[0].b') AS \"v:a[0].b\" FROM t"
        );
    }

    #[test]
    fn bracket_notation_becomes_json_get() {
        // The path literal uses `['key']` segments for every bracket form.
        assert_eq!(
            rewrite("SELECT v['a']['b c'] FROM t", &["v"]),
            "SELECT sf_json_get(v, 'a[''b c'']') AS \"v['a']['b c']\" FROM t"
        );
    }

    /// A key with a quote in it is quoted with the *other* quote, not escaped
    /// with a backslash: the segment stays readable, and `json::parse_path`
    /// accepts either spelling. The quote that replaces it is inert inside a
    /// single-quoted literal.
    #[test]
    fn a_key_with_a_quote_uses_the_other_segment_quote() {
        assert_eq!(
            rewrite("SELECT v['a''b'] FROM t", &["v"]),
            r#"SELECT sf_json_get(v, '["a''b"]') AS "v['a''b']" FROM t"#
        );
        // The colon form takes the same path.
        assert_eq!(
            rewrite(r#"SELECT v:"a'b" FROM t"#, &["v"]),
            r#"SELECT sf_json_get(v, '["a''b"]') AS "v:""a'b""" FROM t"#
        );
        // A key holding both quotes keeps `'` bare and escapes the `"` in the
        // segment, which `parse_path` unescapes.
        assert_eq!(
            rewrite(r#"SELECT v['a''"b'] FROM t"#, &["v"]),
            r#"SELECT sf_json_get(v, '["a''\"b"]') AS "v['a''""b']" FROM t"#
        );
    }

    /// The segment has to decode back to the key through `json::parse_path`,
    /// including a key that holds a backslash immediately before a quote — the
    /// escape for the backslash ends with one, and the SQL literal still survives
    /// because `str_lex::escape_literals` writes it dollar-quoted.
    #[test]
    fn a_path_segment_round_trips_through_the_bracket_form() {
        use crate::model::json::{PathSegment, parse_path};

        // Every shape `is_bare_key` rejects, including a key holding a backslash
        // immediately before a quote: the segment escapes the backslash and
        // `parse_path` decodes it back.
        for key in [
            "a b", "a.b", "a:b", "a[0]", "a'b", "a\"b", "a'\"b", "'", "\"", "a\\b", "a'b'c",
            "a\\'b", "\\'", "\\'b",
        ] {
            let mut path = String::new();
            push_key(&mut path, key);
            assert_eq!(
                parse_path(&path).expect("segment parses"),
                vec![PathSegment::Key(key.to_string())],
                "segment for {key:?} does not decode back: {path}"
            );
        }
    }

    #[test]
    fn cast_of_variant_becomes_json_text() {
        assert_eq!(
            rewrite("SELECT v:a::VARCHAR FROM t", &["v"]),
            "SELECT sf_json_text(sf_json_get(v, 'a')) AS \"v:a::VARCHAR\" FROM t"
        );
    }

    #[test]
    fn numeric_cast_target_is_translated() {
        assert_eq!(
            rewrite("SELECT v:a::NUMBER FROM t", &["v"]),
            "SELECT sf_cast_number(sf_json_get(v, 'a')) AS \"v:a::NUMBER\" FROM t"
        );
    }

    #[test]
    fn flat_accessors_are_recognised_as_variants() {
        assert_eq!(
            rewrite("SELECT sf_flat_value(x)::NUMBER FROM t", &[]),
            "SELECT sf_cast_number(sf_flat_value(x)) AS \"sf_flat_value(x)::NUMBER\" FROM t"
        );
    }

    #[test]
    fn explicit_number_cast_keeps_precision() {
        assert_eq!(
            rewrite("SELECT v:a::NUMBER(10,2) FROM t", &["v"]),
            "SELECT sf_cast_decimal(sf_json_get(v, 'a'), 10, 2) AS \"v:a::NUMBER(10, 2)\" FROM t"
        );
    }

    #[test]
    fn distinct_within_group_must_order_the_aggregated_argument() {
        // Accepted: the ordered expression is the aggregated argument.
        for sql in [
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY x) FROM t",
            "SELECT ARRAY_AGG(DISTINCT t.x) WITHIN GROUP (ORDER BY t.x) FROM t",
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY g) FROM t",
            "SELECT ARRAY_AGG(DISTINCT x) FROM t",
        ] {
            // Accepted queries are left alone: these projections are already
            // expressions the rewrite does not change, so no alias is added.
            assert_eq!(rewrite(sql, &[]), sql, "{sql}");
        }
        // A qualifier does not change which column is named.
        for sql in [
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY t.x) FROM t",
            "SELECT ARRAY_AGG(DISTINCT t.x) WITHIN GROUP (ORDER BY x) FROM t",
        ] {
            assert_eq!(rewrite(sql, &[]), sql, "{sql}");
        }
        // Two different qualifiers are two different columns.
        assert!(
            rewrite_error(
                "SELECT ARRAY_AGG(DISTINCT a.x) WITHIN GROUP (ORDER BY b.x) FROM t a, t b",
                &[]
            )
            .is_some()
        );
        // Rejected: Snowflake calls this out as an invalid order by expression.
        let error = rewrite_error(
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY g) FROM t",
            &[],
        )
        .expect("must be rejected");
        assert!(
            error.contains("[g] is not a valid order by expression"),
            "{error}"
        );
        let error = rewrite_error("SELECT ARRAY_AGG(DISTINCT x ORDER BY g) FROM t", &[])
            .expect("inline ORDER BY must be rejected too");
        assert!(
            error.contains("[g] is not a valid order by expression"),
            "{error}"
        );
    }

    #[test]
    fn variant_casts_wrap_a_sql_value_and_pass_a_variant_through() {
        assert_eq!(
            rewrite("SELECT 'abc'::VARIANT FROM t", &[]),
            "SELECT to_variant('abc') AS \"'abc'::VARIANT\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT 54::VARIANT FROM t", &[]),
            "SELECT to_variant(54) AS \"54::VARIANT\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT CAST(x AS VARIANT) FROM t", &[]),
            "SELECT to_variant(x) AS \"CAST(x AS VARIANT)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT '[1,2]'::JSON FROM t", &[]),
            "SELECT to_variant('[1,2]') AS \"'[1,2]'::JSON\" FROM t"
        );
        // A variant operand is already canonical JSON: no re-wrapping, so the
        // value keeps its type instead of becoming a string.
        assert_eq!(
            rewrite("SELECT v:a::VARIANT FROM t", &["v"]),
            "SELECT sf_json_get(v, 'a') AS \"v:a::VARIANT\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT PARSE_JSON('{}')::VARIANT FROM t", &[]),
            "SELECT PARSE_JSON('{}') AS \"PARSE_JSON('{}')::VARIANT\" FROM t"
        );
        // `AS VARIANT` on a column is a wrap too, not a parse.
        assert_eq!(
            rewrite("SELECT s::VARIANT FROM t", &[]),
            "SELECT to_variant(s) AS \"s::VARIANT\" FROM t"
        );
    }

    #[test]
    fn equality_uses_json_aware_comparison() {
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE v:a = 'x'", &["v"]),
            "SELECT 1 FROM t WHERE sf_json_eq(sf_json_get(v, 'a'), 'x')"
        );
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE v:a <> 'x'", &["v"]),
            "SELECT 1 FROM t WHERE NOT sf_json_eq(sf_json_get(v, 'a'), 'x')"
        );
        // A non-literal operand is compared the same way.
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE v:a = s", &["v"]),
            "SELECT 1 FROM t WHERE sf_json_eq(sf_json_get(v, 'a'), s)"
        );
    }

    #[test]
    fn in_list_and_like_are_rewritten() {
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE v:a IN ('x', 'y')", &["v"]),
            "SELECT 1 FROM t WHERE sf_json_eq(sf_json_get(v, 'a'), 'x') OR sf_json_eq(sf_json_get(v, 'a'), 'y')"
        );
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE v:a LIKE 'x%'", &["v"]),
            "SELECT 1 FROM t WHERE sf_json_text(sf_json_get(v, 'a')) LIKE 'x%'"
        );
    }

    #[test]
    fn dynamic_and_double_quoted_bracket_keys() {
        assert_eq!(
            rewrite("SELECT v[\"a\"] FROM t", &["v"]),
            "SELECT sf_json_get(v, 'a') AS \"v[\"\"a\"\"]\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT v[$1] FROM t", &["v"]),
            "SELECT get(v, $1) AS \"v[$1]\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT v['a'][$1] FROM t", &["v"]),
            "SELECT get(sf_json_get(v, 'a'), $1) AS \"v['a'][$1]\" FROM t"
        );
    }

    #[test]
    fn casts_of_plain_columns_are_left_alone() {
        assert_eq!(
            rewrite("SELECT a::VARCHAR FROM t", &[]),
            "SELECT a::VARCHAR FROM t"
        );
        // Subscripts are always semi-structured access in Snowflake.
        assert_eq!(
            rewrite("SELECT a[0] FROM t", &[]),
            "SELECT sf_json_get(a, '[0]') AS \"a[0]\" FROM t"
        );
    }

    #[test]
    fn as_functions_and_check_json_wrap_a_sql_value() {
        // A wrapped VARCHAR stays a string, so `AS_OBJECT` sees a VARCHAR rather
        // than parsing the text as a document.
        assert_eq!(
            rewrite("SELECT AS_OBJECT('{\"a\":1}') FROM t", &[]),
            "SELECT AS_OBJECT(to_variant('{\"a\":1}')) AS \"AS_OBJECT('{\"\"a\"\":1}')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT AS_VARCHAR(s) FROM t", &[]),
            "SELECT AS_VARCHAR(to_variant(s)) AS \"AS_VARCHAR(s)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT CHECK_JSON(s) FROM t", &[]),
            "SELECT CHECK_JSON(to_variant(s)) AS \"CHECK_JSON(s)\" FROM t"
        );
        // A variant argument is already canonical JSON: no re-wrapping.
        assert_eq!(
            rewrite("SELECT AS_INTEGER(v:a) FROM t", &["v"]),
            "SELECT AS_INTEGER(sf_json_get(v, 'a')) AS \"AS_INTEGER(v:a)\" FROM t"
        );
    }

    #[test]
    fn object_agg_wraps_both_halves_of_the_pair() {
        assert_eq!(
            rewrite("SELECT OBJECT_AGG(k, v) FROM t", &["v"]),
            "SELECT OBJECT_AGG(to_variant(k), v) AS \"OBJECT_AGG(k, v)\" FROM t"
        );
    }

    #[test]
    fn colon_keys_are_quoted_in_generated_paths() {
        // `:` separates path steps in `GET_PATH`, so a key that contains one has
        // to survive as a quoted bracket segment.
        assert_eq!(
            rewrite("SELECT v:\"a:b\" FROM t", &["v"]),
            "SELECT sf_json_get(v, '[''a:b'']') AS \"v:\"\"a:b\"\"\" FROM t"
        );
    }
}
