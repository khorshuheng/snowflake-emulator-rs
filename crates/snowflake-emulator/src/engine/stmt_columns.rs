//! Result-column metadata: what a query's columns declare on the wire (, ,  resolution).

use super::*;
use crate::model::types::MAX_VARCHAR_LENGTH;

/// Reject two output columns that carry one name.
///
/// A `SELECT` may repeat a name (see [`query_names::unique_projection_aliases`]),
/// but a table's or a view's column list is keyed by it, so `CREATE TABLE … AS`
/// and `CREATE VIEW` report the repeat here instead of creating an object the
/// catalog cannot address. Live reports `002025 (42S21) duplicate column name`.
///
/// The names are compared as written, because a quoted column is a different
/// column from an unquoted one: `CREATE TABLE t (a INT, "a" INT)` is two columns
/// (`A` and `a`) and `(a INT, "A" INT)` is the same name twice.
pub(crate) fn reject_duplicate_names(
    names: impl IntoIterator<Item = String>,
) -> Result<(), EmulatorError> {
    let mut seen = std::collections::HashSet::new();
    for name in names {
        if !seen.insert(name.clone()) {
            return Err(EmulatorError::Compile {
                code: "002025",
                sql_state: "42S21",
                message: format!("duplicate column name '{name}'"),
            });
        }
    }
    Ok(())
}

fn missing_column_specification() -> EmulatorError {
    EmulatorError::Compile {
        code: "002022",
        sql_state: "42601",
        message: "Missing column specification".to_string(),
    }
}

/// Require a name for every column a `CREATE TABLE … AS`/`CREATE VIEW` body
/// produces.
///
/// Live rejects an unaliased expression there — `CREATE TABLE t AS SELECT 1` and
/// `CREATE VIEW v AS SELECT a + 1 FROM t` are both `002022 (42601) Missing column
/// specification` — because the object stores one column per name, while a plain
/// `SELECT` is free to invent them. A declared column list supplies the names, so
/// the caller skips this when one is present; a set operation is named by its
/// leftmost branch, which is the one checked.
pub(crate) fn require_named_output(
    query: &datafusion::sql::sqlparser::ast::Query,
    source_named: bool,
) -> Result<(), EmulatorError> {
    // A statement parsed from text has already had its unaliased expressions
    // named by `source_text`, so the AST no longer shows them; a statement the
    // engine built itself has not.
    if source_named {
        return Err(missing_column_specification());
    }
    let mut body = query.body.as_ref();
    while let SetExpr::SetOperation { left, .. } = body {
        body = left.as_ref();
    }
    let select = match body {
        SetExpr::Select(select) => select,
        SetExpr::Query(inner) => return require_named_output(inner, source_named),
        _ => return Ok(()),
    };
    for item in &select.projection {
        if let SelectItem::UnnamedExpr(expr) = item
            && !matches!(
                expr,
                SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_)
            )
        {
            return Err(missing_column_specification());
        }
    }
    Ok(())
}

impl Engine {
    /// The wire columns of a planned query.
    ///
    /// `alias_display` restores the Snowflake-visible spelling of an aliased
    /// output: the plan carries the storage (lower-cased) name, while a quoted
    /// alias is reported as written and an unquoted one folded to upper case.
    pub(crate) async fn result_columns(
        &self,
        session: &Session,
        frame: &DataFrame,
        alias_display: &std::collections::HashMap<String, String>,
    ) -> Result<Vec<ResultColumn>, EmulatorError> {
        let plan = frame.logical_plan();
        let schema = plan.schema();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, (qualifier, field)) in schema.iter().enumerate() {
            if is_hidden_column(field.name()) {
                continue;
            }
            let mut declared = self
                .declared_column(session, qualifier.cloned(), field.name())
                .await;
            if declared.is_none() {
                // Aliases, casts, set operations and semi-structured function
                // calls lose the column qualifier, so recover the declared type
                // from the plan instead of falling back to Arrow.
                declared = self.declared_from_plan(session, plan, index).await;
            }
            let declared_display = declared.as_ref().map(DeclaredColumn::display_name);
            let mut column = match &declared {
                Some(column) => ResultColumn::from_declared_named(column, field.name()),
                None => {
                    if crate::model::types::snowflake_type_for_arrow(field.data_type()).is_none() {
                        return Err(crate::model::types::unsupported_arrow_type(
                            field.data_type(),
                        ));
                    }
                    ResultColumn::from_arrow(field.name(), field.data_type(), field.is_nullable())
                }
            };
            // A name a body invented for the plan is keyed by its storage
            // (lower-cased) spelling, while a top-level one keeps the case the
            // rewrite wrote, so both spellings are tried.
            if let Some(display) = alias_display
                .get(field.name())
                .or_else(|| alias_display.get(&field.name().to_lowercase()))
            {
                if let Some(fallback) =
                    display.strip_prefix(crate::engine::query_names::COLUMN_DISPLAY_MARKER)
                {
                    // A repeated bare column: the plan carries the declared
                    // display spelling (`"MiXeD"`, `"a"`), not the folded key
                    // the fallback records.
                    column.name = declared_display.unwrap_or_else(|| fallback.to_string());
                } else {
                    column.name = display.clone();
                }
            } else if let Some(display) = self
                .view_output_display(session, qualifier, field.name())
                .await
                && !display.is_empty()
            {
                // The expanded view carries the storage spelling; the view's own
                // record has the one Snowflake reports. Empty means "no alias in
                // the view", so the column's own spelling stands.
                column.name = display;
            }
            columns.push(column);
        }
        Ok(columns)
    }

    /// The declared column behind a set-operation branch's output, looking
    /// through the coercion projection's `CAST` and its alias, without letting
    /// that cast change the type the caller resolves.
    async fn declared_column_through_casts(
        &self,
        session: &Session,
        plan: &LogicalPlan,
        index: usize,
    ) -> Option<DeclaredColumn> {
        match plan {
            LogicalPlan::Projection(projection) => {
                let mut expression = projection.expr.get(index)?;
                loop {
                    match expression {
                        LogicalExpr::Alias(alias) => expression = &alias.expr,
                        LogicalExpr::Cast(cast) => expression = &cast.expr,
                        _ => break,
                    }
                }
                let LogicalExpr::Column(column) = expression else {
                    return None;
                };
                let schema = projection.input.schema();
                let position = schema.index_of_column(column).ok().or_else(|| {
                    schema
                        .fields()
                        .iter()
                        .position(|field| field.name() == &column.name)
                })?;
                Box::pin(self.declared_from_plan(session, &projection.input, position)).await
            }
            LogicalPlan::SubqueryAlias(alias) => {
                Box::pin(self.declared_column_through_casts(session, &alias.input, index)).await
            }
            _ => Box::pin(self.declared_from_plan(session, plan, index)).await,
        }
    }

    /// Recover the declared type of an output field that lost its qualifier by
    /// walking down through projections and set operations.
    async fn declared_from_plan(
        &self,
        session: &Session,
        plan: &LogicalPlan,
        index: usize,
    ) -> Option<DeclaredColumn> {
        match plan {
            LogicalPlan::Projection(projection) => {
                let expression = projection.expr.get(index)?;
                if let Some(declared) =
                    Box::pin(self.declared_expression(session, expression)).await
                {
                    return Some(declared);
                }
                // A projection over an aggregate refers to the aggregate's
                // output column by name; resolve it and look one level down.
                let mut expression = expression;
                while let LogicalExpr::Alias(alias) = expression {
                    expression = &alias.expr;
                }
                if let LogicalExpr::Column(column) = expression {
                    // A qualified reference names the side it came from, which
                    // matters when a join has the same output name on both
                    // sides: `SELECT t.a, u."a" FROM … JOIN …` keeps the two
                    // declared names apart only if the qualifier is matched
                    // too. An unqualified reference (or a derived one) falls
                    // back to the name it is bound to in the input schema.
                    let schema = projection.input.schema();
                    let position = schema.index_of_column(column).ok().or_else(|| {
                        schema
                            .fields()
                            .iter()
                            .position(|field| field.name() == &column.name)
                    })?;
                    return Box::pin(self.declared_from_plan(session, &projection.input, position))
                        .await;
                }
                // A scalar subquery's declared type is what its own single
                // projection declares: live reports `(SELECT COUNT(*) …)` as
                // `NUMBER(18,0)`, the type of the aggregate it wraps, where the
                // Arrow type of the subquery is a bare integer.
                if let LogicalExpr::ScalarSubquery(subquery) = expression
                    && let LogicalPlan::Projection(inner) = subquery.subquery.as_ref()
                    && inner.expr.len() == 1
                {
                    return Box::pin(self.declared_from_plan(
                        session,
                        subquery.subquery.as_ref(),
                        0,
                    ))
                    .await;
                }
                None
            }
            LogicalPlan::Aggregate(aggregate) => {
                // `SUM(NUMBER)` is `NUMBER(38, s)` in Snowflake (the docs'
                // example prints `SUM(DECIMAL(10,5))` with five decimals);
                // DataFusion widens the precision instead. `AVG` needs the
                // value itself recast to `s + 6`, so it is not declared here.
                let position = index.checked_sub(aggregate.group_expr.len())?;
                let LogicalExpr::AggregateFunction(function) = aggregate.aggr_expr.get(position)?
                else {
                    return None;
                };
                // `MIN`/`MAX`/`ANY_VALUE` declare the argument's own type. Its
                // arrow type is the *storage* unit — every timestamp precision is
                // a microsecond array — so a `TIMESTAMP_NTZ(9)` argument would
                // otherwise report six digits; the declared value comes from the
                // catalog instead.
                if keeps_argument_type(function.func.name())
                    && let Some(argument) = function.params.args.first()
                    && let Some(declared) =
                        Box::pin(self.declared_expression(session, argument)).await
                {
                    return Some(declared);
                }
                let snowflake_type = aggregate_function_type(function, aggregate.input.schema())?;
                Some(DeclaredColumn::new(function.func.name(), snowflake_type))
            }
            LogicalPlan::Union(union) => {
                // A numeric column takes the common type the set operation
                // resolved, which `set_operations::coerce` has already written
                // into the union's schema (`SELECT 1 UNION ALL SELECT 10` is
                // the widest branch, not the first one). Non-numeric columns
                // still need the branch's *declared* type: VARIANT is stored as
                // text, so the Arrow type alone would report TEXT.
                if let Some(field) = union.schema.fields().get(index)
                    && matches!(
                        field.data_type(),
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Decimal128(_, _)
                            | DataType::Float32
                            | DataType::Float64
                    )
                {
                    // The union schema carries the common numeric type, but not
                    // the visible spelling of the leftmost branch's column;
                    // take the display name from that branch when it declares
                    // one.
                    let mut declared = DeclaredColumn::new(
                        field.name(),
                        crate::model::types::snowflake_type_for_arrow(field.data_type())?,
                    );
                    if let Some(input) = union.inputs.first()
                        && let Some(first) =
                            Box::pin(self.declared_column_through_casts(session, input, index))
                                .await
                        && first.name.eq_ignore_ascii_case(field.name())
                    {
                        declared.display = first.display;
                    }
                    return Some(declared);
                }
                for input in &union.inputs {
                    if let Some(declared) =
                        Box::pin(self.declared_from_plan(session, input, index)).await
                    {
                        return Some(declared);
                    }
                }
                None
            }
            // `ARRAY_UNIQUE_AGG(x) OVER (...)` returns ARRAY; the projection
            // over it only carries a column name, so the window node has to be
            // asked about the expression at this position.
            LogicalPlan::Window(window) => {
                // The window node's schema is the input columns followed by one
                // column per window expression.
                let position = index.checked_sub(window.input.schema().fields().len())?;
                let expression = window.window_expr.get(position)?;
                if let LogicalExpr::WindowFunction(function) = expression
                    && let datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(udaf) =
                        &function.fun
                {
                    if let Some(snowflake_type) = array_udf::aggregate_type(udaf.name())
                        .or_else(|| json_udf::function_type(udaf.name()))
                        .or_else(|| {
                            agg_udf::aggregate_type(udaf.name(), function.params.args.len())
                        })
                        .or_else(|| agg_sketch::aggregate_type(udaf.name()))
                    {
                        return Some(DeclaredColumn::new(udaf.name(), snowflake_type));
                    }
                    // The window form of `SUM`/`AVG`/`MEDIAN`/`PERCENTILE_CONT`
                    // reports what the aggregate form does.
                    if let Some(argument) = function.params.args.first()
                        && let Some(snowflake_type) =
                            numeric_aggregate_type(udaf.name(), argument, window.input.schema())
                    {
                        return Some(DeclaredColumn::new(udaf.name(), snowflake_type));
                    }
                }
                Box::pin(self.declared_from_plan(session, &window.input, index)).await
            }
            LogicalPlan::SubqueryAlias(alias) => {
                Box::pin(self.declared_from_plan(session, &alias.input, index)).await
            }
            // An aliased relation under a join stops the index walk at the join
            // node. The join schema keeps the qualifier and name of each side,
            // so the output field names the side and position to recurse into.
            LogicalPlan::Join(join) => {
                let (qualifier, field) = join.schema.qualified_field(index);
                let name = field.name();
                let same_field = |plan: &LogicalPlan, position: usize| {
                    let (other_qualifier, other) = plan.schema().qualified_field(position);
                    other.name() == name
                        && match (qualifier, other_qualifier) {
                            (Some(left), Some(right)) => left.resolved_eq(right),
                            (None, None) => true,
                            _ => false,
                        }
                };
                let left_len = join.left.schema().fields().len();
                if index < left_len && same_field(&join.left, index) {
                    return Box::pin(self.declared_from_plan(session, &join.left, index)).await;
                }
                if let Some(right_index) = index.checked_sub(left_len)
                    && right_index < join.right.schema().fields().len()
                    && same_field(&join.right, right_index)
                {
                    return Box::pin(self.declared_from_plan(session, &join.right, right_index))
                        .await;
                }
                // The output schema can reorder sides (semi/anti joins keep one
                // side only), so look the qualified field up on each input.
                let position = |plan: &LogicalPlan| {
                    plan.schema()
                        .fields()
                        .iter()
                        .enumerate()
                        .find_map(|(position, _)| same_field(plan, position).then_some(position))
                };
                if let Some(left_index) = position(&join.left) {
                    return Box::pin(self.declared_from_plan(session, &join.left, left_index))
                        .await;
                }
                if let Some(right_index) = position(&join.right) {
                    return Box::pin(self.declared_from_plan(session, &join.right, right_index))
                        .await;
                }
                None
            }
            // A wildcard over a table alias reaches this node with the alias as
            // its qualifier, so `declared_column` looked up a table that does
            // not exist by that name. The scan knows the table it reads; ask the
            // provider for the column by the field's storage key instead.
            LogicalPlan::TableScan(scan) => {
                let field = scan.projected_schema.fields().get(index)?;
                let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
                let table = (provider.as_ref() as &dyn std::any::Any)
                    .downcast_ref::<crate::catalog::SnowflakeTable>()?;
                table
                    .columns()
                    .iter()
                    .find(|column| column.name.eq_ignore_ascii_case(field.name()))
                    .cloned()
            }
            LogicalPlan::Filter(filter) => {
                Box::pin(self.declared_from_plan(session, &filter.input, index)).await
            }
            LogicalPlan::Sort(sort) => {
                Box::pin(self.declared_from_plan(session, &sort.input, index)).await
            }
            LogicalPlan::Limit(limit) => {
                Box::pin(self.declared_from_plan(session, &limit.input, index)).await
            }
            LogicalPlan::Distinct(distinct) => {
                Box::pin(self.declared_from_plan(session, distinct.input().as_ref(), index)).await
            }
            LogicalPlan::Repartition(repartition) => {
                Box::pin(self.declared_from_plan(session, &repartition.input, index)).await
            }
            _ => None,
        }
    }

    /// Recover the declared Snowflake type of a projection expression whose
    /// output field no longer carries a table qualifier.
    async fn declared_expression(
        &self,
        session: &Session,
        expression: &LogicalExpr,
    ) -> Option<DeclaredColumn> {
        match expression {
            LogicalExpr::Alias(alias) => {
                Box::pin(self.declared_expression(session, &alias.expr)).await
            }
            LogicalExpr::Column(column) => {
                self.declared_column(session, column.relation.clone(), &column.name)
                    .await
            }
            // Snowflake types a literal by the literal itself: `1` is
            // `NUMBER(1,0)`, `0.0000000000001` is `NUMBER(14,13)` (the leading
            // zero counts), `'ab'` is `VARCHAR(2)` and `''` is `VARCHAR(1)`.
            // The planner's Arrow type agrees except for integers and for a
            // decimal whose precision equals its scale.
            LogicalExpr::Literal(value, _) => literal_value_type(value)
                .map(|snowflake_type| DeclaredColumn::new("literal", snowflake_type)),
            // A `CASE` over a semi-structured branch is `VARIANT`/`OBJECT`/`ARRAY`
            // in Snowflake while this engine stores it as JSON text, so the arrow
            // type cannot tell it from `VARCHAR`; the branch types can, and they
            // follow the same fold `conditional_rewrite` applies to the branches.
            LogicalExpr::Case(case) => {
                let mut kinds = Vec::with_capacity(case.when_then_expr.len() + 1);
                for (_, then) in &case.when_then_expr {
                    let declared = Box::pin(self.declared_expression(session, then)).await?;
                    kinds.push(conditional_rewrite::kind_of_type(&declared.snowflake_type));
                }
                match case.else_expr.as_deref() {
                    Some(else_expr) => {
                        let declared =
                            Box::pin(self.declared_expression(session, else_expr)).await?;
                        kinds.push(conditional_rewrite::kind_of_type(&declared.snowflake_type));
                    }
                    None => kinds.push(conditional_rewrite::Kind::Null),
                }
                if !conditional_rewrite::has_structured(&kinds) {
                    return None;
                }
                match conditional_rewrite::resolve(&kinds)? {
                    conditional_rewrite::Kind::Structured(snowflake_type) => {
                        Some(DeclaredColumn::new("case", snowflake_type))
                    }
                    _ => None,
                }
            }
            // A cast to text re-declares its own type. Inheriting the argument's
            // made `CAST(1 AS VARCHAR)` report `NUMBER` — `fixed` on the wire —
            // while the Arrow array carried text, so the result was rejected
            // instead of returned. A declared length comes from the
            // `sf_str_check_length` wrapper `CAST(x AS VARCHAR(n))` becomes, which
            // is a scalar function, not this arm.
            LogicalExpr::Cast(cast) if is_text_arrow_type(cast.field.data_type()) => {
                Some(DeclaredColumn::expression(
                    "cast",
                    SnowflakeType::Text {
                        length: Some(MAX_VARCHAR_LENGTH),
                    },
                ))
            }
            LogicalExpr::ScalarFunction(function) => {
                let name = function.func.name();
                // The `VARCHAR(n)` guard keeps the declared length: it is the
                // last expression that knows the limit, so a CTAS or a
                // projection reports `VARCHAR(n)` rather than the default size.
                if matches!(name, "sf_str_check_length" | "sf_str_try_check_length")
                    && let Some(LogicalExpr::Literal(ScalarValue::Int64(Some(limit)), _)) =
                        function.args.get(1)
                {
                    return Some(DeclaredColumn::new(
                        name,
                        SnowflakeType::Text {
                            length: Some(u64::try_from(*limit).unwrap_or_default().max(1)),
                        },
                    ));
                }
                // The `BINARY(n)` guard is the binary twin of the text guard:
                // it keeps the declared length for the result metadata while
                // the UDF raises on an overlong value.
                if name == "sf_str_check_binary_length"
                    && let Some(LogicalExpr::Literal(ScalarValue::Int64(Some(limit)), _)) =
                        function.args.get(1)
                {
                    return Some(DeclaredColumn::new(
                        name,
                        SnowflakeType::Binary {
                            length: Some(u64::try_from(*limit).unwrap_or_default().max(1)),
                        },
                    ));
                }
                // A variant `NUMBER(p,s)` cast carries its precision and scale
                // in the two literal arguments the JSON rewriter appended.
                if matches!(name, "sf_cast_decimal" | "sf_try_cast_decimal")
                    && let (
                        Some(LogicalExpr::Literal(
                            datafusion::common::ScalarValue::Int64(Some(precision)),
                            _,
                        )),
                        Some(LogicalExpr::Literal(
                            datafusion::common::ScalarValue::Int64(Some(scale)),
                            _,
                        )),
                    ) = (function.args.get(1), function.args.get(2))
                {
                    return Some(DeclaredColumn::new(
                        name.to_string(),
                        SnowflakeType::Number {
                            precision: u8::try_from(*precision).unwrap_or(MAX_PRECISION),
                            scale: u8::try_from(*scale).unwrap_or(0),
                        },
                    ));
                }
                // An untyped NULL argument is the result's type for the functions
                // live derives from their input, so there is nothing to declare:
                // the plan's Arrow type already says NULL, and
                // `typeof_arrow_type` spells it `NULL[LOB]`. Without this an
                // inherited argument or a fixed result type would win and report a
                // DATE for `LAST_DAY(NULL)`, which live answers as the NULL type.
                // `TO_DATE(NULL)` is outside the set and keeps its DATE, and a
                // *typed* NULL (`NULL::DATE`) inherits its own type.
                if dt_udf::answers_null_argument(name)
                    && function.args.iter().any(|argument| {
                        matches!(
                            argument,
                            LogicalExpr::Literal(datafusion::common::ScalarValue::Null, _)
                        )
                    })
                {
                    return None;
                }
                // Date/time functions that return their input type take it from
                // the value argument, not from arrow (which cannot tell LTZ from
                // TZ).
                if let Some(index) = dt_udf::inherited_argument(name)
                    && let Some(argument) = function.args.get(index)
                    && let Some(inherited) =
                        Box::pin(self.declared_expression(session, argument)).await
                {
                    // A VARCHAR argument is cast to TIMESTAMP_NTZ before the
                    // function reads it, so the inherited VARCHAR is not the
                    // declared type: live reports `TIMESTAMP_NTZ(9)` for
                    // `ADD_MONTHS('2024-01-31', 1)`.
                    if dt_udf::reads_text_argument(name)
                        && matches!(inherited.snowflake_type, SnowflakeType::Text { .. })
                    {
                        return Some(DeclaredColumn::new(
                            name.to_string(),
                            SnowflakeType::TimestampNtz { precision: 9 },
                        ));
                    }
                    // A sub-day DATEADD on a DATE returns TIMESTAMP_NTZ, so the
                    // inherited DATE must be promoted rather than reused.
                    if dt_udf::promotes_date_to_timestamp(name)
                        && matches!(inherited.snowflake_type, SnowflakeType::Date)
                    {
                        return Some(DeclaredColumn::new(
                            name.to_string(),
                            SnowflakeType::TimestampNtz { precision: 9 },
                        ));
                    }
                    return Some(inherited);
                }
                // Text functions keep or derive their declared length from the
                // arguments, which only the resolved types can tell (live:
                // `SUBSTR` of a `VARCHAR(10)` is `VARCHAR(10)`, `UPPER` is
                // `VARCHAR(30)`, `||` is the sum).
                if let Some(rule) = text_length_rule(name)
                    && let Some(snowflake_type) =
                        Box::pin(self.argument_text_length(session, rule, &function.args)).await
                {
                    return Some(DeclaredColumn::new(name.to_string(), snowflake_type));
                }
                // `GREATEST`/`LEAST` declare their result from the argument
                // types (the first non-NULL type, with numeric widening), which
                // the Arrow types alone cannot spell after literal typing.
                if let Some((rule, variant)) =
                    conditional_udf::GreatestFunction::from_any_udf_name(name)
                {
                    let mut arguments = Vec::with_capacity(function.args.len());
                    for argument in &function.args {
                        if matches!(argument, LogicalExpr::Literal(ScalarValue::Null, _)) {
                            arguments.push(conditional_udf::DeclaredArg::Null);
                        } else if let Some(declared) =
                            Box::pin(self.declared_expression(session, argument)).await
                        {
                            arguments
                                .push(conditional_udf::DeclaredArg::Known(declared.snowflake_type));
                        } else {
                            arguments.push(conditional_udf::DeclaredArg::Unknown);
                        }
                    }
                    if variant {
                        let snowflake_type = conditional_udf::variant_result_type(&arguments);
                        return Some(DeclaredColumn::new(name.to_string(), snowflake_type));
                    }
                    if let Some(snowflake_type) = conditional_udf::declared_type(rule, &arguments) {
                        let computed =
                            matches!(snowflake_type, SnowflakeType::Text { length: None });
                        let mut column = DeclaredColumn::new(
                            name.to_string(),
                            expression_text_type(snowflake_type),
                        );
                        column.computed_text_length = computed;
                        return Some(column);
                    }
                    return None;
                }
                agg_sketch::aggregate_type(name)
                    .or_else(|| json_udf::function_type(name))
                    .or_else(|| array_udf::function_type(name))
                    .or_else(|| conditional_udf::function_type(name))
                    .or_else(|| str_udf::function_type(name))
                    .or_else(|| dt_function_type(name, &function.args))
                    .or_else(|| str_codec::function_type(name))
                    .or_else(|| str_misc::function_type(name))
                    .or_else(|| str_convert::function_type(name))
                    .map(|snowflake_type| {
                        let computed =
                            matches!(snowflake_type, SnowflakeType::Text { length: None });
                        let mut column = DeclaredColumn::new(
                            name.to_string(),
                            expression_text_type(snowflake_type),
                        );
                        column.computed_text_length = computed;
                        column
                    })
            }
            // `ARRAY_UNIQUE_AGG(x) OVER (...)` keeps returning ARRAY.
            LogicalExpr::WindowFunction(window) => {
                let datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(function) =
                    &window.fun
                else {
                    return None;
                };
                array_udf::aggregate_type(function.name())
                    .or_else(|| agg_sketch::aggregate_type(function.name()))
                    .map(|snowflake_type| DeclaredColumn::new(function.name(), snowflake_type))
            }
            _ => None,
        }
    }

    /// Replace `sf_system_typeof(<expr>)` with the string literal Snowflake's
    /// `SYSTEM$TYPEOF` would return, now that the plan can be typed.
    ///
    /// The AST pass can only rename the call; the *type* is a plan property, and
    /// only the engine's own declared-type resolution knows a column is
    /// `VARCHAR(5)` rather than the default length. When neither resolution
    /// succeeds the call is left in place, and the registered UDF answers from
    /// the runtime Arrow type instead of failing the query.
    pub(crate) async fn resolve_system_typeof(
        &self,
        session: &Session,
        plan: LogicalPlan,
    ) -> Result<LogicalPlan, EmulatorError> {
        let (plan, _) = Box::pin(self.resolve_system_typeof_node(session, plan)).await?;
        Ok(plan)
    }

    /// [`Self::resolve_system_typeof`], reporting whether the subtree changed.
    async fn resolve_system_typeof_node(
        &self,
        session: &Session,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), EmulatorError> {
        let children = plan
            .inputs()
            .iter()
            .map(|input| (**input).clone())
            .collect::<Vec<_>>();
        let mut inputs = Vec::with_capacity(children.len());
        let mut changed = false;
        for child in children {
            let (resolved, child_changed) =
                Box::pin(self.resolve_system_typeof_node(session, child)).await?;
            changed |= child_changed;
            inputs.push(resolved);
        }
        let expressions = plan.expressions();
        let typed_by = inputs
            .first()
            .map(|input| Arc::clone(input.schema()))
            .or_else(|| Some(Arc::clone(plan.schema())));
        let derived_from = inputs.first();
        let mut rewritten = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let (expression, expression_changed) = self
                .resolve_typeof_expression(session, expression, typed_by.as_deref(), derived_from)
                .await?;
            changed |= expression_changed;
            rewritten.push(expression);
        }
        if !changed {
            return Ok((plan, false));
        }
        let plan = plan
            .with_new_exprs(rewritten, inputs)
            .map_err(EmulatorError::from)?;
        Ok((plan, true))
    }

    /// The declared `VARCHAR(n)` a text function passes through or derives, or
    /// `None` when the length is not knowable from the argument types.
    async fn argument_text_length(
        &self,
        session: &Session,
        rule: TextLengthRule,
        arguments: &[LogicalExpr],
    ) -> Option<SnowflakeType> {
        match rule {
            TextLengthRule::Same(index) => {
                let length = self
                    .argument_declared_length(session, arguments, index)
                    .await?;
                Some(SnowflakeType::Text {
                    length: Some(length),
                })
            }
            TextLengthRule::Triple(index) => {
                let length = self
                    .argument_declared_length(session, arguments, index)
                    .await?;
                Some(SnowflakeType::Text {
                    length: Some(length.saturating_mul(3)),
                })
            }
            TextLengthRule::Sum => {
                let mut total = 0u64;
                for index in 0..arguments.len() {
                    let length = self
                        .argument_declared_length(session, arguments, index)
                        .await?;
                    total = total.saturating_add(length);
                }
                Some(SnowflakeType::Text {
                    length: Some(total),
                })
            }
        }
    }

    /// The declared `VARCHAR` length of one argument, resolving through the
    /// engine's own type rules so a nested call keeps its length.
    async fn argument_declared_length(
        &self,
        session: &Session,
        arguments: &[LogicalExpr],
        index: usize,
    ) -> Option<u64> {
        let argument = arguments.get(index)?.clone();
        let declared = Box::pin(self.declared_expression(session, &argument)).await?;
        match declared.snowflake_type {
            SnowflakeType::Text { length } => length,
            _ => None,
        }
    }

    /// Rewrite every `sf_system_typeof` call inside one expression, reporting
    /// whether anything changed.
    ///
    /// The arguments are resolved first (the resolution is async, the tree walk
    /// is not) and keyed by their rendered text: the same argument expression
    /// has the same type everywhere in a plan.
    async fn resolve_typeof_expression(
        &self,
        session: &Session,
        expression: LogicalExpr,
        schema: Option<&DFSchema>,
        // The node's input, which types a column reference naming a derived column
        // (an aggregate's output, say).
        derived_from: Option<&LogicalPlan>,
    ) -> Result<(LogicalExpr, bool), EmulatorError> {
        use datafusion::common::tree_node::{Transformed, TreeNode};

        let mut arguments: Vec<LogicalExpr> = Vec::new();
        expression
            .clone()
            .transform_up(|expr| {
                if let LogicalExpr::ScalarFunction(function) = &expr
                    && function.func.name() == type_rewrite::FUNCTION
                    && function.args.len() == 1
                {
                    arguments.push(function.args[0].clone());
                }
                Ok(Transformed::no(expr))
            })
            .map_err(EmulatorError::from)?;
        if arguments.is_empty() {
            return Ok((expression, false));
        }

        let mut resolved: HashMap<String, String> = HashMap::new();
        for argument in arguments {
            let key = argument.to_string();
            if resolved.contains_key(&key) {
                continue;
            }
            let bare = strip_aliases(&argument);
            let declared = Box::pin(self.declared_expression(session, &argument)).await;
            let declared = match declared {
                Some(declared) => Some(declared.snowflake_type),
                // `SYSTEM$TYPEOF(SUM(x))` reaches here as a reference to the
                // aggregate's output column, which no table owns; the input's own
                // declared type answers it.
                None => match (bare, derived_from) {
                    (LogicalExpr::Column(column), Some(input)) => {
                        match input
                            .schema()
                            .fields()
                            .iter()
                            .position(|field| field.name() == &column.name)
                        {
                            Some(position) => {
                                Box::pin(self.declared_from_plan(session, input, position))
                                    .await
                                    .map(|declared| declared.snowflake_type)
                            }
                            None => None,
                        }
                    }
                    _ => None,
                },
            };
            let declared = match declared {
                Some(declared) => Some(declared),
                None => match bare {
                    // An aggregate's type comes from its own family, and its
                    // arguments are typed against the aggregate's *input*, not
                    // against the projection's schema (which holds the
                    // aggregate's output column, not the source columns).
                    LogicalExpr::AggregateFunction(function) => {
                        let aggregate_schema = derived_from.map(|input| match input {
                            LogicalPlan::Aggregate(aggregate) => aggregate.input.schema(),
                            other => other.schema(),
                        });
                        aggregate_schema
                            .and_then(|schema| aggregate_function_type(function, schema))
                    }
                    _ => None,
                },
            };
            // A literal's storage class follows the magnitude of the value *as
            // the declared type stores it* (live: `SYSTEM$TYPEOF(10000)` is
            // `NUMBER(5,0)[SB2]`), so a trailing zero the literal was written
            // with does not widen it: `2.50` is `NUMBER(2,1)`, whose scaled form
            // is 25. A column read has no value here and reports the narrowest
            // class.
            let scaled =
                constant_scaled_value(&argument).and_then(|(value, scale)| match &declared {
                    Some(SnowflakeType::Number { scale: target, .. }) => {
                        rescale_decimal(value, scale, i32::from(*target))
                    }
                    _ => Some(value),
                });
            let text = match declared {
                Some(snowflake_type) => snowflake_type.system_typeof_at(scaled),
                None => match schema.map(|schema| argument.get_type(schema)) {
                    Some(Ok(data_type)) => type_rewrite::typeof_arrow_type_at(&data_type, scaled)?,
                    Some(Err(error)) => {
                        // Answering from a guess would be worse than leaving the
                        // runtime fallback; log and keep the call.
                        tracing::debug!("SYSTEM$TYPEOF({key}) left unresolved: {error}");
                        continue;
                    }
                    None => continue,
                },
            };
            resolved.insert(key, text);
        }
        if resolved.is_empty() {
            return Ok((expression, false));
        }

        let transformed = expression
            .transform_up(|expr| {
                let LogicalExpr::ScalarFunction(function) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                if function.func.name() != type_rewrite::FUNCTION || function.args.len() != 1 {
                    return Ok(Transformed::no(expr));
                }
                let argument = function.args[0].to_string();
                let Some(text) = resolved.get(&argument) else {
                    return Ok(Transformed::no(expr));
                };
                // Keep the call's own text as the output name, like Snowflake
                // (it also keeps two casts of different arguments from
                // colliding as duplicate column names).
                Ok(Transformed::yes(
                    LogicalExpr::Literal(ScalarValue::Utf8(Some(text.clone())), None)
                        .alias(format!("SYSTEM$TYPEOF({argument})")),
                ))
            })
            .map_err(EmulatorError::from)?;
        Ok((transformed.data, transformed.transformed))
    }

    /// Collect the declared type of every column the statement mentions.
    ///
    /// Two rewrites need it and they read it from one catalog pass: the
    /// semi-structured rewriter recognises bare semi-structured columns, and the
    /// boolean rewriter has to know which names are already BOOLEAN. Generic over
    /// the node rather than taking a `Statement`, so the `INSERT`/`UPDATE`/`MERGE`
    /// write rewrites can hand their own clause in instead of re-wrapping it.
    pub(crate) async fn column_context<T>(
        &self,
        session: &Session,
        statement: &T,
    ) -> (json_rewrite::JsonContext, bool_rewrite::BoolContext)
    where
        T: datafusion::sql::sqlparser::ast::Visit,
    {
        let mut relations = Vec::new();
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            relations.push(name.clone());
            std::ops::ControlFlow::<()>::Continue(())
        });
        let mut columns = Vec::new();
        let mut typed = Vec::new();
        let mut names_by_relation = Vec::new();
        for name in relations {
            // Stage tables are registered in the session context rather than the
            // catalog, and their `$1` column is semi-structured for JSON files.
            let relation = ast_helpers::object_name_parts(&name).join(".");
            if let Ok(provider) = session.context.table_provider(relation).await
                && let Some(variant) = stage_scan::variant_columns(provider.as_ref())
            {
                let names = variant.clone();
                columns.extend(
                    variant
                        .into_iter()
                        .map(|name| (name, crate::model::types::SnowflakeType::Variant)),
                );
                names_by_relation.push((ast_helpers::last_ident_key(&name), names));
                continue;
            }
            let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                continue;
            };
            let Some(provider) = self
                .lookup_table_provider(session, &database, &schema, &table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            columns.extend(
                provider_table
                    .columns()
                    .iter()
                    .filter(|column| {
                        crate::model::types::is_semi_structured(&column.snowflake_type)
                    })
                    .map(|column| (column.name.clone(), column.snowflake_type.clone())),
            );
            names_by_relation.push((
                ast_helpers::last_ident_key(&name),
                provider_table
                    .columns()
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
            ));
            typed.extend(
                provider_table
                    .columns()
                    .iter()
                    .map(|column| (column.name.clone(), column.snowflake_type.clone())),
            );
        }
        let mut json = json_rewrite::JsonContext::with_types(columns);
        for (relation, names) in names_by_relation {
            json.insert_relation_names(&relation, names);
        }
        (json, bool_rewrite::BoolContext::new(typed))
    }
}

/// The stored integer form of a constant expression and its scale, which is what
/// `SYSTEM$TYPEOF`'s `SB` class follows: `10000` is `(10000, 0)`, `1.25` at
/// scale 2 is `(125, 2)`, and `1.35::NUMBER(13,12)` is `(1350000000000, 12)`.
///
/// A `CAST` of a literal is folded by the planner but is still a `Cast` node
/// here, so the rescale is applied explicitly.
/// Strip the aliases around an expression, which a rewritten aggregate carries
/// (`COUNT(*)` arrives as `Alias(count(Int64(1)), "COUNT(*)")`).
fn strip_aliases(expr: &LogicalExpr) -> &LogicalExpr {
    let mut current = expr;
    while let LogicalExpr::Alias(alias) = current {
        current = &alias.expr;
    }
    current
}

fn constant_scaled_value(expr: &LogicalExpr) -> Option<(i128, i32)> {
    match expr {
        LogicalExpr::Literal(value, _) => match value {
            ScalarValue::Decimal128(Some(scaled), _, scale) => Some((*scaled, i32::from(*scale))),
            other => literal_scaled_value(other).map(|scaled| (scaled, 0)),
        },
        LogicalExpr::Cast(cast) => {
            let (scaled, scale) = constant_scaled_value(&cast.expr)?;
            let DataType::Decimal128(_, target) = cast.field.data_type() else {
                return None;
            };
            rescale_decimal(scaled, scale, i32::from(*target))
                .map(|scaled| (scaled, i32::from(*target)))
        }
        _ => None,
    }
}

/// Move a scaled integer from one scale to another, rounding half away from zero
/// when the scale shrinks (Snowflake's decimal rounding).
fn rescale_decimal(scaled: i128, from: i32, to: i32) -> Option<i128> {
    if to >= from {
        let factor = 10i128.checked_pow(u32::try_from(to - from).ok()?)?;
        return scaled.checked_mul(factor);
    }
    let divisor = 10i128.checked_pow(u32::try_from(from - to).ok()?)?;
    let half = divisor / 2;
    let rounded = if scaled >= 0 {
        scaled.checked_add(half)?
    } else {
        scaled.checked_sub(half)?
    };
    Some(rounded / divisor)
}

/// The literal's stored integer form, which is what `SYSTEM$TYPEOF`'s `SB`
/// class follows: `10000` is 10000 and `1.25` at scale 2 is 125.
fn literal_scaled_value(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Int16(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Int32(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Int64(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt8(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt16(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt32(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt64(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Decimal128(Some(item), _, _) => Some(*item),
        _ => None,
    }
}

/// The Snowflake type of a literal, which is the literal's own shape rather than
/// the planner's default.
fn literal_value_type(value: &ScalarValue) -> Option<SnowflakeType> {
    let number = |precision: u8, scale: u8| SnowflakeType::Number { precision, scale };
    match value {
        ScalarValue::Int8(_)
        | ScalarValue::Int16(_)
        | ScalarValue::Int32(_)
        | ScalarValue::Int64(_)
        | ScalarValue::UInt8(_)
        | ScalarValue::UInt16(_)
        | ScalarValue::UInt32(_)
        | ScalarValue::UInt64(_)
        | ScalarValue::Decimal128(_, _, _) => match num_semantics::literal_scalar_scale(value) {
            Some((precision, scale)) => Some(number(precision, scale)),
            None => Some(number(MAX_PRECISION, 0)),
        },
        ScalarValue::Float32(_) | ScalarValue::Float64(_) => Some(SnowflakeType::Float),
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => Some(SnowflakeType::Text {
            length: Some(
                u64::try_from(text.chars().count().max(1)).unwrap_or(MAX_PRECISION.into()),
            ),
        }),
        ScalarValue::Utf8(None) | ScalarValue::LargeUtf8(None) | ScalarValue::Utf8View(None) => {
            Some(SnowflakeType::Text { length: Some(1) })
        }
        ScalarValue::Boolean(_) => Some(SnowflakeType::Boolean),
        ScalarValue::Date32(_) | ScalarValue::Date64(_) => Some(SnowflakeType::Date),
        _ => None,
    }
}

/// How a text function's declared `VARCHAR(n)` relates to its arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextLengthRule {
    /// The argument at this index, unchanged.
    Same(usize),
    /// Three times the argument at this index, Snowflake's headroom for a
    /// character that expands to several bytes.
    Triple(usize),
    /// The sum of every argument's length (`||`, `CONCAT`).
    Sum,
}

fn text_length_rule(name: &str) -> Option<TextLengthRule> {
    Some(match name {
        "sf_str_substr" | "sf_str_left" | "sf_str_right" | "sf_str_split_part" | "trim"
        | "ltrim" | "rtrim" | "btrim" | "lower" | "substr" | "substring" => TextLengthRule::Same(0),
        "upper" | "sf_str_initcap" | "initcap" => TextLengthRule::Triple(0),
        "sf_str_concat" | "concat" => TextLengthRule::Sum,
        _ => return None,
    })
}

/// The declared type of one aggregate call, which every aggregate family owns
/// for itself and which the numeric ones derive from the argument.
fn aggregate_function_type(
    function: &datafusion::logical_expr::expr::AggregateFunction,
    schema: &DFSchema,
) -> Option<SnowflakeType> {
    let name = function.func.name();
    // The array aggregates return ARRAY whatever their argument is.
    if let Some(snowflake_type) = array_udf::aggregate_type(name) {
        return Some(snowflake_type);
    }
    if let Some(snowflake_type) = agg_udf::aggregate_type(name, function.params.args.len()) {
        return Some(snowflake_type);
    }
    if let Some(snowflake_type) = agg_sketch::aggregate_type(name) {
        return Some(snowflake_type);
    }
    // `OBJECT_AGG` is the semi-structured aggregate.
    if let Some(snowflake_type) = json_udf::function_type(name) {
        return Some(snowflake_type);
    }
    // The aggregates whose declared type is fixed or derived from the *argument
    // type* rather than from a family rule above.
    if let Some(argument_type) = function
        .params
        .args
        .first()
        .and_then(|argument| argument.get_type(schema).ok())
    {
        match name.to_ascii_lowercase().as_str() {
            "sf_agg_bit_and" | "sf_agg_bit_or" | "sf_agg_bit_xor" => {
                return Some(SnowflakeType::Number {
                    precision: agg_udf::integer_digits(&argument_type),
                    scale: 0,
                });
            }
            "sf_agg_skew" => return Some(SnowflakeType::Float),
            "sf_agg_kurtosis" => {
                return Some(
                    if matches!(argument_type, DataType::Float32 | DataType::Float64) {
                        SnowflakeType::Float
                    } else {
                        SnowflakeType::Number {
                            precision: crate::model::types::MAX_PRECISION,
                            scale: 12,
                        }
                    },
                );
            }
            "sf_codec_hash_agg" => {
                return Some(SnowflakeType::Number {
                    precision: 19,
                    scale: 0,
                });
            }
            _ => {}
        }
    }
    // `COUNT` and `COUNT_IF` are counters, not derived from their argument
    // (live: `COUNT(*)` and `COUNT(x)` are `NUMBER(18,0)`, `COUNT_IF` is
    // `NUMBER(13,0)`).
    if name.eq_ignore_ascii_case("count") {
        return Some(SnowflakeType::Number {
            precision: 18,
            scale: 0,
        });
    }
    if name.eq_ignore_ascii_case("sf_agg_count_if") {
        return Some(SnowflakeType::Number {
            precision: 13,
            scale: 0,
        });
    }
    numeric_aggregate_type(name, function.params.args.first()?, schema)
}

/// Whether the aggregate returns the type of its first argument.
fn keeps_argument_type(name: &str) -> bool {
    ["min", "max", "any_value", "first_value", "last_value"]
        .iter()
        .any(|candidate| name.eq_ignore_ascii_case(candidate))
}

/// Whether the call's second argument is the fractional precision of a cast.
fn carries_cast_precision(name: &str) -> bool {
    [
        "sf_dt_to_timestamp_ntz",
        "sf_dt_try_to_timestamp_ntz",
        "sf_dt_to_timestamp_ltz",
        "sf_dt_try_to_timestamp_ltz",
        "sf_dt_to_time",
        "sf_dt_try_to_time",
    ]
    .iter()
    .any(|candidate| name.eq_ignore_ascii_case(candidate))
}

/// A `sf_dt_*` result type, narrowed to the precision the call asked for.
///
/// A cast to `TIMESTAMP_NTZ(p)` rides its precision along as the numeric second
/// argument, and live reports `TIMESTAMP_NTZ(p)[SB8]` for `p <= 7` — not the
/// default nine — so the declared type has to read that argument rather than the
/// function's default.
fn dt_function_type(name: &str, args: &[LogicalExpr]) -> Option<SnowflakeType> {
    let declared = dt_udf::function_type(name)?;
    // Only a *cast* rides its precision in the second argument. `TIME_FROM_PARTS`
    // and `TIMESTAMP_*_FROM_PARTS` take a minute and a month there, and reading
    // either as a precision would declare `TIME_FROM_PARTS(0, 100, 0)` as
    // `TIME(100)`.
    if !carries_cast_precision(name) {
        return Some(declared);
    }
    let precision = args.get(1).and_then(|argument| match argument {
        LogicalExpr::Literal(datafusion::common::ScalarValue::Int64(Some(value)), _) => {
            u8::try_from(*value).ok()
        }
        _ => None,
    });
    Some(match (declared, precision) {
        (SnowflakeType::TimestampNtz { .. }, Some(precision)) => {
            SnowflakeType::TimestampNtz { precision }
        }
        (SnowflakeType::TimestampLtz { .. }, Some(precision)) => {
            SnowflakeType::TimestampLtz { precision }
        }
        (SnowflakeType::TimestampTz { .. }, Some(precision)) => {
            SnowflakeType::TimestampTz { precision }
        }
        (SnowflakeType::Time { .. }, Some(precision)) => SnowflakeType::Time { precision },
        (declared, _) => declared,
    })
}

/// A text expression whose length is not known reports Snowflake's maximum
/// length (128 MB); the 16 MB default is the one a declared column carries.
fn expression_text_type(snowflake_type: SnowflakeType) -> SnowflakeType {
    match snowflake_type {
        SnowflakeType::Text { length: None } => SnowflakeType::Text {
            length: Some(MAX_VARCHAR_LENGTH),
        },
        other => other,
    }
}

fn is_text_arrow_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// The declared Snowflake type of `SUM`/`AVG`/`MEDIAN`/`PERCENTILE_CONT`, which
/// the argument decides.
///
/// `SUM` keeps the argument's scale where DataFusion widens the precision and
/// `AVG` adds six digits (docs example tables: `AVG(INT)` prints six decimals,
/// `AVG(DECIMAL(10,5))` prints eleven). `MEDIAN` and `PERCENTILE_CONT` declare
/// `s + 3` for a fixed-point argument (`functions/median` prints `20.00000` for
/// `DECIMAL(10,2)`); DataFusion keeps the input scale for the median and returns
/// a double for the percentile. Both the aggregate and the window form of these
/// functions report this type, so the two call sites share the rule.
fn numeric_aggregate_type(
    name: &str,
    argument: &LogicalExpr,
    schema: &DFSchema,
) -> Option<SnowflakeType> {
    let is_sum = name.eq_ignore_ascii_case("sum");
    let is_avg = name.eq_ignore_ascii_case("avg");
    let is_statistic =
        name.eq_ignore_ascii_case("median") || name.eq_ignore_ascii_case("percentile_cont");
    if !is_sum && !is_avg && !is_statistic {
        return None;
    }
    let data_type = match argument {
        LogicalExpr::Column(column) => schema
            .qualified_field_from_column(column)
            .ok()?
            .1
            .data_type()
            .clone(),
        // `AVG(a + b)` and friends: ask the planner for the argument's type
        // instead of giving up.
        other => other.get_type(schema).ok()?,
    };
    if matches!(data_type, DataType::Float32 | DataType::Float64) {
        return Some(SnowflakeType::Float);
    }
    // Live Snowflake derives all three from the argument's own precision and
    // scale (measured with `SYSTEM$TYPEOF`): `NUMBER(10,2)` gives `SUM` →
    // `NUMBER(22,2)`, `AVG` → `NUMBER(28,8)`, `MEDIAN`/`PERCENTILE_CONT` →
    // `NUMBER(13,5)` — that is `p + 12`, `p + 18` and `p + 3`, with the scale
    // `s`, `s + 6` and `s + 3`, all capped at 38.
    let (precision, scale) = match data_type {
        DataType::Decimal128(precision, scale) => {
            (precision, u8::try_from(scale.max(0)).unwrap_or(0))
        }
        _ => (crate::model::types::MAX_PRECISION, 0),
    };
    let (precision, scale) = if is_avg {
        (precision.saturating_add(18), scale.saturating_add(6))
    } else if is_statistic {
        (
            precision.saturating_add(3),
            agg_udf::statistics_scale(i8::try_from(scale).unwrap_or(i8::MAX)),
        )
    } else {
        (precision.saturating_add(12), scale)
    };
    Some(SnowflakeType::Number {
        precision: precision.min(crate::model::types::MAX_PRECISION),
        scale: scale
            .min(crate::model::types::MAX_SCALE)
            .min(precision.min(crate::model::types::MAX_PRECISION)),
    })
}
