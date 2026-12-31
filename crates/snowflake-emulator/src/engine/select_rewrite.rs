//! Snowflake query-syntax normalisation.
//!
//! DataFusion plans a subset of Snowflake's `SELECT` surface, and `sqlparser`'s
//! Snowflake dialect parses rather more than DataFusion can plan. Statements are
//! therefore normalised here, *before* the other rewrites, so that the planner
//! only ever sees syntax it understands:
//!
//! * `SELECT * RENAME ...` — expanded from the resolved row source.
//! * `ORDER BY ALL` — expanded to the select list, as documented in
//!   <https://docs.snowflake.com/en/sql-reference/constructs/order-by>.
//! * `TOP <n> [PERCENT] [WITH TIES]` and `FETCH ... [PERCENT|WITH TIES]` —
//!   rewritten to `LIMIT` or to a row-number wrapper.
//! * `MINUS` — Snowflake documents it as a synonym of `EXCEPT`
//!   (<https://docs.snowflake.com/en/sql-reference/operators-query>).
//! * `$<col_position>` — resolved against the `FROM` columns.
//! * `COLLATE` — accepted and dropped: the emulator has no collation support,
//!   so ordering stays byte-wise (documented in the README).
//!
//! The module also owns the column resolution the other rewrites need:
//! [`relation_columns`] answers "what columns does this row source produce?",
//! which is what wildcard expansion has to use instead of the base table's
//! catalog columns.

use super::ast_helpers::{last_ident_key, object_name_parts};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Fetch, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, LimitClause, NullTreatment, ObjectName, ObjectNamePart,
    OrderBy, OrderByExpr, OrderByKind, OrderByOptions, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, SetOperator, Statement, TableAlias, TableFactor,
    TableVersion, TableWithJoins, Top, TopQuantity, Value, Values, VisitMut, VisitorMut,
    WildcardAdditionalOptions, WindowSpec, WindowType, visit_expressions,
};
use datafusion::sql::sqlparser::ast::{
    CaseWhen, ConnectByKind, Cte, ExcludeSelectItem, ExprWithAlias, IlikeSelectItem, Join,
    JoinConstraint, JoinOperator, NullInclusion, PivotValueSource, RenameSelectItem,
    ReplaceSelectElement, SetQuantifier, TableAliasColumnDef, TableSample, TableSampleKind,
    TableSampleQuantity, TableSampleUnit, With,
};

use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::ast_helpers::factor_alias;

use crate::catalog::SnowflakeTable;
use crate::engine::session::Session;
use crate::engine::time_travel;
use crate::error::EmulatorError;
use crate::model::ident;
use crate::model::types::{HIDDEN_PREFIX, snowflake_name};

/// Columns of one row source, in the order `SELECT *` returns them.
#[derive(Debug, Clone, Default)]
pub struct Relation {
    /// Alias (or table name) that qualifies the columns, when there is one.
    pub qualifier: Option<String>,
    /// Storage keys, parallel to `displays`.
    pub columns: Vec<String>,
    /// Snowflake-visible spellings of `columns`: a quoted identifier keeps its
    /// case and an unquoted one folds to upper case.
    pub displays: Vec<String>,
}

/// The output columns of a `WITH` binding, in the two spellings a statement
/// needs: the plan's storage keys and the Snowflake-visible spellings.
#[derive(Debug, Clone, Default)]
struct CteColumns {
    keys: Vec<String>,
    displays: Vec<String>,
}

/// `WITH` bindings visible to the query being rewritten, plus the temporary
/// tables the rewrite registered (Time Travel versions, `RESULT_SCAN` payloads).
#[derive(Debug, Clone, Default)]
pub struct Scope {
    ctes: HashMap<String, CteColumns>,
    registered: Arc<Mutex<Vec<String>>>,
    /// The name the client sees for every output column whose storage name had to
    /// be made unique, keyed by the storage name (`query_names::unique_projection`).
    names: Arc<Mutex<HashMap<String, String>>>,
    /// The aliases the *user* wrote, captured before the rewrites invented their
    /// own: a repeated alias reports the spelling they chose.
    aliases: Arc<HashMap<String, String>>,
    /// Unique-name source for `__sfproj_<n>`, statement-wide.
    counter: Arc<Mutex<usize>>,
    /// For each row source, the output names that repeat in it: `qualifier` (or
    /// the empty string when it has none) → the spelling a reference would use →
    /// the name the client sees. A reference to one of those is ambiguous
    /// (`002028`), because the source has two columns under that name.
    ambiguous: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    /// How many views have been expanded, so a self-referencing view reports an
    /// error instead of recursing forever.
    view_depth: Arc<Mutex<usize>>,
}

impl Scope {
    fn new(aliases: HashMap<String, String>) -> Self {
        Self {
            aliases: Arc::new(aliases),
            ..Self::default()
        }
    }

    fn take_names(&self) -> HashMap<String, String> {
        std::mem::take(&mut *self.names.lock().expect("names lock"))
    }

    fn record_ambiguous(&self, qualifier: Option<&str>, repeated: HashMap<String, String>) {
        if repeated.is_empty() {
            return;
        }
        let key = qualifier.unwrap_or_default().to_lowercase();
        let mut ambiguous = self.ambiguous.lock().expect("ambiguity lock");
        ambiguous.insert(key, repeated);
    }

    /// The display name of a reference to `name` when one of `qualifiers` holds a
    /// repeated output column of that name.
    fn ambiguous_name(&self, qualifiers: &[String], name: &str) -> Option<String> {
        let ambiguous = self.ambiguous.lock().expect("ambiguity lock");
        let key = name.to_lowercase();
        qualifiers.iter().find_map(|qualifier| {
            ambiguous
                .get(qualifier)
                .and_then(|names| names.get(&key))
                .cloned()
        })
    }

    /// Columns of the `WITH` binding `name`, matched case-insensitively.
    pub fn cte_columns(&self, name: &str) -> Option<&Vec<String>> {
        self.ctes.get(&name.to_lowercase()).map(|cte| &cte.keys)
    }

    /// Snowflake-visible spellings of the `WITH` binding's columns.
    fn cte_displays(&self, name: &str) -> Option<&Vec<String>> {
        self.ctes.get(&name.to_lowercase()).map(|cte| &cte.displays)
    }

    fn enter_view(&self) -> Result<(), EmulatorError> {
        let mut depth = self.view_depth.lock().expect("view depth lock");
        *depth += 1;
        if *depth > 32 {
            return Err(EmulatorError::Sql(
                "view definitions are nested too deeply (or a view references itself)".to_string(),
            ));
        }
        Ok(())
    }

    fn leave_view(&self) {
        if let Ok(mut depth) = self.view_depth.lock() {
            *depth = depth.saturating_sub(1);
        }
    }

    fn register(&self, name: String) {
        self.registered
            .lock()
            .expect("registration lock")
            .push(name);
    }

    fn take_registered(&self) -> Vec<String> {
        std::mem::take(&mut *self.registered.lock().expect("registration lock"))
    }
}

/// Deregisters the temporary tables a rewrite registered, even when the query
/// fails half-way through.
pub struct TempTables {
    context: datafusion::execution::context::SessionContext,
    names: Vec<String>,
}

impl TempTables {
    pub fn new(
        context: datafusion::execution::context::SessionContext,
        names: Vec<String>,
    ) -> Self {
        Self { context, names }
    }
}

impl Drop for TempTables {
    fn drop(&mut self) {
        for name in &self.names {
            let _ = self.context.deregister_table(name.as_str());
        }
    }
}

/// `SELECT ... INTO :var` cannot even be parsed (the `:` binding is Snowflake
/// Scripting syntax), so it is recognised from the statement text.
pub fn select_into_variable(sql: &str) -> bool {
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
        match character {
            '\'' | '"' => {
                quote = Some(character);
                index += 1;
            }
            '-' if characters.get(index + 1) == Some(&'-') => {
                while index < characters.len() && characters[index] != '\n' {
                    index += 1;
                }
            }
            '/' if characters.get(index + 1) == Some(&'*') => {
                index += 2;
                while index + 1 < characters.len()
                    && !(characters[index] == '*' && characters[index + 1] == '/')
                {
                    index += 1;
                }
                index += 2;
            }
            _ if character.is_ascii_alphabetic() || character == '_' => {
                let start = index;
                while index < characters.len()
                    && (characters[index].is_ascii_alphanumeric() || characters[index] == '_')
                {
                    index += 1;
                }
                let word = characters[start..index].iter().collect::<String>();
                if word.eq_ignore_ascii_case("into") {
                    let mut lookahead = index;
                    while lookahead < characters.len() && characters[lookahead].is_whitespace() {
                        lookahead += 1;
                    }
                    if characters.get(lookahead) == Some(&':') {
                        return true;
                    }
                }
            }
            _ => index += 1,
        }
    }
    false
}

/// Snowflake resumes a query with `LIMIT <count> FROM '<query_id>'`
/// (<https://docs.snowflake.com/en/sql-reference/constructs/limit>). The emulator
/// keeps every result in memory, so the resumption clause carries no
/// information and is removed before parsing (sqlparser does not accept it).
///
/// A `SHOW` statement's `FROM` is **not** that clause: `SHOW … LIMIT n FROM
/// '<name>'` is the documented pagination cursor (`sql-reference/sql/show-tables`)
/// and has to reach the parser, so a statement whose head is `SHOW` is left alone.
pub fn strip_limit_from_clause(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    let mut quote: Option<char> = None;
    // Start of the statement being scanned, so `SHOW` is decided per statement.
    let mut statement_start = 0;
    while index < characters.len() {
        let character = characters[index];
        if let Some(open) = quote {
            output.push(character);
            if character == open {
                quote = None;
            }
            index += 1;
            continue;
        }
        if character == '\'' || character == '"' {
            quote = Some(character);
            output.push(character);
            index += 1;
            continue;
        }
        if character == ';' {
            output.push(character);
            index += 1;
            statement_start = index;
            continue;
        }
        let rest = &characters[index..];
        if starts_with_word(rest, "limit")
            && !statement_is_show(&characters[statement_start..index])
        {
            // Copy `LIMIT <count>` then drop an immediately following
            // `FROM '<query_id>'`.
            let mut cursor = index + "limit".len();
            while cursor < characters.len() && characters[cursor].is_whitespace() {
                cursor += 1;
            }
            while cursor < characters.len()
                && (characters[cursor].is_ascii_digit() || characters[cursor] == '.')
            {
                cursor += 1;
            }
            output.extend(characters[index..cursor].iter());
            let mut lookahead = cursor;
            while lookahead < characters.len() && characters[lookahead].is_whitespace() {
                lookahead += 1;
            }
            if starts_with_word(&characters[lookahead..], "from")
                && characters.get(lookahead + "from".len()) == Some(&' ')
                && characters.get(lookahead + "from".len() + 1) == Some(&'\'')
            {
                let mut after = lookahead + "from".len() + 2;
                while after < characters.len() && characters[after] != '\'' {
                    after += 1;
                }
                index = (after + 1).min(characters.len());
                continue;
            }
            index = cursor;
            continue;
        }
        output.push(character);
        index += 1;
    }
    output
}

/// Whether the statement text before `index` is a `SHOW` statement.
///
/// The head test runs on the comment-stripped text: a client that prefixes its
/// statement (`/* app */ SHOW TABLES …`) must still get its pagination cursor.
fn statement_is_show(prefix: &[char]) -> bool {
    let text: String = prefix.iter().collect();
    let text = super::variables::strip_comments(&text);
    let text = text.trim_start();
    let head: String = text
        .chars()
        .take_while(|character| character.is_ascii_alphabetic())
        .collect();
    head.eq_ignore_ascii_case("show")
}

fn starts_with_word(characters: &[char], word: &str) -> bool {
    if characters.len() < word.len() {
        return false;
    }
    let candidate = characters[..word.len()]
        .iter()
        .collect::<String>()
        .to_lowercase();
    if candidate != word {
        return false;
    }
    match characters.get(word.len()) {
        Some(character) => !character.is_ascii_alphanumeric() && *character != '_',
        None => true,
    }
}

/// What a statement's rewrites produced.
///
/// `registered` is the temporary tables a [`TempTables`] guard drops when the
/// statement ends; `names` is the client-visible name of each output column the
/// rewrite had to rename to keep a projection list unique.
pub struct Rewrites {
    pub registered: Vec<String>,
    pub names: HashMap<String, String>,
}

/// Rewrite every `SELECT` in a statement into planner-friendly syntax.
pub async fn rewrite_statement(
    session: &Session,
    statement: &mut Statement,
) -> Result<Rewrites, EmulatorError> {
    let scope = Scope::new(crate::model::ident::alias_display(statement));
    let outcome = match statement {
        Statement::Query(query) => rewrite_query(session, query, &scope).await,
        Statement::Insert(insert) => match insert.source.as_mut() {
            Some(source) => rewrite_query(session, source, &scope).await,
            None => Ok(()),
        },
        Statement::CreateTable(create) => match create.query.as_mut() {
            Some(query) => rewrite_query(session, query, &scope).await,
            None => Ok(()),
        },
        _ => Ok(()),
    };
    // A failed rewrite may still have registered tables; they are handed back so
    // the caller's guard can remove them.
    let rewrites = Rewrites {
        registered: scope.take_registered(),
        names: scope.take_names(),
    };
    outcome.map(|()| rewrites)
}

fn rewrite_query<'a>(
    session: &'a Session,
    query: &'a mut Query,
    outer_scope: &'a Scope,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>> {
    Box::pin(async move {
        let mut scope = outer_scope.clone();
        if let Some(with) = query.with.as_mut() {
            for cte in &mut with.cte_tables {
                let name = cte.alias.name.value.clone();
                let declared = declared_cte_columns(cte);
                // A CTE with a column list can refer to itself
                // (`WITH RECURSIVE r (n) AS (... FROM r ...)`, which is also how a
                // recursive view is stored), so its own name is in scope while its
                // body is rewritten. Without a column list the columns are only
                // known after the body has been rewritten.
                if !declared.is_empty() {
                    scope.ctes.insert(
                        name.to_lowercase(),
                        CteColumns {
                            keys: declared.clone(),
                            displays: declared_cte_displays(cte),
                        },
                    );
                }
                rewrite_query(session, &mut cte.query, &scope).await?;
                let repeated = name_output_columns(&scope, &mut cte.query)?;
                if declared.is_empty() {
                    // A declared list renames the columns, so the body's own
                    // repeats are not what the binding exposes.
                    scope.record_ambiguous(Some(&name), repeated);
                }
                let cte_columns = if declared.is_empty() {
                    query_output_spelled(session, &cte.query, &scope)
                        .await
                        .map(|(keys, displays)| CteColumns { keys, displays })
                        .unwrap_or_default()
                } else {
                    CteColumns {
                        keys: declared,
                        displays: declared_cte_displays(cte),
                    }
                };
                scope.ctes.insert(name.to_lowercase(), cte_columns);
            }
        }

        // The body is moved out so the query-level clauses (`ORDER BY`, `LIMIT`) can
        // be rewritten without aliasing the `SELECT` borrowed from it.
        let mut body =
            std::mem::replace(&mut *query.body, SetExpr::Select(Box::new(plain_select())));
        rewrite_set_expr(session, &mut body, &scope).await?;
        // A set operation's `ORDER BY` sees only its output columns, so a
        // qualified reference cannot name any of its branches' sources.
        if matches!(body, SetExpr::SetOperation { .. } | SetExpr::Query(_)) {
            reject_set_operation_order_by(query.order_by.as_ref())?;
        }
        // The query-level ordering names the select list, and `ORDER BY ALL` is
        // still a bare identifier here — it is expanded to positions below.
        if let SetExpr::Select(select) = &body
            && let Some(order_by) = query.order_by.as_ref()
            && let OrderByKind::Expressions(expressions) = &order_by.kind
        {
            reject_ambiguous_references(&scope, &source_qualifiers(select), expressions)?;
        }
        let mut consumed = false;
        if let SetExpr::Select(select) = &mut body {
            expand_order_by_all_wildcard(session, select, query.order_by.as_mut(), &scope).await;
            if !select.connect_by.is_empty() {
                let cte =
                    build_connect_by(session, select, query.order_by.as_mut(), &scope).await?;
                query.with = Some(match query.with.take() {
                    Some(mut with) => {
                        with.cte_tables.push(cte);
                        with
                    }
                    None => With {
                        with_token: AttachedToken::empty(),
                        recursive: true,
                        cte_tables: vec![cte],
                    },
                });
            }
            consumed = apply_top(session, query, select, &scope).await?;
            if !consumed {
                // `FETCH … PERCENT|WITH TIES` also replaces the query with a
                // row-number wrapper.
                consumed = apply_fetch(session, query, select, &scope).await?;
                if !consumed {
                    apply_order_by_all(select, query.order_by.as_mut())?;
                }
            }
        }
        if !consumed {
            if let SetExpr::Select(select) = &body {
                rewrite_order_by_positions(session, select, query, &scope).await;
            }
            if let SetExpr::Select(select) = &mut body {
                // After the row-limit wrappers: a `TOP ... PERCENT|WITH TIES`
                // wrapper has already copied the sort keys under hidden aliases.
                hoist_shadowed_order_by(session, select, query.order_by.as_mut(), &scope).await?;
            }
            *query.body = body;
        }
        // A subquery in an *expression* (a scalar subquery in the select list, a
        // predicate, `HAVING`) is not part of the `FROM`/set-operation walk, so it
        // would reach the planner unrewritten — a `LATERAL` inside one kept its
        // outer reference.
        if let SetExpr::Select(select) = &mut *query.body {
            rewrite_expression_subqueries(session, select, query.order_by.as_mut(), &scope).await?;
        }
        Ok(())
    })
}

/// Rewrite the queries a select's expressions carry: `(SELECT …)`, `IN (SELECT …)`
/// and `EXISTS (SELECT …)`.
///
/// The clauses are walked twice in the same order — once to collect each subquery,
/// once to put its rewritten form back — because rewriting is async and the
/// traversal is not. A subquery's own inner subqueries are not collected here:
/// rewriting it recurses into them.
async fn rewrite_expression_subqueries(
    session: &Session,
    select: &mut Select,
    order_by: Option<&mut OrderBy>,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let mut found = Vec::new();
    collect_expression_subqueries(select, order_by.as_deref(), &mut found);
    if found.is_empty() {
        return Ok(());
    }
    let mut rewritten = Vec::with_capacity(found.len());
    for mut query in found {
        Box::pin(rewrite_query(session, &mut query, scope)).await?;
        rewritten.push(query);
    }
    let mut queue = rewritten.into_iter();
    overwrite_expression_subqueries(select, order_by, &mut queue);
    Ok(())
}

/// The clauses whose expressions can carry a subquery.
fn select_expression_slices(select: &mut Select) -> Vec<&mut Expr> {
    let mut expressions = Vec::new();
    for item in &mut select.projection {
        match item {
            SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => {
                expressions.push(expr)
            }
            _ => {}
        }
    }
    expressions.extend(select.selection.iter_mut());
    if let GroupByExpr::Expressions(group_by, _) = &mut select.group_by {
        expressions.extend(group_by.iter_mut());
    }
    expressions.extend(select.having.iter_mut());
    expressions.extend(select.qualify.iter_mut());
    expressions
}

fn collect_expression_subqueries(
    select: &Select,
    order_by: Option<&OrderBy>,
    out: &mut Vec<Query>,
) {
    let mut select = select.clone();
    let mut order_by = order_by.cloned();
    struct Collect<'a> {
        out: &'a mut Vec<Query>,
        nested: usize,
    }
    impl VisitorMut for Collect<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nested += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nested -= 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            // `nested` is the depth *before* this expression's own query, so a
            // top-level subquery is the one at zero.
            if self.nested > 0 {
                return ControlFlow::Continue(());
            }
            match expr {
                Expr::Subquery(query) => self.out.push((**query).clone()),
                Expr::InSubquery { subquery, .. } => self.out.push((**subquery).clone()),
                Expr::Exists { subquery, .. } => self.out.push((**subquery).clone()),
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut collect = Collect { out, nested: 0 };
    for expression in select_expression_slices(&mut select) {
        let _ = expression.visit(&mut collect);
    }
    if let Some(order_by) = order_by.as_mut() {
        let _ = order_by.visit(&mut collect);
    }
}

fn overwrite_expression_subqueries(
    select: &mut Select,
    order_by: Option<&mut OrderBy>,
    queue: &mut std::vec::IntoIter<Query>,
) {
    struct Overwrite<'a> {
        queue: &'a mut std::vec::IntoIter<Query>,
        nested: usize,
    }
    impl VisitorMut for Overwrite<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nested += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nested -= 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.nested > 0 {
                return ControlFlow::Continue(());
            }
            // Only a subquery node consumes the next rewritten query: this pass
            // visits every expression at this depth, in the order the collecting
            // pass saw them.
            if !matches!(
                expr,
                Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }
            ) {
                return ControlFlow::Continue(());
            }
            let Some(next) = self.queue.next() else {
                return ControlFlow::Continue(());
            };
            match expr {
                Expr::Subquery(query) => **query = next,
                Expr::InSubquery { subquery, .. } => **subquery = next,
                Expr::Exists { subquery, .. } => **subquery = next,
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut overwrite = Overwrite { queue, nested: 0 };
    for expression in select_expression_slices(select) {
        let _ = expression.visit(&mut overwrite);
    }
    if let Some(order_by) = order_by {
        let _ = order_by.visit(&mut overwrite);
    }
}

async fn rewrite_set_expr(
    session: &Session,
    body: &mut SetExpr,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    match body {
        SetExpr::Select(select) => rewrite_select(session, select, scope).await,
        SetExpr::SetOperation {
            op, left, right, ..
        } => {
            if matches!(op, SetOperator::Minus) {
                *op = SetOperator::Except;
            }
            Box::pin(rewrite_set_expr(session, left, scope)).await?;
            Box::pin(rewrite_set_expr(session, right, scope)).await
        }
        SetExpr::Query(query) => Box::pin(rewrite_query(session, query, scope)).await,
        SetExpr::Values(_) => Ok(()),
        _ => Ok(()),
    }
}

async fn rewrite_select(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    // First, before `rewrite_from`/`flatten_rewrite` consume a row source's
    // alias: `QUALIFY` is a reserved word
    // (`sql-reference/reserved-keywords`), so it cannot name anything.
    reject_reserved_aliases(select)?;
    // `AGG(<metric>)` over a semantic view names the metric's expanded column.
    // This runs before `rewrite_from`, which replaces the factor with a derived
    // table and would hide the semantic view from the check.
    super::semantic_view::rewrite_metric_aggregates(select);
    let hoisted = rewrite_from(session, &mut select.from, scope).await?;
    rewrite_lateral_join(session, select, scope).await?;
    // Before the hoisted filters are merged in: those are this pass's own
    // predicates, written against the row sources rather than the select list.
    resolve_where_aliases(session, select, scope).await;
    if !hoisted.is_empty() {
        let combined = hoisted.into_iter().reduce(|left, right| {
            binary(
                Expr::Nested(Box::new(left)),
                BinaryOperator::And,
                Expr::Nested(Box::new(right)),
            )
        });
        select.selection = Some(match select.selection.take() {
            Some(existing) => binary(
                Expr::Nested(Box::new(existing)),
                BinaryOperator::And,
                Expr::Nested(Box::new(combined.expect("hoisted filters"))),
            ),
            None => combined.expect("hoisted filters"),
        });
    }
    rewrite_generator_sequence(select);
    rewrite_asof_join(select).await?;
    reject_select_into(select)?;
    // Before the wildcard expansion: an expanded `*` names a row source's storage
    // columns, which a repeated name is not addressable by, so it is not a
    // reference the user wrote.
    reject_ambiguous_select(select, scope)?;
    expand_wildcards(session, select, scope).await?;
    // `HLL(*)`, `MINHASH(k, *)` and `HASH_AGG(*)` need the same column list, and
    // they can only be expanded once `SELECT *` has been.
    super::agg_wildcard::expand_aggregate_wildcards(
        session,
        &select.from,
        &mut select.projection,
        scope,
    )
    .await?;
    expand_object_construct_wildcards(session, select, scope).await?;
    expand_hash_wildcards(session, select, scope).await?;
    rewrite_column_positions(session, select, scope).await?;
    Ok(())
}

async fn rewrite_from(
    session: &Session,
    from: &mut Vec<TableWithJoins>,
    scope: &Scope,
) -> Result<Vec<Expr>, EmulatorError> {
    hoist_lateral_joins(from)?;
    let filters = Vec::new();
    for element in from.iter_mut() {
        rewrite_factor(session, &mut element.relation, scope).await?;
        for join in &mut element.joins {
            rewrite_factor(session, &mut join.relation, scope).await?;
        }
    }
    Ok(filters)
}

// ---------------------------------------------------------------------------
// WHERE and the select list
// ---------------------------------------------------------------------------

/// `WHERE` reads the select list as lateral aliases: a bare name means a row
/// source's column when one has that name, and the projection aliased to it
/// otherwise, whose expression takes the name's place. Snowflake documents the
/// form from the select list's side — the alias is defined in the `SELECT` list
/// and filtered on in the predicate
/// (<https://docs.snowflake.com/en/user-guide/snowflake-cortex/vector-embeddings>)
/// — and from the other side it warns against aliasing a column with the name of
/// another column the query references ("Do not assign a column alias that is the
/// same as the name of another column referenced in the query",
/// <https://docs.snowflake.com/en/sql-reference/sql/select>), so a row source's
/// column is what such a name denotes.
///
/// DataFusion resolves the projection aliases of `GROUP BY`, `HAVING`, `QUALIFY`
/// and `ORDER BY` (and removes a row source's own column names from that map for
/// `GROUP BY`), but plans `WHERE` against the row sources alone, so the predicate
/// is written out here.
///
/// This runs before the boolean, semi-structured, string, aggregate and window
/// passes, so a substituted expression is rewritten exactly like the projection
/// it was copied from. Only the aliases written as `<expr> AS <name>` are read —
/// the names `* RENAME` and `* REPLACE` give a column appear when the wildcard
/// is expanded, which is after this pass. Two more cases are left alone: a name
/// inside a subquery belongs to that subquery, and a `SELECT` with a row source
/// whose columns cannot be known before planning keeps its predicate as written.
async fn resolve_where_aliases(session: &Session, select: &mut Select, scope: &Scope) {
    let mut aliases: HashMap<String, Expr> = select
        .projection
        .iter()
        .filter_map(|item| match item {
            // `SELECT … AS <alias>`. A repeated alias keeps the last one, as
            // DataFusion's own alias map does for the other clauses.
            SelectItem::ExprWithAlias { expr, alias } => {
                Some((alias.value.to_lowercase(), expr.clone()))
            }
            _ => None,
        })
        .collect();
    if aliases.is_empty() || select.selection.is_none() {
        return;
    }
    let Some(columns) = where_source_columns(session, select, scope).await else {
        return;
    };
    // A row source's own column wins.
    aliases.retain(|name, _| !columns.contains(name));
    if aliases.is_empty() {
        return;
    }
    let Some(predicate) = select.selection.as_mut() else {
        return;
    };
    let _ = predicate.visit(&mut WhereAliases {
        aliases: &aliases,
        nesting: 0,
    });
}

/// The names this `SELECT`'s row sources expose, lower-cased, or `None` when one
/// of them has no columns this pass can know before planning (an `UNNEST`, a
/// `JSON_TABLE`, a table function other than the three
/// [`super::flatten_rewrite`] rewrites).
///
/// A name that is one of these must not be substituted: it is the column, not the
/// alias. `None` therefore keeps the whole predicate as written, which leaves the
/// plan to fail the way it did before rather than resolving a name against the
/// wrong source.
async fn where_source_columns(
    session: &Session,
    select: &Select,
    scope: &Scope,
) -> Option<HashSet<String>> {
    let mut names = HashSet::new();
    for element in &select.from {
        let factors = std::iter::once(&element.relation)
            .chain(element.joins.iter().map(|join| &join.relation));
        for factor in factors {
            let columns = match Box::pin(relation_columns(session, factor, scope)).await {
                Some(relation) => relation.columns,
                // `FLATTEN`, `SPLIT_TO_TABLE` and `STRTOK_SPLIT_TO_TABLE` are
                // derived tables only after their own rewrite, which knows the
                // columns they will expose.
                None => super::flatten_rewrite::row_source_columns(factor)?,
            };
            names.extend(columns.into_iter().map(|name| name.to_lowercase()));
        }
    }
    Some(names)
}

struct WhereAliases<'a> {
    aliases: &'a HashMap<String, Expr>,
    /// How many queries in the predicate the walk is inside. A name there is
    /// resolved by that subquery's own `FROM` (and its own select list), so the
    /// outer aliases do not reach it.
    nesting: usize,
}

impl VisitorMut for WhereAliases<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.nesting += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }

    /// After the children, so the copy of the projection this installs is not
    /// walked again: the names inside it are the select list's own.
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.nesting > 0 {
            return ControlFlow::Continue(());
        }
        let Expr::Identifier(ident) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(expression) = self.aliases.get(&ident.value.to_lowercase()) else {
            return ControlFlow::Continue(());
        };
        // The name stood for one operand, so its expression goes in one:
        // `a + 1 AS b … WHERE b * 2` has to stay `(a + 1) * 2`.
        *expr = Expr::Nested(Box::new(expression.clone()));
        ControlFlow::Continue(())
    }
}

/// `JOIN LATERAL FLATTEN(...)` is a lateral table function, which DataFusion only
/// accepts in the `FROM` list. It is hoisted into its own row source; an `ON`
/// condition becomes a filter, which is equivalent for a lateral function.
fn hoist_lateral_joins(from: &mut Vec<TableWithJoins>) -> Result<(), EmulatorError> {
    let mut hoisted = Vec::new();
    for element in from.iter_mut() {
        let mut kept = Vec::with_capacity(element.joins.len());
        for join in std::mem::take(&mut element.joins) {
            if !is_lateral_table_function(&join.relation) {
                kept.push(join);
                continue;
            }
            // A table function is a row source, not a join partner: live answers a
            // join predicate on one with `000002`, and the comma form is the spelling
            // it documents (`sql-reference/constructs/join-lateral`).
            if !matches!(join_constraint(&join.join_operator), JoinConstraint::None) {
                return Err(EmulatorError::Compile {
                    code: "000002",
                    sql_state: "0A000",
                    message: "Unsupported feature 'lateral table function called with OUTER JOIN \
                              syntax or a join predicate (ON clause)'"
                        .to_string(),
                });
            }
            hoisted.push(join.relation);
        }
        element.joins = kept;
    }
    from.extend(hoisted.into_iter().map(|relation| TableWithJoins {
        relation,
        joins: Vec::new(),
    }));
    Ok(())
}

fn join_constraint(operator: &JoinOperator) -> &JoinConstraint {
    match operator {
        JoinOperator::Join(constraint)
        | JoinOperator::Inner(constraint)
        | JoinOperator::Left(constraint)
        | JoinOperator::LeftOuter(constraint)
        | JoinOperator::Right(constraint)
        | JoinOperator::RightOuter(constraint)
        | JoinOperator::FullOuter(constraint)
        | JoinOperator::CrossJoin(constraint)
        | JoinOperator::Semi(constraint)
        | JoinOperator::LeftSemi(constraint)
        | JoinOperator::RightSemi(constraint)
        | JoinOperator::Anti(constraint)
        | JoinOperator::LeftAnti(constraint)
        | JoinOperator::RightAnti(constraint)
        | JoinOperator::AsOf { constraint, .. } => constraint,
        // Apply/array/straight joins carry no `ON` clause this rewrite uses.
        _ => &JoinConstraint::None,
    }
}

fn is_lateral_table_function(factor: &TableFactor) -> bool {
    let name = match factor {
        TableFactor::Function { name, .. } => last_ident_key(name),
        TableFactor::TableFunction {
            expr: Expr::Function(function),
            ..
        } => last_ident_key(&function.name),
        _ => return false,
    };
    super::flatten_rewrite::row_source_outputs(&name).is_some()
}

fn rewrite_factor<'a>(
    session: &'a Session,
    factor: &'a mut TableFactor,
    scope: &'a Scope,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>> {
    Box::pin(async move {
        match factor {
            _ if table_sample(factor).is_some() => rewrite_sample(session, factor, scope).await,
            TableFactor::Table { .. } => {
                if has_version_clause(factor) && is_view_reference(session, factor).await {
                    return Err(EmulatorError::Unsupported(
                        "Time Travel on a view is not supported; query the underlying tables \
                         with AT/BEFORE instead"
                            .to_string(),
                    ));
                }
                if expand_view(session, factor, scope).await? {
                    return Ok(());
                }
                match factor {
                    TableFactor::Table { version, .. } if version.is_some() => {
                        rewrite_time_travel(session, factor, scope).await
                    }
                    TableFactor::Table { name, .. } => {
                        *name = resolve_identifier_function(name)?;
                        Ok(())
                    }
                    _ => Ok(()),
                }
            }
            TableFactor::TableFunction { .. } => {
                rewrite_table_function(session, factor, scope).await
            }
            TableFactor::Pivot { .. } => rewrite_pivot(session, factor, scope).await,
            TableFactor::Unpivot { .. } => rewrite_unpivot(session, factor, scope).await,
            TableFactor::MatchRecognize { .. } => {
                rewrite_match_recognize(session, factor, scope).await
            }
            TableFactor::SemanticView { .. } => {
                crate::engine::semantic_view::expand(session, factor).await
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                rewrite_query(session, subquery, scope).await?;
                let repeated = name_output_columns(scope, subquery)?;
                scope.record_ambiguous(
                    alias.as_ref().map(|alias| alias.name.value.as_str()),
                    repeated,
                );
                Ok(())
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                rewrite_factor(session, &mut table_with_joins.relation, scope).await?;
                for join in &mut table_with_joins.joins {
                    rewrite_factor(session, &mut join.relation, scope).await?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    })
}

// ---------------------------------------------------------------------------
// IDENTIFIER(...) and TABLE(GENERATOR(...))
// ---------------------------------------------------------------------------

const GENERATOR_ROW: &str = "__sf_hidden_generator_row";
const GENERATOR_CTE: &str = "__sf_generator";

/// `FROM IDENTIFIER('my_table')` names the object with a string
/// (<https://docs.snowflake.com/en/sql-reference/identifier-literal>).
fn resolve_identifier_function(name: &ObjectName) -> Result<ObjectName, EmulatorError> {
    let mut parts: Vec<ObjectNamePart> = Vec::new();
    for part in &name.0 {
        match part {
            ObjectNamePart::Identifier(_) => parts.push(part.clone()),
            ObjectNamePart::Function(function)
                if function.name.value.eq_ignore_ascii_case("IDENTIFIER") =>
            {
                let Some(text) = function.args.first().and_then(|argument| match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => {
                        match &value.value {
                            Value::SingleQuotedString(text) => Some(text.clone()),
                            _ => None,
                        }
                    }
                    _ => None,
                }) else {
                    return Err(EmulatorError::Sql(
                        "IDENTIFIER() requires a string literal in this emulator".to_string(),
                    ));
                };
                for piece in text.split('.') {
                    parts.push(ObjectNamePart::Identifier(Ident::new(piece)));
                }
            }
            ObjectNamePart::Function(function) => {
                return Err(EmulatorError::Unsupported(format!(
                    "the {}() object-name function is not supported",
                    function.name.value
                )));
            }
        }
    }
    Ok(ObjectName(parts))
}

/// `TABLE(GENERATOR(ROWCOUNT => n))` becomes a recursive-CTE row source with a
/// hidden zero-based row counter that `SEQ4()` / `SEQ8()` read.
fn rewrite_table_function<'a>(
    session: &'a Session,
    factor: &'a mut TableFactor,
    scope: &'a Scope,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>> {
    Box::pin(async move { rewrite_table_function_inner(session, factor, scope).await })
}

async fn rewrite_table_function_inner(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let TableFactor::TableFunction { expr, alias } = factor else {
        return Ok(());
    };
    let Expr::Function(function) = expr else {
        return Ok(());
    };
    if last_ident_key(&function.name).eq_ignore_ascii_case("result_scan") {
        let handle = result_scan_handle(function)?;
        let result = session_recent(session, &handle)?;
        let schema = result
            .batches
            .first()
            .map(|batch| batch.schema())
            .unwrap_or_else(|| {
                Arc::new(datafusion::arrow::datatypes::Schema::new(
                    result
                        .columns
                        .iter()
                        .map(|column| {
                            datafusion::arrow::datatypes::Field::new(
                                column.name.to_lowercase(),
                                column.arrow_type.clone(),
                                true,
                            )
                        })
                        .collect::<Vec<_>>(),
                ))
            });
        let table = datafusion::datasource::MemTable::try_new(
            schema,
            if result.batches.is_empty() {
                vec![Vec::new()]
            } else {
                vec![result.batches.clone()]
            },
        )
        .map_err(|error| EmulatorError::Sql(error.to_string()))?;
        let name = format!("__sf_hidden_result_scan_{}", uuid::Uuid::new_v4().simple());
        session
            .context
            .register_table(name.as_str(), Arc::new(table))?;
        scope.register(name.clone());
        *factor = TableFactor::Table {
            name: ObjectName::from(vec![Ident::new(name)]),
            alias: alias.clone(),
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        };
        return Ok(());
    }
    if !last_ident_key(&function.name).eq_ignore_ascii_case("generator") {
        return Ok(());
    }
    let mut rowcount = None;
    if let FunctionArguments::List(list) = &function.args {
        for argument in &list.args {
            let FunctionArg::Named { name, arg, .. } = argument else {
                continue;
            };
            if !name.value.eq_ignore_ascii_case("rowcount") {
                continue;
            }
            if let FunctionArgExpr::Expr(expr) = arg
                && let Expr::Value(value) = expr
                && let Value::Number(text, _) = &value.value
            {
                rowcount = text.parse::<u64>().ok();
            }
        }
    }
    let Some(rowcount) = rowcount else {
        return Err(EmulatorError::Sql(
            "TABLE(GENERATOR(...)) requires ROWCOUNT => <n>".to_string(),
        ));
    };
    // WITH RECURSIVE __sf_generator (n) AS (
    //   SELECT 0 UNION ALL SELECT n + 1 FROM __sf_generator WHERE n + 1 < <rowcount>
    // ) SELECT n AS __sf_hidden_generator_row FROM __sf_generator
    let mut anchor = plain_select();
    anchor.projection = vec![SelectItem::ExprWithAlias {
        expr: number("0"),
        alias: Ident::new("n"),
    }];
    let mut recursive = plain_select();
    recursive.projection = vec![SelectItem::ExprWithAlias {
        expr: binary(
            Expr::Identifier(Ident::new("n")),
            BinaryOperator::Plus,
            number("1"),
        ),
        alias: Ident::new("n"),
    }];
    recursive.from = vec![TableWithJoins {
        relation: TableFactor::Table {
            name: ObjectName::from(vec![Ident::new(GENERATOR_CTE)]),
            alias: None,
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        },
        joins: Vec::new(),
    }];
    recursive.selection = Some(binary(
        binary(
            Expr::Identifier(Ident::new("n")),
            BinaryOperator::Plus,
            number("1"),
        ),
        BinaryOperator::Lt,
        number(rowcount.to_string()),
    ));
    let mut outer = plain_select();
    outer.projection = vec![SelectItem::ExprWithAlias {
        expr: Expr::Identifier(Ident::new("n")),
        alias: Ident::new(GENERATOR_ROW),
    }];
    outer.from = vec![TableWithJoins {
        relation: TableFactor::Table {
            name: ObjectName::from(vec![Ident::new(GENERATOR_CTE)]),
            alias: None,
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        },
        joins: Vec::new(),
    }];
    let query = Query {
        with: Some(With {
            with_token: AttachedToken::empty(),
            recursive: true,
            cte_tables: vec![Cte {
                alias: TableAlias {
                    explicit: false,
                    name: Ident::new(GENERATOR_CTE),
                    columns: Vec::new(),
                    at: None,
                },
                query: Box::new(Query {
                    with: None,
                    body: Box::new(SetExpr::SetOperation {
                        op: SetOperator::Union,
                        set_quantifier: SetQuantifier::All,
                        left: Box::new(SetExpr::Select(Box::new(anchor))),
                        right: Box::new(SetExpr::Select(Box::new(recursive))),
                    }),
                    order_by: None,
                    limit_clause: None,
                    fetch: None,
                    locks: Vec::new(),
                    for_clause: None,
                    settings: None,
                    format_clause: None,
                    pipe_operators: Vec::new(),
                }),
                from: None,
                materialized: None,
                closing_paren_token: AttachedToken::empty(),
            }],
        }),
        body: Box::new(SetExpr::Select(Box::new(outer))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    *factor = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query),
        alias: alias.clone().or_else(|| {
            Some(TableAlias {
                explicit: false,
                name: Ident::new("__sf_hidden_generator"),
                columns: Vec::new(),
                at: None,
            })
        }),
        sample: None,
    };
    Ok(())
}

/// `RESULT_SCAN(LAST_QUERY_ID())` or `RESULT_SCAN('<id>')`.
fn result_scan_handle(function: &Function) -> Result<String, EmulatorError> {
    let FunctionArguments::List(list) = &function.args else {
        return Err(EmulatorError::Sql(
            "RESULT_SCAN requires a statement id".to_string(),
        ));
    };
    let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))) = list.args.first() else {
        return Err(EmulatorError::Sql(
            "RESULT_SCAN requires a statement id".to_string(),
        ));
    };
    if let Some(text) = expression_text(argument) {
        return Ok(text);
    }
    if let Expr::Function(inner) = argument
        && last_ident_key(&inner.name).eq_ignore_ascii_case("LAST_QUERY_ID")
    {
        return Ok("__last_query_id__".to_string());
    }
    Err(EmulatorError::Sql(
        "RESULT_SCAN requires LAST_QUERY_ID() or a statement id string".to_string(),
    ))
}

/// `SEQ4()` / `SEQ8()` read the generator's row counter.
fn session_recent(
    session: &Session,
    handle: &str,
) -> Result<crate::model::result::QueryResult, EmulatorError> {
    let resolved = if handle == "__last_query_id__" {
        session.last_result().map(|result| result.handle.clone())
    } else {
        Some(handle.to_string())
    };
    let Some(resolved) = resolved else {
        return Err(EmulatorError::Sql(
            "RESULT_SCAN: no previous statement in this session".to_string(),
        ));
    };
    session
        .recent_result(&resolved)
        .cloned()
        .ok_or_else(|| EmulatorError::Sql(format!("Statement {resolved} not found")))
}

fn rewrite_generator_sequence(select: &mut Select) {
    let has_generator = select.from.iter().any(|element| {
        factor_is_generator(&element.relation)
            || element
                .joins
                .iter()
                .any(|join| factor_is_generator(&join.relation))
    });
    if !has_generator {
        return;
    }
    struct Sequence;
    impl VisitorMut for Sequence {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            let name = last_ident_key(&function.name).to_uppercase();
            if name == "SEQ4" || name == "SEQ8" {
                *expr = Expr::Identifier(Ident::new(GENERATOR_ROW));
            }
            ControlFlow::Continue(())
        }
    }
    for item in select.projection.iter_mut() {
        let _ = item.visit(&mut Sequence);
        if let SelectItem::UnnamedExpr(Expr::Identifier(ident)) = item
            && ident.value == GENERATOR_ROW
        {
            *item = SelectItem::ExprWithAlias {
                expr: Expr::Identifier(Ident::new(GENERATOR_ROW)),
                alias: Ident::new("SEQ4"),
            };
        }
    }
    if let Some(selection) = select.selection.as_mut() {
        let _ = selection.visit(&mut Sequence);
    }
    for item in select.projection.iter_mut() {
        if let SelectItem::Wildcard(options) = item
            && is_plain_wildcard(options)
        {
            *item = SelectItem::ExprWithAlias {
                expr: Expr::Identifier(Ident::new(GENERATOR_ROW)),
                alias: Ident::new("SEQ4"),
            };
        }
    }
}

fn factor_is_generator(factor: &TableFactor) -> bool {
    let TableFactor::Derived { subquery, .. } = factor else {
        return false;
    };
    subquery.with.as_ref().is_some_and(|with| {
        with.cte_tables
            .iter()
            .any(|cte| cte.alias.name.value == GENERATOR_CTE)
    })
}

// ---------------------------------------------------------------------------
// ASOF JOIN
// ---------------------------------------------------------------------------

const ASOF_ROW: &str = "__sf_hidden_asof_row";

/// `a ASOF JOIN b MATCH_CONDITION (a.ts >= b.ts) ON a.k = b.k` keeps, for each
/// `a` row, the single `b` row with the closest match at or before `a.ts`
/// (<https://docs.snowflake.com/en/sql-reference/constructs/asof-join>).
///
/// It is rewritten as a left join plus a row-number filter:
///
/// ```sql
/// SELECT ... FROM (SELECT *, ROW_NUMBER() OVER () AS __sf_hidden_asof_row FROM a) a
///   LEFT JOIN b ON a.k = b.k AND a.ts >= b.ts
///  QUALIFY ROW_NUMBER() OVER (PARTITION BY a.__sf_hidden_asof_row ORDER BY b.ts DESC) = 1
/// ```
async fn rewrite_asof_join(select: &mut Select) -> Result<(), EmulatorError> {
    if select.from.len() != 1 {
        return Ok(());
    }
    let asof = select.from[0]
        .joins
        .iter()
        .position(|join| matches!(join.join_operator, JoinOperator::AsOf { .. }));
    let Some(index) = asof else {
        return Ok(());
    };
    if select.from[0].joins.len() != 1 {
        return Err(EmulatorError::Unsupported(
            "ASOF JOIN is only supported as the single join of a FROM clause".to_string(),
        ));
    }
    if select.distinct.is_some()
        || !matches!(select.group_by, GroupByExpr::Expressions(ref expressions, _) if expressions.is_empty())
        || select.projection.iter().any(projection_has_aggregate)
    {
        return Err(EmulatorError::Unsupported(
            "ASOF JOIN combined with DISTINCT, GROUP BY or aggregate functions is not supported"
                .to_string(),
        ));
    }
    let join = select.from[0].joins.remove(index);
    let JoinOperator::AsOf {
        match_condition,
        constraint,
    } = join.join_operator
    else {
        unreachable!()
    };
    let (direction, ordering) = asof_ordering(&match_condition)?;
    let left = select.from[0].relation.clone();
    let left_alias = factor_alias(&left).ok_or_else(|| {
        EmulatorError::Unsupported("ASOF JOIN needs an alias on the left row source".to_string())
    })?;
    let mut inner = plain_select();
    inner.projection = vec![
        SelectItem::Wildcard(WildcardAdditionalOptions::default()),
        SelectItem::ExprWithAlias {
            expr: window_function("row_number", Vec::new(), Vec::new()),
            alias: Ident::new(ASOF_ROW),
        },
    ];
    inner.from = vec![TableWithJoins {
        relation: left,
        joins: Vec::new(),
    }];
    select.from[0].relation = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(Query {
            with: None,
            body: Box::new(SetExpr::Select(Box::new(inner))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }),
        alias: Some(TableAlias {
            explicit: false,
            name: Ident::new(left_alias.clone()),
            columns: Vec::new(),
            at: None,
        }),
        sample: None,
    };
    let constraint = match constraint {
        JoinConstraint::On(condition) => JoinConstraint::On(binary(
            Expr::Nested(Box::new(condition)),
            BinaryOperator::And,
            Expr::Nested(Box::new(match_condition)),
        )),
        other => other,
    };
    select.from[0].joins.push(Join {
        relation: join.relation,
        global: false,
        join_operator: JoinOperator::Left(constraint),
    });

    let partition = vec![Expr::CompoundIdentifier(vec![
        Ident::new(left_alias),
        Ident::new(ASOF_ROW),
    ])];
    let rank = binary(
        window_function_partitioned(
            "row_number",
            vec![OrderByExpr {
                expr: ordering,
                options: OrderByOptions {
                    asc: Some(direction),
                    nulls_first: None,
                },
                with_fill: None,
            }],
            Vec::new(),
            partition,
        ),
        BinaryOperator::Eq,
        number("1"),
    );
    select.qualify = Some(match select.qualify.take() {
        Some(existing) => binary(
            Expr::Nested(Box::new(existing)),
            BinaryOperator::And,
            Expr::Nested(Box::new(rank)),
        ),
        None => rank,
    });
    Ok(())
}

/// Which way the right-hand side must be ordered, and that ordering expression.
fn asof_ordering(condition: &Expr) -> Result<(bool, Expr), EmulatorError> {
    let Expr::BinaryOp { op, right, .. } = condition else {
        return Err(EmulatorError::Unsupported(
            "ASOF JOIN MATCH_CONDITION must be a comparison".to_string(),
        ));
    };
    let direction = match op {
        BinaryOperator::Gt | BinaryOperator::GtEq => false,
        BinaryOperator::Lt | BinaryOperator::LtEq => true,
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "ASOF JOIN MATCH_CONDITION does not support the {other} operator"
            )));
        }
    };
    Ok((direction, right.as_ref().clone()))
}

// ---------------------------------------------------------------------------
// MATCH_RECOGNIZE
// ---------------------------------------------------------------------------

/// Materialise `MATCH_RECOGNIZE` and expose its result as a temporary table.
///
/// The operator is a backtracking row-pattern match, which SQL cannot express, so
/// it runs in [`crate::engine::match_recognize`] over the input rows and the
/// result is registered like a Time Travel view.
async fn rewrite_match_recognize(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let TableFactor::MatchRecognize {
        table,
        partition_by,
        order_by,
        measures,
        rows_per_match,
        after_match_skip,
        pattern,
        symbols,
        alias,
    } = factor
    else {
        return Ok(());
    };
    let spec = crate::engine::match_recognize::compile(
        partition_by,
        order_by,
        measures,
        rows_per_match.as_ref(),
        after_match_skip.as_ref(),
        pattern,
        symbols,
    )?;
    let mut inner = table.as_ref().clone();
    let alias = alias.clone();
    // The destructured borrows of `factor` end here, so it can be replaced below.
    rewrite_factor(session, &mut inner, scope).await?;
    let table = crate::engine::match_recognize::materialize(session, &inner, &spec).await?;
    let name = format!(
        "__sf_hidden_match_recognize_{}",
        uuid::Uuid::new_v4().simple()
    );
    session.context.register_table(
        name.as_str(),
        table as Arc<dyn datafusion::datasource::TableProvider>,
    )?;
    scope.register(name.clone());
    *factor = TableFactor::Table {
        name: ObjectName::from(vec![Ident::new(name)]),
        alias,
        args: None,
        with_hints: Vec::new(),
        version: None,
        with_ordinality: false,
        partitions: Vec::new(),
        json_path: None,
        sample: None,
        index_hints: Vec::new(),
    };
    Ok(())
}

// ---------------------------------------------------------------------------
// Correlated LATERAL
// ---------------------------------------------------------------------------

/// Prefix of the key column the rewrite adds to a lateral's derived table. The
/// name carries a counter, because a statement that names a column this way would
/// otherwise collide with the one the join condition reads (`is_hidden_column`
/// keeps it out of the result either way).
static LATERAL_COUNTER: AtomicU64 = AtomicU64::new(0);

fn generated_lateral_name(what: &str) -> String {
    format!(
        "{HIDDEN_PREFIX}lateral_{what}_{}",
        LATERAL_COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// How the lateral element is written.
///
/// Live answers every spelling without an `ON` clause the same way as the
/// documented `FROM a, LATERAL (…)` comma form, and the `ON` clause — not the
/// correlation — is what it cannot execute: `INNER JOIN LATERAL (…) ON TRUE`
/// answers `000603`, while the same inline view with no `ON` answers the rows
/// (`sql-reference/constructs/join-lateral` calls the two spellings equivalent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LateralSpelling {
    /// The comma form, `CROSS JOIN LATERAL`, and a `JOIN`/`INNER JOIN`/`LEFT JOIN`
    /// whose lateral element carries no `ON` clause.
    Bare,
    /// `JOIN`/`INNER JOIN … LATERAL (…) ON …`.
    InnerOn,
    /// `LEFT JOIN … LATERAL (…) ON …`.
    LeftOn,
}

/// What the inline view computes, as far as the rewrite distinguishes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LateralShape {
    /// No outer reference: a derived table that stands on its own.
    Uncorrelated,
    /// The projection reads only the outer row, with no `FROM` (`SELECT t.a`).
    OuterOnly,
    /// One correlation equality in the `WHERE`, projection on inner columns.
    Correlated,
    /// The same with an aggregate projection, which reads `0` for no match.
    Aggregate,
    /// A correlated inline view carrying `LIMIT`/`FETCH`.
    Limited,
}

/// One lateral element and where it sits.
struct LateralSite {
    /// The row source the inline view reads.
    base: usize,
    /// The `FROM` element holding the inline view: the base element itself for a
    /// join, the lateral's own element for the comma form.
    element: usize,
    /// The base element's join index for a joined lateral, `None` for the comma
    /// form.
    join: Option<usize>,
}

/// One correlation: an inner column equal to an outer one.
struct Correlation {
    inner_qualifier: String,
    inner_column: String,
    outer_qualifier: String,
    outer_column: String,
}

/// The inline view, scanned once for what both the classification and the rewrite
/// need.
struct LateralScan {
    shape: LateralShape,
    /// The correlation equalities, one join key each.
    equalities: Vec<Correlation>,
    /// `WHERE` conjuncts over the inline view's own sources.
    remaining: Vec<Expr>,
    /// `WHERE` conjuncts that read an outer column. They are constant per outer
    /// row, so they are join predicates rather than a filter of the inline view.
    outer_predicates: Vec<Expr>,
}

/// Rewrite every `LATERAL` inline view the way live evaluates it.
///
/// DataFusion has no lateral join, so the shapes live accepts are rewritten, and
/// the shapes it refuses keep its codes. Measured on connection `sf-live`, the
/// alias on the inline view never decides whether a statement plans — only the
/// output names and whether the view can be named — so an unaliased element gets a
/// generated alias here while the inline view's own column names stay on the wire.
///
/// Two rewrites serve the shapes:
///
/// * one correlation equality with a projection over the inner row becomes a join
///   on the correlation key:
///
/// ```sql
/// FROM customers c, LATERAL (
///        SELECT amount FROM orders o WHERE o.customer_id = c.id) latest
/// -- becomes
/// FROM customers c JOIN (
///        SELECT amount, customer_id AS __sf_hidden_lateral_key_0
///          FROM orders o) latest
///   ON latest.__sf_hidden_lateral_key_0 = c.id
/// ```
///
/// * a projection of the outer row only (`LATERAL (SELECT c.id)`) and an aggregate
///   whose projection is all aggregate calls (`LATERAL (SELECT COUNT(*) …)`)
///   cannot be a derived table at all: the first reads the outer row, which a
///   derived table cannot see, and the second has to answer `0` for an outer row
///   with no match, which a left join answers as NULL. Both are inlined as
///   expressions — the aggregate as a correlated scalar subquery, which answers `0`
///   for no rows on its own, guarded by `EXISTS` when the inline view's `HAVING`
///   can suppress its row (the outer row is then dropped, as live drops it).
///
/// An aggregate with a grouping key stays on the join path: the inline view
/// produces one row per group and the join keeps only the outer rows that have one.
async fn rewrite_lateral_join(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    // One element per pass: a following lateral can read the previous one, which
    // is only a row source once the first has been rewritten.
    while let Some(site) = find_lateral(select) {
        rewrite_one_lateral(session, select, &site, scope).await?;
    }
    Ok(())
}

async fn rewrite_one_lateral(
    session: &Session,
    select: &mut Select,
    site: &LateralSite,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let base_alias = factor_alias(&select.from[site.base].relation).ok_or_else(|| {
        EmulatorError::Unsupported("LATERAL needs an alias on the outer row source".to_string())
    })?;
    let outer = outer_aliases(select, site);
    // A `USING` list names columns both sides of the join carry, and the lateral
    // view is not in scope for it: live answers `002004`, and dropping the list would
    // silently join on the correlation alone.
    if let Some(index) = site.join
        && let JoinOperator::Inner(constraint)
        | JoinOperator::Join(constraint)
        | JoinOperator::Left(constraint)
        | JoinOperator::LeftOuter(constraint)
        | JoinOperator::Right(constraint)
        | JoinOperator::RightOuter(constraint)
        | JoinOperator::FullOuter(constraint) =
            &select.from[site.base].joins[index].join_operator
        && let JoinConstraint::Using(columns) = constraint
    {
        let name = columns
            .first()
            .map(|column| column.to_string().to_uppercase())
            .unwrap_or_default();
        return Err(EmulatorError::Compile {
            code: "002004",
            sql_state: "42601",
            message: format!("Invalid identifier {name}"),
        });
    }
    let spelling = lateral_spelling(select, site);
    let inner = match lateral_factor(select, site) {
        TableFactor::Derived { subquery, .. } => subquery.as_ref().clone(),
        _ => return Ok(()),
    };
    let scan = scan_lateral(&inner, &outer)?;
    if let Some(error) = lateral_refusal(spelling, scan.shape) {
        return Err(error);
    }
    match scan.shape {
        LateralShape::Uncorrelated => {
            detach_lateral(select, site, spelling);
            Ok(())
        }
        LateralShape::OuterOnly => {
            inline_lateral_columns(session, select, site, scope, &inner, false).await
        }
        LateralShape::Aggregate if aggregates_only(&inner) => {
            inline_lateral_columns(session, select, site, scope, &inner, true).await
        }
        _ => attach_correlated(select, site, spelling, &base_alias, &inner, &scan),
    }
}

fn lateral_spelling(select: &Select, site: &LateralSite) -> LateralSpelling {
    let Some(index) = site.join else {
        return LateralSpelling::Bare;
    };
    match &select.from[site.base].joins[index].join_operator {
        JoinOperator::Left(constraint) | JoinOperator::LeftOuter(constraint) => match constraint {
            JoinConstraint::On(_) => LateralSpelling::LeftOn,
            _ => LateralSpelling::Bare,
        },
        JoinOperator::Inner(constraint) | JoinOperator::Join(constraint) => match constraint {
            JoinConstraint::On(_) => LateralSpelling::InnerOn,
            _ => LateralSpelling::Bare,
        },
        _ => LateralSpelling::Bare,
    }
}

/// Whether live refuses this spelling of this shape, and with which error.
///
/// The `ON`-carrying cells are live's own defects rather than documented rules, but
/// a statement that works here and errors there is worse than the reverse for a
/// client porting its SQL, so each cell answers what live answers.
fn lateral_refusal(spelling: LateralSpelling, shape: LateralShape) -> Option<EmulatorError> {
    match (spelling, shape) {
        // `LIMIT`/`FETCH` under correlation: live documents `LIMIT` as allowed only
        // in an uncorrelated subquery (`user-guide/querying-subqueries`) and answers
        // `002031` for this shape in the comma form.
        (LateralSpelling::Bare, LateralShape::Limited) => Some(unsupported_lateral_subquery()),
        // `LEFT JOIN … ON` executes the correlated projection and NULL-fills the
        // outer row, and answers `000603` for the aggregate.
        (LateralSpelling::LeftOn, LateralShape::Correlated) => None,
        (LateralSpelling::LeftOn, _) => Some(if shape == LateralShape::Aggregate {
            lateral_internal_error()
        } else {
            unsupported_lateral_subquery()
        }),
        // `INNER JOIN … ON` answers `000603` for the correlated projections and for
        // the limited shape, and the rows for an aggregate or an uncorrelated view.
        (LateralSpelling::InnerOn, LateralShape::Aggregate) => None,
        (LateralSpelling::InnerOn, LateralShape::Uncorrelated) => None,
        (LateralSpelling::InnerOn, _) => Some(lateral_internal_error()),
        (LateralSpelling::Bare, _) => None,
    }
}

/// `000603 (XX000)`: live's answer for the `ON`-carrying spellings it cannot
/// execute. The incident id that follows live's message names one execution and is
/// not mirrored.
fn lateral_internal_error() -> EmulatorError {
    EmulatorError::Compile {
        code: "000603",
        sql_state: "XX000",
        message: "SQL execution internal error".to_string(),
    }
}

/// `002031 (42601)`: live's "Unsupported subquery type cannot be evaluated", which
/// it answers for a correlated inline view it will not evaluate — including one
/// carrying `LIMIT`/`FETCH`.
fn unsupported_lateral_subquery() -> EmulatorError {
    EmulatorError::Compile {
        code: "002031",
        sql_state: "42601",
        message: "Unsupported subquery type cannot be evaluated".to_string(),
    }
}

/// Classify the inline view and collect what the rewrite needs.
fn scan_lateral(inner: &Query, outer: &[String]) -> Result<LateralScan, EmulatorError> {
    let SetExpr::Select(select) = inner.body.as_ref() else {
        // A set operation or a `VALUES` body stays a derived table when it reads no
        // outer column; a correlated one is what live refuses with `002031`.
        if references_any(inner, outer) {
            return Err(unsupported_lateral_subquery());
        }
        return Ok(LateralScan {
            shape: LateralShape::Uncorrelated,
            equalities: Vec::new(),
            remaining: Vec::new(),
            outer_predicates: Vec::new(),
        });
    };
    let sources = inner_source_aliases(select);
    let mut aggregating = false;
    let mut projection_outer = false;
    let mut uncovered_projection = false;
    for item in &select.projection {
        aggregating |= projection_has_aggregate(item);
        let _ = visit_expressions(item, |expression| {
            if outer
                .iter()
                .any(|alias| references_alias(expression, alias))
            {
                projection_outer = true;
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let mut equalities: Vec<Correlation> = Vec::new();
    let mut remaining = Vec::new();
    let mut outer_predicates = Vec::new();
    if let Some(selection) = select.selection.as_ref() {
        let mut conjuncts = Vec::new();
        split_and(selection.clone(), &mut conjuncts);
        for conjunct in conjuncts {
            let correlation = sources.iter().find_map(|inner_qualifier| {
                outer.iter().find_map(|outer_qualifier| {
                    lateral_equality(&conjunct, inner_qualifier, outer_qualifier).map(
                        |(inner_column, outer_column)| Correlation {
                            inner_qualifier: inner_qualifier.clone(),
                            inner_column,
                            outer_qualifier: outer_qualifier.clone(),
                            outer_column,
                        },
                    )
                })
            });
            match correlation {
                Some(correlation) => equalities.push(correlation),
                None => {
                    if outer.iter().any(|alias| references_alias(&conjunct, alias)) {
                        outer_predicates.push(conjunct);
                    } else {
                        remaining.push(conjunct);
                    }
                }
            }
        }
    }
    // Every outer reference in the projection has to be a column a correlation
    // equality covers: the rewrite then reads the inner column of that equality,
    // which holds the same value for the row being produced.
    for item in &select.projection {
        let _ = visit_expressions(item, |expression| {
            if let Expr::CompoundIdentifier(idents) = expression
                && let [qualifier, column] = idents.as_slice()
                && outer
                    .iter()
                    .any(|a| a.eq_ignore_ascii_case(&qualifier.value))
                && !equalities.iter().any(|correlation| {
                    correlation
                        .outer_qualifier
                        .eq_ignore_ascii_case(&qualifier.value)
                        && correlation.outer_column.eq_ignore_ascii_case(&column.value)
                })
            {
                uncovered_projection = true;
            }
            ControlFlow::<()>::Continue(())
        });
    }
    // An outer reference in any other clause is outside the shapes the rewrite
    // evaluates.
    let mut clause_outer = false;
    if let GroupByExpr::Expressions(expressions, _) = &select.group_by {
        for expression in expressions {
            clause_outer |= outer
                .iter()
                .any(|alias| references_alias(expression, alias));
        }
    }
    for expression in select.having.iter().chain(select.qualify.iter()) {
        clause_outer |= outer
            .iter()
            .any(|alias| references_alias(expression, alias));
    }
    if let Some(order_by) = inner.order_by.as_ref()
        && let OrderByKind::Expressions(expressions) = &order_by.kind
    {
        for expression in expressions {
            clause_outer |= outer
                .iter()
                .any(|alias| references_alias(&expression.expr, alias));
        }
    }
    let has_limit = inner.limit_clause.is_some() || inner.fetch.is_some();
    let outer_anywhere =
        projection_outer || !equalities.is_empty() || !outer_predicates.is_empty() || clause_outer;
    let shape = if !outer_anywhere {
        LateralShape::Uncorrelated
    } else if has_limit {
        LateralShape::Limited
    } else if select.from.is_empty() {
        if projection_outer
            && equalities.is_empty()
            && outer_predicates.is_empty()
            && !clause_outer
            && !aggregating
        {
            LateralShape::OuterOnly
        } else {
            return Err(unsupported_lateral());
        }
    } else if aggregating {
        // An aggregate projection becomes one correlated scalar subquery per
        // column, which can read the outer row however it likes; an aggregate with
        // a grouping key stays a join, so it takes the join path's rules.
        if aggregates_only(inner) {
            LateralShape::Aggregate
        } else if clause_outer || select.qualify.is_some() {
            return Err(unsupported_lateral_subquery());
        } else if uncovered_projection || equalities.is_empty() {
            return Err(unsupported_lateral());
        } else {
            LateralShape::Aggregate
        }
    } else if clause_outer
        || (select.qualify.is_some() && (projection_outer || !equalities.is_empty()))
    {
        // An outer reference in `GROUP BY`/`HAVING`/`QUALIFY`/`ORDER BY`, and a
        // correlated inline view carrying `QUALIFY` at all, are the shapes live
        // refuses with `002031`.
        return Err(unsupported_lateral_subquery());
    } else if uncovered_projection {
        return Err(unsupported_lateral());
    } else {
        LateralShape::Correlated
    };
    Ok(LateralScan {
        shape,
        equalities,
        remaining,
        outer_predicates,
    })
}

/// Whether any expression in `query` reads one of `outer`'s aliases.
fn references_any(query: &Query, outer: &[String]) -> bool {
    use datafusion::sql::sqlparser::ast::{Visit as _, Visitor};

    struct Any<'a> {
        outer: &'a [String],
        found: bool,
    }
    impl Visitor for Any<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::CompoundIdentifier(idents) = expr
                && let [qualifier, _] = idents.as_slice()
                && self
                    .outer
                    .iter()
                    .any(|alias| alias.eq_ignore_ascii_case(&qualifier.value))
            {
                self.found = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut any = Any {
        outer,
        found: false,
    };
    let query = query.clone();
    let _ = query.visit(&mut any);
    any.found
}

/// The aliases of the inline view's own row sources.
fn inner_source_aliases(select: &Select) -> Vec<String> {
    let mut aliases = Vec::new();
    for element in &select.from {
        if let Some(alias) = factor_alias(&element.relation) {
            aliases.push(alias);
        }
        for join in &element.joins {
            if let Some(alias) = factor_alias(&join.relation) {
                aliases.push(alias);
            }
        }
    }
    aliases
}

/// The aliases a lateral's inline view can read: every row source of the outer
/// `FROM` except the lateral itself. A chained lateral reads the one before it,
/// which is an ordinary row source by then.
fn outer_aliases(select: &Select, site: &LateralSite) -> Vec<String> {
    let mut aliases = Vec::new();
    for (index, element) in select.from.iter().enumerate() {
        let is_site = site.join.is_none() && index == site.element;
        if !is_site && let Some(alias) = factor_alias(&element.relation) {
            aliases.push(alias);
        }
        for (join_index, join) in element.joins.iter().enumerate() {
            if site.join == Some(join_index) && index == site.base {
                continue;
            }
            if let Some(alias) = factor_alias(&join.relation) {
                aliases.push(alias);
            }
        }
    }
    aliases
}

/// The first lateral element, and where it sits.
fn find_lateral(select: &Select) -> Option<LateralSite> {
    for (base, element) in select.from.iter().enumerate() {
        // A following `FROM` element.
        for (index, other) in select.from.iter().enumerate().skip(base + 1) {
            if is_lateral(&other.relation) && other.joins.is_empty() {
                return Some(LateralSite {
                    base,
                    element: index,
                    join: None,
                });
            }
        }
        // A join of this element, with or without `ON` — and a second one once the
        // first has been rewritten in place.
        for (index, join) in element.joins.iter().enumerate() {
            if is_lateral(&join.relation) {
                return Some(LateralSite {
                    base,
                    element: base,
                    join: Some(index),
                });
            }
        }
    }
    None
}

fn is_lateral(factor: &TableFactor) -> bool {
    matches!(factor, TableFactor::Derived { lateral: true, .. })
}

/// The lateral element itself: the base element's joined factor, or a following
/// `FROM` element.
fn lateral_factor<'a>(select: &'a Select, site: &LateralSite) -> &'a TableFactor {
    match site.join {
        Some(join) => &select.from[site.base].joins[join].relation,
        None => &select.from[site.element].relation,
    }
}

fn lateral_factor_mut<'a>(select: &'a mut Select, site: &LateralSite) -> &'a mut TableFactor {
    match site.join {
        Some(join) => &mut select.from[site.base].joins[join].relation,
        None => &mut select.from[site.element].relation,
    }
}

/// Drop the lateral element from the row source.
fn remove_lateral(select: &mut Select, site: &LateralSite) {
    match site.join {
        Some(join) => {
            select.from[site.base].joins.remove(join);
        }
        None => {
            select.from.remove(site.element);
        }
    }
}

/// The `ON` clause of an `ON`-carrying joined lateral, when it says anything.
fn lateral_join_condition(select: &Select, site: &LateralSite) -> Option<Expr> {
    let index = site.join?;
    let constraint = match &select.from[site.base].joins[index].join_operator {
        JoinOperator::Inner(constraint)
        | JoinOperator::Join(constraint)
        | JoinOperator::Left(constraint)
        | JoinOperator::LeftOuter(constraint) => constraint.clone(),
        _ => return None,
    };
    match constraint {
        JoinConstraint::On(condition) if !matches!(&condition, Expr::Value(value) if matches!(value.value, Value::Boolean(true))) => {
            Some(condition)
        }
        _ => None,
    }
}

/// An inline view with no outer reference needs no rewrite: it is an ordinary
/// derived table. Live keeps only the rows the inline view produces, so a
/// `LEFT JOIN` with no `ON` becomes an inner one.
fn detach_lateral(select: &mut Select, site: &LateralSite, spelling: LateralSpelling) {
    if let TableFactor::Derived { lateral, .. } = lateral_factor_mut(select, site) {
        *lateral = false;
    }
    if spelling == LateralSpelling::Bare
        && let Some(index) = site.join
    {
        let join = &mut select.from[site.base].joins[index];
        if matches!(
            join.join_operator,
            JoinOperator::Left(_) | JoinOperator::LeftOuter(_)
        ) {
            join.join_operator = JoinOperator::Inner(JoinConstraint::None);
        }
    }
}

/// Whether the inline view's projection is nothing but aggregate calls, which is
/// the only shape that can become a correlated scalar subquery per column.
fn aggregates_only(inner: &Query) -> bool {
    let SetExpr::Select(select) = inner.body.as_ref() else {
        return false;
    };
    !select.projection.is_empty()
        && select.projection.iter().all(|item| {
            let expr = match item {
                SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => expr,
                _ => return false,
            };
            matches!(expr, Expr::Function(function) if function.over.is_none())
        })
}

/// Inline the inline view as expressions in the outer select list.
///
/// This serves the two shapes a derived table cannot express: a projection of the
/// outer row, which a derived table cannot see, and an aggregate, which has to
/// answer `0` for an outer row the lateral does not match where a left join answers
/// NULL. The aggregate's columns become correlated scalar subqueries — each one an
/// aggregate over no rows, which yields one row holding `0` — and the projection of
/// the outer row is copied as written.
///
/// Live evaluates the inline view per outer row and names the columns as it does, so
/// every reference to a column is replaced by the expression, an ambiguous bare name
/// is refused, and `*` appends the columns after the outer row source's own. A
/// reference is only replaced where the inline view's names are in scope: a nested
/// subquery resolves against its own row sources first, so its references are left
/// alone.
async fn inline_lateral_columns(
    session: &Session,
    select: &mut Select,
    site: &LateralSite,
    scope: &Scope,
    inner: &Query,
    aggregate: bool,
) -> Result<(), EmulatorError> {
    let SetExpr::Select(inner_select) = inner.body.as_ref() else {
        return Err(unsupported_lateral());
    };
    let alias = match lateral_factor(select, site) {
        TableFactor::Derived { alias, .. } => alias.clone(),
        _ => None,
    };
    let lateral_name = alias.as_ref().map(|alias| alias.name.value.clone());
    let mut columns = lateral_columns(inner, inner_select, aggregate)?;
    // `LATERAL (…) lv(c)` renames the inline view's columns positionally.
    if let Some(alias) = alias.as_ref() {
        for (column, definition) in columns.iter_mut().zip(alias.columns.iter()) {
            column.0 = Some(definition.name.value.clone());
        }
    }
    // The row source the lateral is attached to, without the lateral itself.
    let mut sources = select.from.clone();
    let join = site.join;
    match join {
        Some(index) => {
            sources[site.base].joins.remove(index);
        }
        None => {
            sources.remove(site.element);
        }
    }
    let row_source = from_columns(session, &sources, scope)
        .await
        .map(|relations| {
            relations
                .into_iter()
                .flat_map(|relation| relation.columns)
                .map(|column| column.to_lowercase())
                .collect::<HashSet<String>>()
        });
    // A bare name is the inline view's only when the row source it is resolved
    // against does not have it; when that list cannot be known before planning
    // (a table function), the name cannot be resolved at all rather than being
    // guessed.
    let names: Vec<&str> = columns
        .iter()
        .filter_map(|(name, _)| name.as_deref())
        .collect();
    for expression in select_expressions(select) {
        let mut found = Vec::new();
        bare_names(expression, &names, &mut found);
        for name in found {
            match row_source.as_ref() {
                Some(row_source) if row_source.contains(&name.to_lowercase()) => {
                    return Err(EmulatorError::Compile {
                        code: "002028",
                        sql_state: "42601",
                        message: format!("ambiguous column name '{}'", name.to_uppercase()),
                    });
                }
                Some(_) => {}
                None => {
                    return Err(EmulatorError::Unsupported(format!(
                        "the bare name '{name}' cannot be resolved: a row source's columns are \
                         unknown before planning, so it may name either it or the LATERAL view"
                    )));
                }
            }
        }
    }
    let bare_allowed = row_source.is_some();
    let mut wants_columns = false;
    let mut expanded = Vec::with_capacity(select.projection.len() + columns.len());
    for item in std::mem::take(&mut select.projection) {
        match &item {
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) if lateral_name
                .as_deref()
                .is_some_and(|lateral| last_ident_key(name).eq_ignore_ascii_case(lateral)) =>
            {
                if is_plain_wildcard(options) {
                    expanded.extend(column_items(&columns));
                } else {
                    expanded.extend(inlined_wildcard_items(&columns, options)?);
                }
            }
            SelectItem::Wildcard(options) if is_plain_wildcard(options) => {
                wants_columns = true;
                expanded.push(item);
            }
            _ => expanded.push(item),
        }
    }
    select.projection = expanded;
    // A bare reference in the select list is named as written, and live keeps that
    // name where the substitution put a longer expression in its place.
    let mut renamed = Vec::with_capacity(select.projection.len());
    for item in std::mem::take(&mut select.projection) {
        let (mut expr, alias_name, written) = match item {
            SelectItem::UnnamedExpr(expr) => {
                // The name the statement wrote for the column: a bare name, or the
                // column of `lv.<column>`, which live keeps as the output name after
                // the substitution replaces it with an expression.
                let written = match &expr {
                    Expr::Identifier(ident) => Some(ident.value.clone()),
                    Expr::CompoundIdentifier(idents) if idents.len() == 2 => {
                        Some(idents[1].value.clone())
                    }
                    _ => None,
                };
                (expr, None, written)
            }
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias), None),
            other => {
                renamed.push(other);
                continue;
            }
        };
        substitute_columns(&mut expr, lateral_name.as_deref(), &columns, bare_allowed);
        renamed.push(match (alias_name, written) {
            (Some(alias), _) => SelectItem::ExprWithAlias { expr, alias },
            (None, Some(written))
                if !matches!(&expr, Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case(&written)) =>
            {
                SelectItem::ExprWithAlias {
                    expr,
                    alias: ident::bare(&written),
                }
            }
            _ => SelectItem::UnnamedExpr(expr),
        });
    }
    select.projection = renamed;
    if let Some(selection) = select.selection.as_mut() {
        substitute_columns(selection, lateral_name.as_deref(), &columns, bare_allowed);
    }
    if let Some(having) = select.having.as_mut() {
        substitute_columns(having, lateral_name.as_deref(), &columns, bare_allowed);
    }
    if let Some(qualify) = select.qualify.as_mut() {
        substitute_columns(qualify, lateral_name.as_deref(), &columns, bare_allowed);
    }
    if wants_columns {
        select.projection.extend(column_items(&columns));
    }
    // An `ON`-carrying join of an aggregate keeps only the outer rows its condition
    // accepts, which is a predicate on the substituted value.
    if let Some(mut condition) = lateral_join_condition(select, site) {
        substitute_columns(
            &mut condition,
            lateral_name.as_deref(),
            &columns,
            bare_allowed,
        );
        select.selection = Some(match select.selection.take() {
            Some(existing) => binary(
                Expr::Nested(Box::new(existing)),
                BinaryOperator::And,
                Expr::Nested(Box::new(condition)),
            ),
            None => condition,
        });
    }
    // An aggregate over no rows yields one row, so the outer row survives and reads
    // `0` — but a `HAVING`/`QUALIFY` that rejects the group means the inline view
    // produced no row at all, and live then drops the outer row.
    if let Some(guard) = exists_guard(inner, aggregate) {
        select.selection = Some(match select.selection.take() {
            Some(existing) => binary(
                Expr::Nested(Box::new(existing)),
                BinaryOperator::And,
                Expr::Nested(Box::new(guard)),
            ),
            None => guard,
        });
    }
    remove_lateral(select, site);
    Ok(())
}

/// `EXISTS (<inline view>)` for an aggregate whose `HAVING`/`QUALIFY` can suppress
/// the row it would otherwise produce.
fn exists_guard(inner: &Query, aggregate: bool) -> Option<Expr> {
    if !aggregate {
        return None;
    }
    let SetExpr::Select(select) = inner.body.as_ref() else {
        return None;
    };
    if select.having.is_none() && select.qualify.is_none() {
        return None;
    }
    Some(Expr::Exists {
        subquery: Box::new(inner.clone()),
        negated: false,
    })
}

/// The columns an inlined inline view contributes, as `(name, expression)`.
///
/// `None` for a name means live names the column after the expression's source
/// text, which the statement may not be able to write, so only `*` reaches it.
fn lateral_columns(
    inner: &Query,
    select: &Select,
    aggregate: bool,
) -> Result<Vec<(Option<String>, Expr)>, EmulatorError> {
    let mut columns = Vec::new();
    for item in &select.projection {
        let (expr, name) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.value.clone())),
            SelectItem::UnnamedExpr(expr) => {
                let name = match expr {
                    Expr::Identifier(ident) => Some(ident.value.clone()),
                    Expr::CompoundIdentifier(idents) => {
                        idents.last().map(|ident| ident.value.clone())
                    }
                    _ => None,
                };
                (expr.clone(), name)
            }
            _ => return Err(unsupported_lateral()),
        };
        if aggregate {
            // One column, so the aggregate becomes a correlated scalar subquery —
            // which answers one row holding `0` when the correlation matches
            // nothing, where a left join would answer NULL.
            if !matches!(expr, Expr::Function(ref function) if function.over.is_none()) {
                return Err(unsupported_lateral());
            }
            let mut single = inner.clone();
            single.order_by = None;
            single.limit_clause = None;
            single.fetch = None;
            let SetExpr::Select(body) = single.body.as_mut() else {
                return Err(unsupported_lateral());
            };
            body.projection = vec![item.clone()];
            columns.push((name, Expr::Subquery(Box::new(single))));
            continue;
        }
        columns.push((name, expr));
    }
    Ok(columns)
}

/// `lv.* ILIKE/EXCLUDE/REPLACE/RENAME` over a view that is being inlined: the
/// options name columns of the inline view, so they are applied to its own column
/// list and each surviving column keeps the expression the inlining computed.
fn inlined_wildcard_items(
    columns: &[(Option<String>, Expr)],
    options: &WildcardAdditionalOptions,
) -> Result<Vec<SelectItem>, EmulatorError> {
    if columns.iter().any(|(name, _)| name.is_none()) {
        return Err(EmulatorError::Unsupported(
            "SELECT * with ILIKE / EXCLUDE / REPLACE / RENAME needs a column name, and one of the \
             inline view's columns is named by its source text"
                .to_string(),
        ));
    }
    let names: Vec<(Option<String>, String)> = columns
        .iter()
        .filter_map(|(name, _)| name.clone().map(|name| (None, name)))
        .collect();
    let selected = expand_wildcard_items(&names, options, false)?;
    let mut items = Vec::with_capacity(selected.len());
    for item in selected {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => continue,
        };
        // The options rewrite a column into a bare reference (EXCLUDE / RENAME) or
        // into the REPLACE expression. A bare reference names the inline view's
        // column, whose expression the inlining has already computed.
        let source = match &expr {
            Expr::Identifier(ident) => Some(ident.value.clone()),
            _ => None,
        };
        let inlined = source.as_deref().and_then(|source| {
            columns
                .iter()
                .find(|(name, _)| {
                    name.as_deref()
                        .is_some_and(|name| name.eq_ignore_ascii_case(source))
                })
                .map(|(_, expression)| expression.clone())
        });
        match (inlined, alias) {
            (Some(expression), Some(alias)) => items.push(SelectItem::ExprWithAlias {
                expr: expression,
                alias,
            }),
            (Some(expression), None) => items.push(SelectItem::UnnamedExpr(expression)),
            // A REPLACE expression is the user's own, kept as written.
            (None, Some(alias)) => items.push(SelectItem::ExprWithAlias { expr, alias }),
            (None, None) => items.push(SelectItem::UnnamedExpr(expr)),
        }
    }
    Ok(items)
}

fn column_items(columns: &[(Option<String>, Expr)]) -> Vec<SelectItem> {
    columns
        .iter()
        .map(|(name, expr)| match name {
            Some(name) => SelectItem::ExprWithAlias {
                expr: expr.clone(),
                alias: ident::bare(name),
            },
            None => SelectItem::UnnamedExpr(expr.clone()),
        })
        .collect()
}

/// Replace every reference the inline view's columns cover: `lv.a` always, a bare
/// name only where the row source does not have one (an ambiguous name is refused
/// before this runs).
///
/// A nested subquery is a scope of its own — its own row sources shadow the outer
/// name — so nothing inside one is replaced.
fn substitute_columns<T: VisitMut>(
    node: &mut T,
    alias: Option<&str>,
    columns: &[(Option<String>, Expr)],
    bare_allowed: bool,
) {
    struct Substitution<'a> {
        alias: Option<&'a str>,
        columns: &'a [(Option<String>, Expr)],
        bare_allowed: bool,
        /// How many nested queries the walk is inside.
        nested: usize,
    }
    impl VisitorMut for Substitution<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nested += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nested -= 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.nested > 0 {
                return ControlFlow::Continue(());
            }
            let column = match expr {
                Expr::CompoundIdentifier(idents) if idents.len() == 2 => match self.alias {
                    Some(alias) if idents[0].value.eq_ignore_ascii_case(alias) => {
                        Some(idents[1].value.clone())
                    }
                    _ => None,
                },
                Expr::Identifier(ident) if self.bare_allowed => Some(ident.value.clone()),
                _ => None,
            };
            if let Some(column) = column
                && let Some((_, replacement)) = self.columns.iter().find(|(name, _)| {
                    name.as_deref()
                        .is_some_and(|name| name.eq_ignore_ascii_case(&column))
                })
            {
                *expr = replacement.clone();
            }
            ControlFlow::Continue(())
        }
    }
    let mut substitution = Substitution {
        alias,
        columns,
        bare_allowed,
        nested: 0,
    };
    let _ = node.visit(&mut substitution);
}

/// The bare names in `expression` that the inline view also carries, as written.
/// A nested subquery is skipped: its own row sources resolve a name first.
fn bare_names(expression: &Expr, names: &[&str], found: &mut Vec<String>) {
    // Imported here: the module's other visitors implement the mutable trait, and a
    // module-level `Visit` would make their `visit` calls resolve to this one.
    use datafusion::sql::sqlparser::ast::{Visit as _, Visitor};

    struct Bare {
        names: Vec<String>,
        found: Vec<String>,
        nested: usize,
    }
    impl Visitor for Bare {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.nested += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.nested -= 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if self.nested > 0 {
                return ControlFlow::Continue(());
            }
            if let Expr::Identifier(ident) = expr
                && self
                    .names
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&ident.value))
            {
                self.found.push(ident.value.clone());
            }
            ControlFlow::Continue(())
        }
    }
    let mut bare = Bare {
        names: names.iter().map(|name| name.to_string()).collect(),
        found: Vec::new(),
        nested: 0,
    };
    let _ = expression.visit(&mut bare);
    found.extend(bare.found);
}

/// The expressions of the outer select that a substitution reaches.
fn select_expressions(select: &Select) -> Vec<&Expr> {
    let mut expressions = Vec::new();
    for item in &select.projection {
        if let SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) = item {
            expressions.push(expr);
        }
    }
    expressions.extend(select.selection.iter());
    expressions.extend(select.having.iter());
    expressions.extend(select.qualify.iter());
    expressions
}

/// Build the join for a correlated inline view and attach it to the outer row
/// source.
fn attach_correlated(
    select: &mut Select,
    site: &LateralSite,
    spelling: LateralSpelling,
    base_alias: &str,
    inner: &Query,
    scan: &LateralScan,
) -> Result<(), EmulatorError> {
    let supplied = match lateral_factor(select, site) {
        TableFactor::Derived { alias, .. } => alias.as_ref().map(|alias| alias.name.value.clone()),
        _ => None,
    };
    let _ = base_alias;
    let alias = supplied.unwrap_or_else(|| generated_lateral_name("view"));
    let alias_ident = ident::bare(&alias);
    let mut inner = inner.clone();
    let SetExpr::Select(inner_select) = inner.body.as_mut() else {
        return Err(unsupported_lateral());
    };
    // Every correlation key has to be part of the derived table's output for the
    // join condition to read it.
    let mut keys: Vec<(String, Correlation)> = Vec::new();
    for correlation in &scan.equalities {
        let known = keys.iter().any(|(_, existing)| {
            existing
                .inner_qualifier
                .eq_ignore_ascii_case(&correlation.inner_qualifier)
                && existing
                    .inner_column
                    .eq_ignore_ascii_case(&correlation.inner_column)
        });
        if !known {
            keys.push((
                generated_lateral_name("key"),
                clone_correlation(correlation),
            ));
        }
    }
    // The inline view keeps only the predicates over its own sources.
    inner_select.selection = scan.remaining.iter().cloned().reduce(|left, right| {
        binary(
            Expr::Nested(Box::new(left)),
            BinaryOperator::And,
            Expr::Nested(Box::new(right)),
        )
    });
    // An outer column a correlation equality covers is read through the inner
    // column of that equality: the two hold the same value on the rows the view
    // produces, so the projection keeps its order and the view's `DISTINCT`.
    substitute_outer_equalities(inner_select, &scan.equalities);
    let aggregating = matches!(scan.shape, LateralShape::Aggregate);
    for (name, correlation) in &keys {
        inner_select.projection.push(SelectItem::ExprWithAlias {
            expr: Expr::CompoundIdentifier(vec![
                ident::bare(&correlation.inner_qualifier),
                ident::quote(&correlation.inner_column),
            ]),
            alias: Ident::new(name),
        });
        // A grouping aggregate groups by the correlation too: it is constant per
        // outer row, so this adds no group.
        if aggregating && let GroupByExpr::Expressions(expressions, _) = &mut inner_select.group_by
        {
            expressions.push(Expr::CompoundIdentifier(vec![
                ident::bare(&correlation.inner_qualifier),
                ident::quote(&correlation.inner_column),
            ]));
        }
    }
    let mut on: Option<Expr> = None;
    for ((key, _), correlation) in keys.iter().zip(scan.equalities.iter()) {
        let predicate = binary(
            Expr::CompoundIdentifier(vec![alias_ident.clone(), Ident::new(key)]),
            BinaryOperator::Eq,
            Expr::CompoundIdentifier(vec![
                ident::bare(&correlation.outer_qualifier),
                ident::quote(&correlation.outer_column),
            ]),
        );
        on = Some(match on {
            Some(existing) => and(existing, predicate),
            None => predicate,
        });
    }
    // An outer predicate reads the outer row, which the join has; its inner
    // references become hidden pass-through columns.
    for predicate in &scan.outer_predicates {
        let mut exposed = predicate.clone();
        let sources = inner_source_aliases(inner_select);
        expose_inner_columns(&mut exposed, inner_select, &sources);
        on = Some(match on {
            Some(existing) => and(existing, exposed),
            None => exposed,
        });
    }
    if let Some(condition) = lateral_join_condition(select, site) {
        on = Some(match on {
            Some(existing) => and(existing, condition),
            None => condition,
        });
    }
    let on = on.unwrap_or_else(|| Expr::Value(Value::Boolean(true).into()));
    // A `LEFT JOIN` carrying `ON` keeps the unmatched outer row NULL-filled, which
    // is the one `ON` cell live executes; every other spelling keeps the inline
    // view's own rows, so an outer row without a group is dropped.
    let left = spelling == LateralSpelling::LeftOn;
    let join = Join {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner),
            alias: Some(TableAlias {
                explicit: false,
                name: alias_ident,
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        global: false,
        join_operator: if left {
            JoinOperator::Left(JoinConstraint::On(on))
        } else {
            JoinOperator::Inner(JoinConstraint::On(on))
        },
    };
    match site.join {
        Some(index) => {
            select.from[site.base].joins[index] = join;
        }
        None => {
            select.from.remove(site.element);
            select.from[site.base].joins.push(join);
        }
    }
    Ok(())
}

fn and(left: Expr, right: Expr) -> Expr {
    binary(
        Expr::Nested(Box::new(left)),
        BinaryOperator::And,
        Expr::Nested(Box::new(right)),
    )
}

fn clone_correlation(correlation: &Correlation) -> Correlation {
    Correlation {
        inner_qualifier: correlation.inner_qualifier.clone(),
        inner_column: correlation.inner_column.clone(),
        outer_qualifier: correlation.outer_qualifier.clone(),
        outer_column: correlation.outer_column.clone(),
    }
}

/// Read a covered outer column through the inner column that equals it.
fn substitute_outer_equalities(select: &mut Select, equalities: &[Correlation]) {
    struct Substitute<'a> {
        equalities: &'a [Correlation],
    }
    impl VisitorMut for Substitute<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::CompoundIdentifier(idents) = expr else {
                return ControlFlow::Continue(());
            };
            let [qualifier, column] = idents.as_slice() else {
                return ControlFlow::Continue(());
            };
            let Some(correlation) = self.equalities.iter().find(|correlation| {
                correlation
                    .outer_qualifier
                    .eq_ignore_ascii_case(&qualifier.value)
                    && correlation.outer_column.eq_ignore_ascii_case(&column.value)
            }) else {
                return ControlFlow::Continue(());
            };
            *expr = Expr::CompoundIdentifier(vec![
                ident::bare(&correlation.inner_qualifier),
                ident::quote(&correlation.inner_column),
            ]);
            ControlFlow::Continue(())
        }
    }
    for item in &mut select.projection {
        let _ = item.visit(&mut Substitute { equalities });
    }
}

/// Replace the inline view's own column references in `expression` with hidden
/// pass-through columns, which are added to the derived table so the join can read
/// them after the substitution.
fn expose_inner_columns(expression: &mut Expr, select: &mut Select, sources: &[String]) {
    let mut exposed: Vec<(String, String, String)> = Vec::new();
    let mut rewritten = expression.clone();
    struct Expose<'a> {
        sources: &'a [String],
        exposed: &'a mut Vec<(String, String, String)>,
        counter: usize,
    }
    impl VisitorMut for Expose<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::CompoundIdentifier(idents) = expr else {
                return ControlFlow::Continue(());
            };
            let [qualifier, column] = idents.as_slice() else {
                return ControlFlow::Continue(());
            };
            if !self
                .sources
                .iter()
                .any(|source| source.eq_ignore_ascii_case(&qualifier.value))
            {
                return ControlFlow::Continue(());
            }
            let name = format!("{}{}", generated_lateral_name("pass"), self.counter);
            self.counter += 1;
            self.exposed
                .push((qualifier.value.clone(), column.value.clone(), name.clone()));
            *expr = Expr::Identifier(Ident::new(name));
            ControlFlow::Continue(())
        }
    }
    let mut expose = Expose {
        sources,
        exposed: &mut exposed,
        counter: 0,
    };
    let _ = rewritten.visit(&mut expose);
    *expression = rewritten;
    for (qualifier, column, name) in exposed {
        select.projection.push(SelectItem::ExprWithAlias {
            expr: Expr::CompoundIdentifier(vec![ident::bare(&qualifier), ident::quote(&column)]),
            alias: Ident::new(name),
        });
    }
}

fn unsupported_lateral() -> EmulatorError {
    EmulatorError::Unsupported(
        "LATERAL supports an uncorrelated inline view, a projection of the outer row, and one \
         correlation equality with an optional aggregate"
            .to_string(),
    )
}

fn split_and(expression: Expr, out: &mut Vec<Expr>) {
    if let Expr::BinaryOp {
        left,
        op: BinaryOperator::And,
        right,
    } = expression
    {
        split_and(*left, out);
        split_and(*right, out);
    } else {
        out.push(expression);
    }
}

/// `inner.column = outer.column` (either side), when it is the correlation.
fn lateral_equality(
    expression: &Expr,
    inner_alias: &str,
    outer_alias: &str,
) -> Option<(String, String)> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = expression
    else {
        return None;
    };
    let columns = |expr: &Expr| -> Option<(String, String)> {
        let Expr::CompoundIdentifier(idents) = expr else {
            return None;
        };
        let [qualifier, column] = idents.as_slice() else {
            return None;
        };
        Some((qualifier.value.clone(), column.value.clone()))
    };
    let (left_alias, left_column) = columns(left)?;
    let (right_alias, right_column) = columns(right)?;
    if left_alias.eq_ignore_ascii_case(inner_alias) && right_alias.eq_ignore_ascii_case(outer_alias)
    {
        return Some((left_column, right_column));
    }
    if right_alias.eq_ignore_ascii_case(inner_alias) && left_alias.eq_ignore_ascii_case(outer_alias)
    {
        return Some((right_column, left_column));
    }
    None
}

fn references_alias(expression: &Expr, alias: &str) -> bool {
    let mut found = false;
    let _ = visit_expressions(expression, |expression| {
        if let Expr::CompoundIdentifier(idents) = expression
            && idents.len() == 2
            && idents[0].value.eq_ignore_ascii_case(alias)
        {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

/// Whether the factor carries an `AT`/`BEFORE`/`CHANGES` clause.
fn has_version_clause(factor: &TableFactor) -> bool {
    matches!(
        factor,
        TableFactor::Table {
            version: Some(_),
            ..
        }
    )
}

/// Whether the factor names a stored view.
async fn is_view_reference(session: &Session, factor: &TableFactor) -> bool {
    let TableFactor::Table { name, .. } = factor else {
        return false;
    };
    let parts = object_name_parts(name);
    let (database, schema, view) = match parts.as_slice() {
        [view] => (
            session.database.clone(),
            session.schema.clone(),
            view.clone(),
        ),
        [schema, view] => (session.database.clone(), schema.clone(), view.clone()),
        [database, schema, view] => (database.clone(), schema.clone(), view.clone()),
        _ => return false,
    };
    session
        .catalog()
        .view_definition(&database, &schema, &view)
        .await
        .is_some()
}

// ---------------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------------

/// The body of a `CREATE RECURSIVE VIEW`, as the recursive CTE it stands for.
///
/// `CREATE RECURSIVE VIEW v (a, b) AS (anchor UNION ALL recursive)` is documented
/// as a view whose body may name the view itself (`sql-reference/sql/create-view`,
/// "Recursive views"), which is exactly a recursive CTE over the view's name:
///
/// ```sql
/// CREATE VIEW v (a, b) AS (
///   WITH RECURSIVE v (a, b) AS (anchor UNION ALL recursive) SELECT * FROM v
/// )
/// ```
///
/// Two normalisations make the recursion plan:
///
/// * the recursive branch's projections are renamed to the declared columns. The
///   CTE maps its columns by position anyway, and the planner takes the recursive
///   term's output names from that projection: a bare `t.col` there makes the
///   union's schema ambiguous (`Schema contains qualified field name t.col and
///   unqualified field name col`).
/// * a bare `NULL` in the anchor branch is rejected rather than run. The planner
///   types a recursive column from the anchor alone, so `SELECT NULL … UNION ALL
///   SELECT t.id …` would return NULL for every row instead of failing.
pub fn recursive_view_body(
    view: &str,
    columns: &[Ident],
    query: Query,
) -> Result<(Query, Vec<String>), EmulatorError> {
    // `AS ( … )` arrives as a nested query; the CTE that replaces it is that
    // query, so a `WITH` of the view's own survives. Which side of the nesting
    // the parser puts that `WITH` on depends on the body (`… AS ( WITH … SELECT …
    // UNION ALL … )` keeps it outside), so both are carried over.
    let Query {
        with,
        body,
        order_by,
        limit_clause,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    let mut inner = match *body {
        SetExpr::Query(mut inner) => {
            if inner.with.is_none() {
                inner.with = with;
            }
            *inner
        }
        body => Query {
            with,
            body: Box::new(body),
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        },
    };
    let (anchor, recursive) = match inner.body.as_mut() {
        SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left,
            right,
        } => (left, right),
        _ => {
            return Err(EmulatorError::Sql(format!(
                "a recursive view's body must be <anchor> UNION ALL <recursive>: \
                 CREATE RECURSIVE VIEW {view} (…)"
            )));
        }
    };
    // Without a column list the names, and the spelling Snowflake reports for
    // them, come from the anchor branch.
    let (columns, display): (Vec<(String, Ident)>, Vec<String>) = if columns.is_empty() {
        let named = anchor_column_names(anchor).ok_or_else(|| {
            EmulatorError::Unsupported(format!(
                "a recursive view's anchor branch has no name for every column (a wildcard or an \
                 expression without an alias): list them, CREATE RECURSIVE VIEW {view} (a, b) AS …"
            ))
        })?;
        let display = named
            .iter()
            .map(|(_, spelling)| ident::display_ident(spelling))
            .collect();
        (named, display)
    } else {
        (
            columns
                .iter()
                .map(|ident| (ident::key_ident(ident), ident.clone()))
                .collect(),
            Vec::new(),
        )
    };
    let columns = columns.as_slice();
    let cte_name = ident::quote(view);
    // A branch may itself be parenthesised (`AS ((SELECT …) UNION ALL …)`), and
    // the checks below are per `SELECT`: look through the nesting.
    if let Some(select) = branch_select(recursive.as_mut()) {
        for (index, item) in select.projection.iter_mut().enumerate() {
            let Some((_, column)) = columns.get(index) else {
                break;
            };
            let column = column.clone();
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: column,
                    };
                }
                SelectItem::ExprWithAlias { alias, .. } => *alias = column,
                _ => {}
            }
        }
    }
    // A `WITH` written inside the body is hoisted to the wrapper: a CTE declared
    // inside a recursive CTE is not bound when the recursion is planned.
    let mut ctes = inner
        .with
        .take()
        .map(|with| with.cte_tables)
        .unwrap_or_default();
    let mut outer = plain_select();
    outer.projection = vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())];
    outer.from = vec![TableWithJoins {
        relation: TableFactor::Table {
            name: ObjectName::from(vec![cte_name.clone()]),
            alias: None,
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        },
        joins: Vec::new(),
    }];
    ctes.push(Cte {
        alias: TableAlias {
            explicit: false,
            name: cte_name,
            columns: columns
                .iter()
                .map(|(_, spelling)| TableAliasColumnDef {
                    name: spelling.clone(),
                    data_type: None,
                })
                .collect(),
            at: None,
        },
        query: Box::new(inner),
        from: None,
        materialized: None,
        closing_paren_token: AttachedToken::empty(),
    });
    Ok((
        Query {
            with: Some(With {
                with_token: AttachedToken::empty(),
                recursive: true,
                cte_tables: ctes,
            }),
            body: Box::new(SetExpr::Select(Box::new(outer))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        },
        display,
    ))
}

/// The output names of the anchor branch, lower-cased to the storage form the
/// rest of the engine addresses a name by.
///
/// `None` when a column has no name of its own: a wildcard, whose shape belongs to
/// the row source, or an expression, which [`name_output_columns`] would have to
/// alias from its own text.
fn anchor_column_names(branch: &SetExpr) -> Option<Vec<(String, Ident)>> {
    let select = match branch {
        SetExpr::Select(select) => select,
        SetExpr::Query(query) => return anchor_column_names(&query.body),
        _ => return None,
    };
    select
        .projection
        .iter()
        .map(|item| {
            let (storage, spelling) = match item {
                SelectItem::ExprWithAlias { alias, .. } => (ident::key_ident(alias), alias.clone()),
                SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                    (ident::key_ident(ident), ident.clone())
                }
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(idents)) => {
                    let ident = idents.last()?;
                    (ident::key_ident(ident), ident.clone())
                }
                // `MIN(id)` and `1` name their own column the way
                // [`name_output_columns`] would alias it; the spelling is quoted
                // so the display keeps the text rather than folding it.
                SelectItem::UnnamedExpr(expr) => {
                    let text = expr_output_name(expr).unwrap_or_else(|| expr.to_string());
                    (text.to_lowercase(), ident::quote(&text))
                }
                _ => return None,
            };
            Some((storage, spelling))
        })
        .collect()
}

/// The `SELECT` a branch of a recursive view's body amounts to, looking through
/// the parentheses the body may wrap it in.
fn branch_select(branch: &mut SetExpr) -> Option<&mut Select> {
    match branch {
        SetExpr::Select(select) => Some(select),
        SetExpr::Query(query) => branch_select(query.body.as_mut()),
        _ => None,
    }
}

/// Replace a reference to a view with the view's own query.
///
/// Views are stored as text and expanded here, so a view sees its base tables as
/// they are at query time. Returns `true` when the factor was a view.
/// Resolve a view body's table references against the **view's** namespace.
///
/// Snowflake resolves an unqualified table name in a view definition against the
/// schema that holds the view, not against the caller's current schema. The body
/// is qualified once when the view is created, and again when an older stored
/// definition is expanded, so reads and the lock planner agree on the base
/// tables.
pub fn qualify_view_tables(query: &mut Query, database: &str, schema: &str) {
    let mut qualifier = ViewTableQualifier {
        database: database.to_lowercase(),
        schema: schema.to_lowercase(),
        ctes: Vec::new(),
    };
    let _ = query.visit(&mut qualifier);
}

struct ViewTableQualifier {
    database: String,
    schema: String,
    /// CTE names visible at each query level.
    ctes: Vec<HashSet<String>>,
}

fn object_name_part(name: &str) -> ObjectNamePart {
    ObjectNamePart::Identifier(Ident::with_quote('"', name.to_string()))
}

impl VisitorMut for ViewTableQualifier {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let names = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| cte.alias.name.value.to_lowercase())
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        self.ctes.push(names);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.ctes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, name: &mut ObjectName) -> ControlFlow<()> {
        let parts = name
            .0
            .iter()
            .filter_map(ObjectNamePart::as_ident)
            .collect::<Vec<_>>();
        // Leave functions/other relation parts alone.
        if parts.len() != name.0.len() {
            return ControlFlow::Continue(());
        }
        if parts.len() == 1
            && self
                .ctes
                .iter()
                .rev()
                .any(|ctes| ctes.contains(&parts[0].value.to_lowercase()))
        {
            return ControlFlow::Continue(());
        }
        match parts.len() {
            1 => {
                let table = name.0[0].clone();
                name.0 = vec![
                    object_name_part(&self.database),
                    object_name_part(&self.schema),
                    table,
                ];
            }
            2 => {
                let schema_part = name.0[0].clone();
                let table = name.0[1].clone();
                name.0 = vec![object_name_part(&self.database), schema_part, table];
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

async fn expand_view(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<bool, EmulatorError> {
    let TableFactor::Table { name, alias, .. } = factor else {
        return Ok(false);
    };
    // A `WITH` binding shadows a view of the same name, which is how a recursive
    // view is stored: `WITH RECURSIVE v (…) AS (…) SELECT * FROM v`. Expanding the
    // name against the catalog would expand the view into itself. Only an
    // unqualified name can be a binding: `db.sch.v` is the view, whatever `v`
    // names in the enclosing `WITH`.
    if name.0.len() == 1 && scope.cte_columns(&last_ident_key(name)).is_some() {
        return Ok(false);
    }
    let parts = object_name_parts(name);
    let (database, schema, view) = match parts.as_slice() {
        [view] => (
            session.database.clone(),
            session.schema.clone(),
            view.clone(),
        ),
        [schema, view] => (session.database.clone(), schema.clone(), view.clone()),
        [database, schema, view] => (database.clone(), schema.clone(), view.clone()),
        _ => return Ok(false),
    };
    let Some(definition) = session
        .catalog()
        .view_definition(&database, &schema, &view)
        .await
    else {
        return Ok(false);
    };
    let statements = Parser::parse_sql(&SnowflakeDialect {}, &definition.sql).map_err(|error| {
        EmulatorError::Sql(format!(
            "stored definition of view '{}' no longer parses: {error}",
            definition.name
        ))
    })?;
    let Some(Statement::Query(mut query)) = statements.into_iter().next() else {
        return Err(EmulatorError::Sql(format!(
            "stored definition of view '{}' is not a query",
            definition.name
        )));
    };
    qualify_view_tables(&mut query, &database, &schema);
    scope.enter_view()?;
    let outcome = rewrite_query(session, &mut query, scope).await;
    scope.leave_view();
    outcome?;
    // The view is inlined as a derived table below, so its output names have to
    // be settled before the outer query asks for them.
    let repeated = name_output_columns(scope, &mut query)?;
    let mut alias = alias.clone().or_else(|| {
        Some(TableAlias {
            explicit: false,
            // Quoted: the inlined body is re-serialised for the planner, and a
            // view whose name is not a bare identifier (`"my view"`) would
            // otherwise produce a derived-table alias that does not parse.
            name: ident::quote(&last_ident_key(name)),
            columns: Vec::new(),
            at: None,
        })
    });
    // `CREATE VIEW v (a, b) AS …` renames the body's output columns. Without this
    // the expansion exposed the body's own names (`SELECT *` showed the
    // expression's text), which is what the declared list exists to override.
    if let Some(alias) = &mut alias
        && definition.columns_declared
        && definition.columns.len() == output_column_count(&query.body)
    {
        alias.columns = definition
            .columns
            .iter()
            .map(
                |column| datafusion::sql::sqlparser::ast::TableAliasColumnDef {
                    name: Ident::with_quote('"', column.to_lowercase()),
                    data_type: None,
                },
            )
            .collect();
    }
    scope.record_ambiguous(
        alias.as_ref().map(|alias| alias.name.value.as_str()),
        repeated,
    );
    *factor = TableFactor::Derived {
        lateral: false,
        subquery: query,
        alias,
        sample: None,
    };
    Ok(true)
}

// ---------------------------------------------------------------------------
// Time Travel: AT / BEFORE / CHANGES
// ---------------------------------------------------------------------------

/// Replace a `FROM t AT(...)` / `BEFORE(...)` / `CHANGES(...)` reference with a
/// temporary view of the Delta version(s) the clause selects.
///
/// The version is pinned on the `SnowflakeTable` provider itself, so the column
/// mapping (hidden `TIMESTAMP_TZ` offsets, time columns, variants) still applies;
/// the only difference from a normal read is the Delta version.
async fn rewrite_time_travel(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let TableFactor::Table {
        name,
        alias,
        version,
        ..
    } = factor
    else {
        return Ok(());
    };
    let version = version.take().expect("has_version checked");
    let name = name.clone();
    let alias = alias
        .as_ref()
        .map(|alias| alias.name.value.clone())
        .unwrap_or_else(|| last_ident_key(&name));
    let parts = object_name_parts(&name);
    let (database, schema, table) = match parts.as_slice() {
        [table] => (
            session.database.clone(),
            session.schema.clone(),
            table.clone(),
        ),
        [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
        [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
        _ => return Err(EmulatorError::InvalidIdentifier(name.to_string())),
    };
    let provider = session.table_provider(&database, &schema, &table).await?;
    let Some(snowflake) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Err(EmulatorError::Unsupported(
            "Time Travel is only supported for Delta-backed tables".to_string(),
        ));
    };
    let snowflake = snowflake.clone();

    let (temporary, provider) = match &version {
        TableVersion::Function(expression) => {
            let clause = time_travel::parse_clause(expression)?;
            let (chosen, resolved) =
                time_travel::resolve_table(session, &snowflake, &clause).await?;
            let versioned = chosen.at_version(Some(resolved)).await?;
            (
                format!("__sf_hidden_time_travel_{resolved}"),
                Arc::new(versioned) as Arc<dyn datafusion::datasource::TableProvider>,
            )
        }
        TableVersion::VersionAsOf(expression) => {
            let resolved = match &expression {
                Expr::Value(value) => match &value.value {
                    Value::Number(text, _) => text.parse::<u64>().map_err(|_| {
                        EmulatorError::Sql(format!("invalid table version '{text}'"))
                    })?,
                    _ => return Err(EmulatorError::Sql("invalid table version".to_string())),
                },
                _ => return Err(EmulatorError::Sql("invalid table version".to_string())),
            };
            time_travel::check_retention(&snowflake, resolved).await?;
            let versioned = snowflake.at_version(Some(resolved)).await?;
            (
                format!("__sf_hidden_time_travel_{resolved}"),
                Arc::new(versioned) as Arc<dyn datafusion::datasource::TableProvider>,
            )
        }
        TableVersion::Changes { at, end, .. } => {
            let provider =
                super::time_travel::changes_view(session, &snowflake, at, end.as_ref()).await?;
            ("__sf_hidden_changes".to_string(), provider)
        }
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "{other} is not supported by this emulator"
            )));
        }
    };

    // One temporary table per (query, table): the name is unique per statement.
    let temporary = format!("{temporary}_{}", uuid::Uuid::new_v4().simple());
    session
        .context
        .register_table(temporary.as_str(), provider)?;
    scope.register(temporary.clone());

    *factor = TableFactor::Table {
        name: ObjectName::from(vec![Ident::new(temporary)]),
        alias: Some(TableAlias {
            explicit: false,
            name: Ident::new(alias),
            columns: Vec::new(),
            at: None,
        }),
        args: None,
        with_hints: Vec::new(),
        version: None,
        with_ordinality: false,
        partitions: Vec::new(),
        json_path: None,
        sample: None,
        index_hints: Vec::new(),
    };
    Ok(())
}

// ---------------------------------------------------------------------------
// PIVOT / UNPIVOT
// ---------------------------------------------------------------------------

/// `PIVOT` becomes conditional aggregation
/// (<https://docs.snowflake.com/en/sql-reference/constructs/pivot>):
///
/// ```sql
/// SELECT <group columns>,
///        SUM(IFF(dept = 1, amount, NULL)) AS "1"
///   FROM ...
///  GROUP BY <group columns>
/// ```
async fn rewrite_pivot(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let TableFactor::Pivot {
        table,
        aggregate_functions,
        value_column,
        value_source,
        default_on_null,
        alias,
    } = factor.clone()
    else {
        return Ok(());
    };
    if value_column.len() != 1 {
        return Err(EmulatorError::Unsupported(
            "PIVOT with more than one FOR column is not supported".to_string(),
        ));
    }
    let pivot_column = value_column[0].clone();
    let values = match value_source {
        PivotValueSource::List(values) => values,
        _ => {
            return Err(EmulatorError::Unsupported(
                "PIVOT ... FOR ... IN (ANY | <subquery>) is not supported; list the values \
                 explicitly"
                    .to_string(),
            ));
        }
    };
    let relation = relation_columns(session, &table, scope)
        .await
        .ok_or_else(|| {
            EmulatorError::Unsupported(
                "PIVOT needs the row source's column list, which cannot be resolved for this \
                 FROM clause"
                    .to_string(),
            )
        })?;
    let referenced = pivot_referenced_columns(&aggregate_functions, &pivot_column);
    let group_columns: Vec<String> = relation
        .columns
        .iter()
        .filter(|column| {
            !referenced
                .iter()
                .any(|name| name.eq_ignore_ascii_case(column))
        })
        .cloned()
        .collect();

    let mut select = plain_select();
    select.projection = group_columns
        .iter()
        .map(|column| SelectItem::UnnamedExpr(Expr::Identifier(ident::quote(column))))
        .collect();
    let multiple = aggregate_functions.len() > 1;
    for aggregate in &aggregate_functions {
        for value in &values {
            let column = pivot_output_name(value, aggregate, multiple);
            let expression = conditional_aggregate(
                aggregate,
                &pivot_column,
                &value.expr,
                default_on_null.as_ref(),
            );
            select.projection.push(SelectItem::ExprWithAlias {
                expr: expression,
                alias: ident::quote(&column),
            });
        }
    }
    if !group_columns.is_empty() {
        select.group_by = GroupByExpr::Expressions(
            group_columns
                .iter()
                .map(|column| Expr::Identifier(ident::quote(column)))
                .collect(),
            Vec::new(),
        );
    }
    select.from = vec![TableWithJoins {
        relation: *table,
        joins: Vec::new(),
    }];
    *factor = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(Query {
            with: None,
            body: Box::new(SetExpr::Select(Box::new(select))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }),
        alias: alias.or_else(|| {
            relation.qualifier.map(|name| TableAlias {
                explicit: false,
                name: Ident::new(name),
                columns: Vec::new(),
                at: None,
            })
        }),
        sample: None,
    };
    Ok(())
}

/// Columns the aggregate functions and the `FOR` column mention, which therefore
/// cannot be grouping columns.
fn pivot_referenced_columns(aggregates: &[ExprWithAlias], pivot_column: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    let mut push = |expr: &Expr| {
        let _ = visit_expressions(expr, |expr| {
            if let Expr::Identifier(ident) = expr {
                names.push(ident.value.clone());
            }
            if let Expr::CompoundIdentifier(idents) = expr
                && let Some(ident) = idents.last()
            {
                names.push(ident.value.clone());
            }
            ControlFlow::<()>::Continue(())
        });
    };
    push(pivot_column);
    for aggregate in aggregates {
        push(&aggregate.expr);
    }
    names
}

fn pivot_output_name(value: &ExprWithAlias, aggregate: &ExprWithAlias, multiple: bool) -> String {
    let base = value
        .alias
        .as_ref()
        .map(|alias| alias.value.clone())
        .unwrap_or_else(|| match &value.expr {
            Expr::Value(value) => match &value.value {
                Value::SingleQuotedString(text)
                | Value::DoubleQuotedString(text)
                | Value::Number(text, _) => text.clone(),
                other => other.to_string(),
            },
            other => other.to_string(),
        });
    // An aggregate alias (or, with several aggregates, the function name) is
    // appended as `_ALIAS` / `_FUNCTION`.
    let suffix = aggregate
        .alias
        .as_ref()
        .map(|alias| alias.value.clone())
        .or_else(|| {
            multiple.then(|| match &aggregate.expr {
                Expr::Function(function) => last_ident_key(&function.name).to_uppercase(),
                _ => String::new(),
            })
        })
        .unwrap_or_default();
    if suffix.is_empty() {
        base
    } else {
        format!("{base}_{}", suffix.to_uppercase())
    }
}

/// `AGG(IFF(<pivot column> = <value>, <arg>, NULL) ...)`, or `AGG(1)` counting
/// matches for `COUNT(*)`.
fn conditional_aggregate(
    aggregate: &ExprWithAlias,
    pivot_column: &Expr,
    value: &Expr,
    default_on_null: Option<&Expr>,
) -> Expr {
    let Expr::Function(function) = &aggregate.expr else {
        return aggregate.expr.clone();
    };
    let condition = binary(pivot_column.clone(), BinaryOperator::Eq, value.clone());
    let mut function = function.clone();
    if let FunctionArguments::List(list) = &function.args {
        let mut args = Vec::with_capacity(list.args.len());
        for argument in &list.args {
            args.push(match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(number("1")))
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Case {
                        case_token: AttachedToken::empty(),
                        end_token: AttachedToken::empty(),
                        operand: None,
                        conditions: vec![CaseWhen {
                            condition: condition.clone(),
                            result: expr.clone(),
                        }],
                        else_result: Some(Box::new(Expr::Value(Value::Null.into()))),
                    }))
                }
                other => other.clone(),
            });
        }
        function.args = FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: list.duplicate_treatment,
            args,
            clauses: list.clauses.clone(),
        });
    }
    let aggregated = Expr::Function(function);
    match default_on_null {
        Some(default) => Expr::Function(Function {
            name: ObjectName::from(vec![Ident::new("coalesce")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(aggregated)),
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(default.clone())),
                ],
                clauses: Vec::new(),
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: Vec::new(),
        }),
        None => aggregated,
    }
}

/// `UNPIVOT` becomes a `UNION ALL` of one branch per column
/// (<https://docs.snowflake.com/en/sql-reference/constructs/unpivot>).
async fn rewrite_unpivot(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let TableFactor::Unpivot {
        table,
        value,
        name,
        columns,
        null_inclusion,
        alias,
    } = factor.clone()
    else {
        return Ok(());
    };
    let relation = relation_columns(session, &table, scope)
        .await
        .ok_or_else(|| {
            EmulatorError::Unsupported(
                "UNPIVOT needs the row source's column list, which cannot be resolved for this \
                 FROM clause"
                    .to_string(),
            )
        })?;
    // Resolve each IN-list identifier against the row source's columns. The
    // casing pass skips UNPIVOT's column list (its `factor_sources` declines
    // the `Unpivot` factor), so the identifiers reach here as written and
    // this rewrite owns their resolution, with the same rule a bare reference
    // gets: an exact display match resolves to that column, and anything else
    // is `000904` as live answers. A resolved identifier whose storage key is
    // not the written spelling's fold is rewritten to the key, so the value
    // expression reads the column the label names — a quoted `"x"` over
    // `(x, "x")` must read the quoted column, not the first one the planner
    // folds the spelling to.
    let mut resolved: Vec<Option<(String, Expr, String)>> = Vec::with_capacity(columns.len());
    for column in &columns {
        let entry = match &column.expr {
            Expr::Identifier(written)
                if !relation.columns.is_empty()
                    && !super::casing::is_rewritten_keyword(written) =>
            {
                let (key, display) = resolve_unpivot_ident(written, &relation)?;
                let expr = if key == written.value.to_lowercase() {
                    column.expr.clone()
                } else {
                    Expr::Identifier(ident::quote(&key))
                };
                Some((key, expr, display))
            }
            _ => None,
        };
        resolved.push(entry);
    }
    let unpivoted: Vec<String> = columns
        .iter()
        .map(|column| match &column.expr {
            Expr::Identifier(ident) => ident.value.clone(),
            other => other.to_string(),
        })
        .collect();
    let other_columns: Vec<String> = relation
        .columns
        .iter()
        .filter(|key| {
            // A resolved IN-list column is excluded by its storage key; an
            // unresolved expression is excluded by its written text.
            let by_key = resolved
                .iter()
                .any(|entry| entry.as_ref().is_some_and(|(k, _, _)| k == *key));
            let by_text = resolved.iter().zip(columns.iter()).any(|(entry, column)| {
                entry.is_none()
                    && match &column.expr {
                        Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case(key),
                        other => other.to_string().eq_ignore_ascii_case(key),
                    }
            });
            !by_key && !by_text
        })
        .cloned()
        .collect();
    let include_nulls = matches!(null_inclusion, Some(NullInclusion::IncludeNulls));
    // The value column parses as an expression; a plain identifier contributes
    // only its value here. Display writes the quote characters of a quoted
    // identifier, and quoting that again would mint an alias whose name
    // carries literal quotes.
    let value_name = match &value {
        Expr::Identifier(ident) => ident.value.clone(),
        other => other.to_string(),
    };
    let mut branches: Vec<SetExpr> = Vec::new();
    for (index, column) in columns.iter().enumerate() {
        // The value expression and the name-column label both come from the
        // resolution above when there is one: the expression reads the
        // resolved column's key, and the label is its display spelling (an
        // unquoted `jan` labels its row `JAN`, a quoted `"Jan"` keeps its
        // case). An explicit alias labels the row with the alias's own
        // spelling (`jan AS january` → `JANUARY`). Without a resolution the
        // label falls back to the written spelling, as before.
        let (value_expr, label) = match (&resolved[index], &column.alias) {
            (Some((_, expr, display)), alias) => {
                let label = match alias {
                    Some(alias) => ident::display_ident(alias),
                    None => display.clone(),
                };
                (expr.clone(), label)
            }
            (None, alias) => {
                let label = match alias {
                    Some(alias) => ident::display_ident(alias),
                    None => match &column.expr {
                        Expr::Identifier(written) => {
                            bare_column_display(None, written, std::slice::from_ref(&relation))
                        }
                        _ => unpivoted[index].clone(),
                    },
                };
                (column.expr.clone(), label)
            }
        };
        let mut select = plain_select();
        select.projection = other_columns
            .iter()
            .map(|column| SelectItem::UnnamedExpr(Expr::Identifier(ident::quote(column))))
            .collect();
        // Live puts the name column before the value column
        // (`sql-reference/constructs/unpivot`: the example answers
        // `EMPID, DEPT, MONTH, SALES`).
        select.projection.push(SelectItem::ExprWithAlias {
            expr: Expr::Value(Value::SingleQuotedString(label).into()),
            alias: ident::quote(&name.value),
        });
        select.projection.push(SelectItem::ExprWithAlias {
            expr: value_expr.clone(),
            alias: ident::quote(&value_name),
        });
        if !include_nulls {
            select.selection = Some(Expr::IsNotNull(Box::new(value_expr)));
        }
        select.from = vec![TableWithJoins {
            relation: (*table).clone(),
            joins: Vec::new(),
        }];
        branches.push(SetExpr::Select(Box::new(select)));
    }
    let mut body = branches.remove(0);
    for branch in branches {
        body = SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left: Box::new(body),
            right: Box::new(branch),
        };
    }
    *factor = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(Query {
            with: None,
            body: Box::new(body),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }),
        alias: alias.or_else(|| {
            relation.qualifier.map(|name| TableAlias {
                explicit: false,
                name: Ident::new(name),
                columns: Vec::new(),
                at: None,
            })
        }),
        sample: None,
    };
    Ok(())
}

/// Resolve an UNPIVOT IN-list identifier against the row source's columns,
/// the same rule `casing::resolve_column_spellings` applies to a bare
/// reference: an exact display match resolves to that column's storage key
/// and display spelling, and anything else — a spelling that folds onto a
/// column's display without matching it (`Jan` against a quoted-created
/// `"Jan"`), or a name that matches no column — is `000904 invalid
/// identifier` as live answers (`sql-reference/identifiers-syntax`).
fn resolve_unpivot_ident(
    written: &Ident,
    relation: &Relation,
) -> Result<(String, String), EmulatorError> {
    let display = ident::display_ident(written);
    for (index, key) in relation.columns.iter().enumerate() {
        let column_display = relation
            .displays
            .get(index)
            .cloned()
            .unwrap_or_else(|| snowflake_name(key));
        if column_display == display {
            return Ok((key.clone(), column_display));
        }
    }
    Err(super::casing::invalid_identifier(std::slice::from_ref(
        written,
    )))
}

// ---------------------------------------------------------------------------
// CONNECT BY
// ---------------------------------------------------------------------------

const CONNECT_BY_CTE: &str = "__sf_connect_by";
const CONNECT_BY_LEVEL: &str = "__sf_hidden_level";
const CONNECT_BY_ROOT: &str = "__sf_hidden_root_";
const CONNECT_BY_PATH: &str = "__sf_hidden_path";

/// Rewrite `SELECT ... START WITH ... CONNECT BY ...` into a recursive CTE
/// (<https://docs.snowflake.com/en/sql-reference/constructs/connect-by>).
///
/// The CTE carries the source columns plus a hidden `LEVEL`, so the original
/// select list, `WHERE`, `GROUP BY` and `ORDER BY` keep working unchanged once
/// the hierarchy has been materialised. `WHERE` filters the hierarchy, which is
/// what the documentation specifies ("filters in a WHERE clause are processed
/// after the CONNECT BY").
async fn build_connect_by(
    session: &Session,
    select: &mut Select,
    order_by: Option<&mut OrderBy>,
    scope: &Scope,
) -> Result<Cte, EmulatorError> {
    let clauses = std::mem::take(&mut select.connect_by);
    let mut start_with = None;
    let mut relationships = Vec::new();
    for clause in clauses {
        match clause {
            ConnectByKind::StartWith { condition, .. } => start_with = Some(*condition),
            ConnectByKind::ConnectBy {
                relationships: conditions,
                ..
            } => relationships.extend(conditions),
        }
    }
    if relationships.is_empty() {
        return Err(EmulatorError::Sql(
            "CONNECT BY requires at least one relationship".to_string(),
        ));
    }
    if select.from.len() != 1 || !select.from[0].joins.is_empty() {
        return Err(EmulatorError::Unsupported(
            "CONNECT BY is only implemented for a single table or view; joins inside the \
             hierarchical source are not supported"
                .to_string(),
        ));
    }
    let relation = relation_columns(session, &select.from[0].relation, scope)
        .await
        .ok_or_else(|| {
            EmulatorError::Unsupported(
                "CONNECT BY needs the row source's column list, which cannot be resolved for \
                 this FROM clause"
                    .to_string(),
            )
        })?;
    let source_alias = relation.qualifier.clone();
    let columns = relation.columns.clone();
    let parent = "p";

    // Pseudo-columns referenced by the query become hidden CTE columns.
    let roots = connect_by_roots(select);
    let paths = connect_by_paths(select);

    let source_columns = || -> Vec<SelectItem> {
        columns
            .iter()
            .map(|column| {
                // Always qualified: the recursive term joins the source to the
                // CTE, so an unqualified column would be ambiguous.
                SelectItem::ExprWithAlias {
                    expr: column_ident(source_alias.as_deref(), column, true),
                    alias: ident::quote(column),
                }
            })
            .collect()
    };

    let mut anchor = plain_select();
    anchor.projection = source_columns();
    anchor.projection.push(SelectItem::ExprWithAlias {
        expr: number("1"),
        alias: Ident::new(CONNECT_BY_LEVEL),
    });
    for root in &roots {
        anchor.projection.push(SelectItem::ExprWithAlias {
            expr: column_ident(source_alias.as_deref(), root, false),
            alias: Ident::new(format!("{CONNECT_BY_ROOT}{root}")),
        });
    }
    for (index, path) in paths.iter().enumerate() {
        anchor.projection.push(SelectItem::ExprWithAlias {
            expr: column_ident(source_alias.as_deref(), &path.column, false),
            alias: Ident::new(format!("{CONNECT_BY_PATH}_{index}")),
        });
    }
    anchor.from = select.from.clone();
    anchor.selection = start_with;

    let mut recursive = plain_select();
    recursive.projection = source_columns();
    recursive.projection.push(SelectItem::ExprWithAlias {
        expr: binary(
            Expr::CompoundIdentifier(vec![Ident::new(parent), Ident::new(CONNECT_BY_LEVEL)]),
            BinaryOperator::Plus,
            number("1"),
        ),
        alias: Ident::new(CONNECT_BY_LEVEL),
    });
    for root in &roots {
        recursive.projection.push(SelectItem::ExprWithAlias {
            expr: Expr::CompoundIdentifier(vec![
                Ident::new(parent),
                Ident::new(format!("{CONNECT_BY_ROOT}{root}")),
            ]),
            alias: Ident::new(format!("{CONNECT_BY_ROOT}{root}")),
        });
    }
    for (index, path) in paths.iter().enumerate() {
        let separator = path.separator.clone();
        let mut step = Expr::CompoundIdentifier(vec![
            Ident::new(parent),
            Ident::new(format!("{CONNECT_BY_PATH}_{index}")),
        ]);
        step = binary(step, BinaryOperator::StringConcat, separator);
        step = binary(
            step,
            BinaryOperator::StringConcat,
            column_ident(source_alias.as_deref(), &path.column, true),
        );
        recursive.projection.push(SelectItem::ExprWithAlias {
            expr: step,
            alias: Ident::new(format!("{CONNECT_BY_PATH}_{index}")),
        });
    }
    recursive.from = select.from.clone();
    recursive.from.push(TableWithJoins {
        relation: TableFactor::Table {
            name: ObjectName::from(vec![Ident::new(CONNECT_BY_CTE)]),
            alias: Some(TableAlias {
                explicit: false,
                name: Ident::new(parent),
                columns: Vec::new(),
                at: None,
            }),
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        },
        joins: Vec::new(),
    });
    // `PRIOR x` refers to the parent row; `LEVEL` bounds the recursion so that
    // cyclic data terminates instead of looping forever.
    let mut conditions = Vec::new();
    for relationship in relationships {
        let mut condition = prior_to_parent(relationship, parent);
        // The side of the predicate without `PRIOR` belongs to the source row,
        // which shares its column names with the parent CTE row.
        if let Some(alias) = source_alias.as_deref() {
            qualify_source_side(&mut condition, alias);
        }
        conditions.push(condition);
    }
    conditions.push(binary(
        Expr::CompoundIdentifier(vec![Ident::new(parent), Ident::new(CONNECT_BY_LEVEL)]),
        BinaryOperator::Lt,
        number("1000"),
    ));
    // `conditions` always contains at least the recursion guard.
    recursive.selection = Some(
        conditions
            .into_iter()
            .reduce(|left, right| {
                binary(
                    Expr::Nested(Box::new(left)),
                    BinaryOperator::And,
                    Expr::Nested(Box::new(right)),
                )
            })
            .expect("CONNECT BY conditions"),
    );

    let mut cte_columns: Vec<TableAliasColumnDef> = columns
        .iter()
        .map(|column| TableAliasColumnDef::from_name(column.clone()))
        .collect();
    cte_columns.push(TableAliasColumnDef::from_name(CONNECT_BY_LEVEL));
    for root in &roots {
        cte_columns.push(TableAliasColumnDef::from_name(format!(
            "{CONNECT_BY_ROOT}{root}"
        )));
    }
    for index in 0..paths.len() {
        cte_columns.push(TableAliasColumnDef::from_name(format!(
            "{CONNECT_BY_PATH}_{index}"
        )));
    }

    // The outer query now reads the hierarchy through the CTE, keeping the
    // original qualifier so `t.col` references still resolve.
    rewrite_pseudo_columns(select, order_by, source_alias.as_deref(), &roots, &paths);
    select.from = vec![TableWithJoins {
        relation: TableFactor::Table {
            name: ObjectName::from(vec![Ident::new(CONNECT_BY_CTE)]),
            alias: source_alias.clone().map(|name| TableAlias {
                explicit: false,
                name: Ident::new(name),
                columns: Vec::new(),
                at: None,
            }),
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        },
        joins: Vec::new(),
    }];

    Ok(Cte {
        alias: TableAlias {
            explicit: false,
            name: Ident::new(CONNECT_BY_CTE),
            columns: cte_columns,
            at: None,
        },
        query: Box::new(Query {
            with: None,
            body: Box::new(SetExpr::SetOperation {
                op: SetOperator::Union,
                set_quantifier: SetQuantifier::All,
                left: Box::new(SetExpr::Select(Box::new(anchor))),
                right: Box::new(SetExpr::Select(Box::new(recursive))),
            }),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }),
        from: None,
        materialized: None,
        closing_paren_token: AttachedToken::empty(),
    })
}

/// Column names referenced as `CONNECT_BY_ROOT <column>`.
fn connect_by_roots(select: &Select) -> Vec<String> {
    pseudo_column_arguments(select, "CONNECT_BY_ROOT")
}

/// `SYS_CONNECT_BY_PATH(<column>, <separator>)` occurrences.
fn connect_by_paths(select: &Select) -> Vec<PathSpec> {
    struct Collector {
        paths: Vec<PathSpec>,
    }
    impl VisitorMut for Collector {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            if !last_ident_key(&function.name).eq_ignore_ascii_case("SYS_CONNECT_BY_PATH") {
                return ControlFlow::Continue(());
            }
            let FunctionArguments::List(list) = &function.args else {
                return ControlFlow::Continue(());
            };
            let mut arguments = list.args.iter().filter_map(|argument| match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(ident))) => {
                    Some(Some(ident.value.clone()))
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expression_text(expr)),
                _ => None,
            });
            let Some(Some(column)) = arguments.next() else {
                return ControlFlow::Continue(());
            };
            let separator = arguments
                .next()
                .flatten()
                .map(|text| Expr::Value(Value::SingleQuotedString(text).into()))
                .unwrap_or_else(|| {
                    Expr::Value(Value::SingleQuotedString(" -> ".to_string()).into())
                });
            let separator_text = expression_text(&separator).unwrap_or_else(|| " -> ".to_string());
            self.paths.push(PathSpec {
                column,
                separator,
                separator_text,
            });
            ControlFlow::Continue(())
        }
    }
    let mut collector = Collector { paths: Vec::new() };
    let mut copy = select.clone();
    let _ = copy.visit(&mut collector);
    collector.paths
}

#[derive(Clone)]
struct PathSpec {
    column: String,
    separator: Expr,
    separator_text: String,
}

/// `CONNECT_BY_ROOT (x)` keeps the parentheses as an `Expr::Nested`.
fn unwrap_nested(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(inner) => unwrap_nested(inner),
        other => other,
    }
}

fn expression_text(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => Some(text.clone()),
            _ => None,
        },
        Expr::Identifier(ident) => Some(ident.value.clone()),
        _ => None,
    }
}

fn pseudo_column_arguments(select: &Select, name: &str) -> Vec<String> {
    struct Collector {
        name: String,
        columns: Vec<String>,
    }
    impl VisitorMut for Collector {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            // `CONNECT_BY_ROOT x` parses as a prefix operator, not a call.
            if let Expr::Prefixed { prefix, value } = expr
                && prefix.value.eq_ignore_ascii_case(&self.name)
                && let Expr::Identifier(ident) = unwrap_nested(value)
            {
                self.columns.push(ident.value.clone());
                return ControlFlow::Continue(());
            }
            let Expr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            if !last_ident_key(&function.name).eq_ignore_ascii_case(&self.name) {
                return ControlFlow::Continue(());
            }
            if let FunctionArguments::List(list) = &function.args
                && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))) = list.args.first()
                && let Expr::Identifier(ident) = expr
            {
                self.columns.push(ident.value.clone());
            }
            ControlFlow::Continue(())
        }
    }
    let mut collector = Collector {
        name: name.to_string(),
        columns: Vec::new(),
    };
    let mut copy = select.clone();
    let _ = copy.visit(&mut collector);
    collector.columns.sort();
    collector.columns.dedup();
    collector.columns
}

/// `PRIOR x` in a `CONNECT BY` predicate becomes `p.x` (the parent row).
fn prior_to_parent(expr: Expr, parent: &str) -> Expr {
    struct PriorRewriter {
        parent: String,
    }
    impl VisitorMut for PriorRewriter {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Prior(inner) = expr {
                let mut replacement = inner.as_ref().clone();
                qualify_columns(&mut replacement, &self.parent);
                *expr = replacement;
            }
            ControlFlow::Continue(())
        }
    }
    let mut expression = expr;
    let _ = expression.visit(&mut PriorRewriter {
        parent: parent.to_string(),
    });
    expression
}

/// Qualify bare column references with the source alias, leaving the parent
/// (`p.`) side alone.
fn qualify_source_side(expr: &mut Expr, qualifier: &str) {
    struct Qualifier {
        qualifier: String,
    }
    impl VisitorMut for Qualifier {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Identifier(ident) = expr
                && !ident.value.eq_ignore_ascii_case("level")
            {
                *expr = Expr::CompoundIdentifier(vec![
                    Ident::new(self.qualifier.clone()),
                    ident.clone(),
                ]);
            }
            ControlFlow::Continue(())
        }
    }
    let _ = expr.visit(&mut Qualifier {
        qualifier: qualifier.to_string(),
    });
}

fn qualify_columns(expr: &mut Expr, qualifier: &str) {
    struct Qualifier {
        qualifier: String,
    }
    impl VisitorMut for Qualifier {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Identifier(ident) = expr {
                *expr = Expr::CompoundIdentifier(vec![
                    Ident::new(self.qualifier.clone()),
                    ident.clone(),
                ]);
            }
            ControlFlow::Continue(())
        }
    }
    let _ = expr.visit(&mut Qualifier {
        qualifier: qualifier.to_string(),
    });
}

/// `LEVEL`, `CONNECT_BY_ROOT x` and `SYS_CONNECT_BY_PATH` now read the CTE's
/// hidden columns.
fn rewrite_pseudo_columns(
    select: &mut Select,
    order_by: Option<&mut OrderBy>,
    alias: Option<&str>,
    roots: &[String],
    paths: &[PathSpec],
) {
    let alias = alias.map(|alias| alias.to_string());
    for item in select.projection.iter_mut() {
        let mut visitor = PseudoColumns {
            alias: alias.clone(),
            roots,
            paths,
            projected: true,
            level_output: None,
            path_output: 0,
        };
        let _ = item.visit(&mut visitor);
        // A pseudo-column that is projected bare would be stripped as an
        // implementation detail, so it is given back its documented name.
        if let SelectItem::UnnamedExpr(expr) = item
            && let Some(name) = hidden_pseudo_alias(expr, roots, paths)
        {
            let expr = expr.clone();
            *item = SelectItem::ExprWithAlias {
                expr,
                alias: ident::quote(&name),
            };
        }
    }
    if let Some(order_by) = order_by {
        let _ = order_by.visit(&mut PseudoColumns {
            alias: alias.clone(),
            roots,
            paths,
            projected: false,
            level_output: None,
            path_output: 0,
        });
    }
    if let Some(selection) = select.selection.as_mut() {
        let _ = selection.visit(&mut PseudoColumns {
            alias: alias.clone(),
            roots,
            paths,
            projected: false,
            level_output: None,
            path_output: 0,
        });
    }
    if let Some(having) = select.having.as_mut() {
        let _ = having.visit(&mut PseudoColumns {
            alias: alias.clone(),
            roots,
            paths,
            projected: false,
            level_output: None,
            path_output: 0,
        });
    }
    if let Some(qualify) = select.qualify.as_mut() {
        let _ = qualify.visit(&mut PseudoColumns {
            alias: alias.clone(),
            roots,
            paths,
            projected: false,
            level_output: None,
            path_output: 0,
        });
    }
    if let GroupByExpr::Expressions(expressions, _) = &mut select.group_by {
        for expression in expressions {
            let _ = expression.visit(&mut PseudoColumns {
                alias: alias.clone(),
                roots,
                paths,
                projected: false,
                level_output: None,
                path_output: 0,
            });
        }
    }
}

/// The documented output name of a rewritten pseudo-column reference.
fn hidden_pseudo_alias(expr: &Expr, roots: &[String], paths: &[PathSpec]) -> Option<String> {
    let Expr::CompoundIdentifier(idents) = expr else {
        return None;
    };
    let name = idents.last()?.value.clone();
    if name == CONNECT_BY_LEVEL {
        return Some("LEVEL".to_string());
    }
    if let Some(root) = name.strip_prefix(CONNECT_BY_ROOT)
        && roots.iter().any(|column| column == root)
    {
        return Some(root.to_string());
    }
    if let Some(index) = name.strip_prefix(&format!("{CONNECT_BY_PATH}_"))
        && let Ok(index) = index.parse::<usize>()
        && let Some(path) = paths.get(index)
    {
        return Some(format!(
            "SYS_CONNECT_BY_PATH({}, {})",
            path.column, path.separator_text
        ));
    }
    None
}

struct PseudoColumns<'a> {
    alias: Option<String>,
    roots: &'a [String],
    paths: &'a [PathSpec],
    projected: bool,
    level_output: Option<Expr>,
    path_output: usize,
}

impl VisitorMut for PseudoColumns<'_> {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let reference = |column: &str, alias: &Option<String>| match alias {
            Some(alias) => {
                Expr::CompoundIdentifier(vec![Ident::new(alias.clone()), Ident::new(column)])
            }
            None => Expr::Identifier(Ident::new(column)),
        };
        match expr {
            Expr::Identifier(ident)
                if ident.value.eq_ignore_ascii_case("level") && ident.quote_style.is_none() =>
            {
                let reference = reference(CONNECT_BY_LEVEL, &self.alias);
                if self.projected {
                    self.level_output = Some(reference.clone());
                }
                *expr = reference;
            }
            Expr::CompoundIdentifier(idents)
                if idents
                    .last()
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case("level"))
                    && idents.len() == 2 =>
            {
                let reference = reference(CONNECT_BY_LEVEL, &self.alias);
                if self.projected {
                    self.level_output = Some(reference.clone());
                }
                *expr = reference;
            }
            // sqlparser reads `CONNECT_BY_ROOT x` as a prefix operator.
            Expr::Prefixed { prefix, value }
                if prefix.value.eq_ignore_ascii_case("CONNECT_BY_ROOT") =>
            {
                let Expr::Identifier(ident) = unwrap_nested(value) else {
                    return ControlFlow::Continue(());
                };
                let column = ident.value.clone();
                if !self.roots.iter().any(|root| root == &column) {
                    return ControlFlow::Continue(());
                }
                *expr = reference(&format!("{CONNECT_BY_ROOT}{column}"), &self.alias);
            }
            Expr::Function(function)
                if last_ident_key(&function.name).eq_ignore_ascii_case("CONNECT_BY_ROOT") =>
            {
                let column = match &function.args {
                    FunctionArguments::List(list) => {
                        list.args.first().and_then(|argument| match argument {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                                ident,
                            ))) => Some(ident.value.clone()),
                            _ => None,
                        })
                    }
                    _ => None,
                };
                let Some(column) = column else {
                    return ControlFlow::Continue(());
                };
                if !self.roots.iter().any(|root| root == &column) {
                    return ControlFlow::Continue(());
                }
                *expr = reference(&format!("{CONNECT_BY_ROOT}{column}"), &self.alias);
            }
            Expr::Function(function)
                if last_ident_key(&function.name).eq_ignore_ascii_case("SYS_CONNECT_BY_PATH") =>
            {
                let index = self.path_output;
                self.path_output += 1;
                if index >= self.paths.len() {
                    return ControlFlow::Continue(());
                }
                *expr = reference(&format!("{CONNECT_BY_PATH}_{index}"), &self.alias);
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

// ---------------------------------------------------------------------------
// SAMPLE / TABLESAMPLE
// ---------------------------------------------------------------------------

/// The `SAMPLE`/`TABLESAMPLE` clause of a row source, if any.
fn table_sample(factor: &TableFactor) -> Option<TableSample> {
    match factor {
        TableFactor::Table { sample, .. } | TableFactor::Derived { sample, .. } => {
            sample.as_ref().map(|kind| match kind {
                TableSampleKind::BeforeTableAlias(sample)
                | TableSampleKind::AfterTableAlias(sample) => (**sample).clone(),
            })
        }
        _ => None,
    }
}

fn clear_table_sample(factor: &mut TableFactor) {
    match factor {
        TableFactor::Table { sample, .. } | TableFactor::Derived { sample, .. } => *sample = None,
        _ => {}
    }
}

/// Snowflake `SAMPLE` (<https://docs.snowflake.com/en/sql-reference/constructs/sample>):
/// a percentage keeps each row with that probability, `n ROWS` returns exactly
/// `n` rows, and `SEED` makes both deterministic. `BERNOULLI`/`ROW` and
/// `SYSTEM`/`BLOCK` are both implemented as per-row sampling, the only
/// difference being that block sampling is approximated (documented in the
/// README).
async fn rewrite_sample(
    session: &Session,
    factor: &mut TableFactor,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let Some(sample) = table_sample(factor) else {
        return Ok(());
    };
    let columns = match relation_columns(session, factor, scope).await {
        Some(relation) => relation.columns,
        None => {
            return Err(EmulatorError::Unsupported(
                "SAMPLE needs the row source's column list, which cannot be resolved for this \
                 FROM clause"
                    .to_string(),
            ));
        }
    };
    let TableSampleQuantity { value, unit, .. } = sample.quantity.ok_or_else(|| {
        EmulatorError::Sql("SAMPLE requires a percentage or a row count".to_string())
    })?;
    let seed = match sample.seed.as_ref() {
        Some(seed) => match &seed.value.value {
            Value::Number(text, _) => text
                .parse::<i64>()
                .map_err(|_| EmulatorError::Sql(format!("invalid SAMPLE seed '{text}'")))?,
            other => {
                return Err(EmulatorError::Sql(format!(
                    "invalid SAMPLE seed '{other}': expected an integer"
                )));
            }
        },
        // Snowflake draws a fresh random seed for every execution when none is
        // given, so the emulator does the same.
        None => fresh_seed(),
    };
    let alias = factor_alias(factor);
    let mut inner = factor.clone();
    clear_table_sample(&mut inner);

    let sample_call = |values: &[String]| {
        let mut arguments = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
            Value::Number(seed.to_string(), false).into(),
        )))];
        arguments.extend(values.iter().map(|column| {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(ident::quote(
                column,
            ))))
        }));
        Expr::Function(Function {
            name: ObjectName::from(vec![Ident::new(crate::engine::sample_udf::SAMPLE_FUNCTION)]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: arguments,
                clauses: Vec::new(),
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: Vec::new(),
        })
    };

    let mut select = plain_select();
    select.projection = columns
        .iter()
        .map(|column| SelectItem::UnnamedExpr(Expr::Identifier(ident::quote(column))))
        .collect();
    select.from = vec![TableWithJoins {
        relation: inner,
        joins: Vec::new(),
    }];
    let mut query = Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };

    let rows = matches!(unit, Some(TableSampleUnit::Rows));
    if rows {
        let count = match &value {
            Expr::Value(value) => match &value.value {
                Value::Number(text, _) => text.parse::<u64>().map_err(|_| {
                    EmulatorError::Sql(format!("invalid SAMPLE row count '{text}'"))
                })?,
                other => {
                    return Err(EmulatorError::Sql(format!(
                        "invalid SAMPLE row count '{other}'"
                    )));
                }
            },
            _ => {
                return Err(EmulatorError::Sql(
                    "invalid SAMPLE row count: expected a non-negative integer constant"
                        .to_string(),
                ));
            }
        };
        // Exactly `n` rows, chosen deterministically by the row hash.
        if let SetExpr::Select(select) = query.body.as_mut() {
            select.projection.push(SelectItem::ExprWithAlias {
                expr: sample_call(&columns),
                alias: Ident::new("__sf_hidden_sample_key"),
            });
        }
        query.order_by = Some(OrderBy {
            kind: OrderByKind::Expressions(vec![OrderByExpr {
                expr: Expr::Identifier(Ident::new("__sf_hidden_sample_key")),
                options: OrderByOptions::default(),
                with_fill: None,
            }]),
            interpolate: None,
        });
        set_limit(&mut query, Some(number(count.to_string())));
        // The hash column is an implementation detail: project the source
        // columns again from the sampled rows.
        query = strip_hidden_projection(&columns, query);
    } else {
        let percent = match &value {
            Expr::Value(value) => match &value.value {
                Value::Number(text, _) => text.parse::<f64>().map_err(|_| {
                    EmulatorError::Sql(format!("invalid SAMPLE percentage '{text}'"))
                })?,
                other => {
                    return Err(EmulatorError::Sql(format!(
                        "invalid SAMPLE percentage '{other}'"
                    )));
                }
            },
            _ => {
                return Err(EmulatorError::Sql(
                    "invalid SAMPLE percentage: expected a numeric constant".to_string(),
                ));
            }
        };
        if !(0.0..=100.0).contains(&percent) {
            return Err(EmulatorError::Sql(format!(
                "SAMPLE percentage {percent} must be between 0 and 100"
            )));
        }
        let threshold = Expr::Value(Value::Number(format!("{}", percent / 100.0), false).into());
        if let SetExpr::Select(select) = query.body.as_mut() {
            select.selection = Some(binary(sample_call(&columns), BinaryOperator::Lt, threshold));
        }
    }

    *factor = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query),
        alias: Some(TableAlias {
            explicit: true,
            name: Ident::new(alias.unwrap_or_else(|| "__sf_sample".to_string())),
            columns: Vec::new(),
            at: None,
        }),
        sample: None,
    };
    Ok(())
}

/// Re-project the visible columns of a wrapped query so the hidden sampling key
/// does not leak into the result.
fn strip_hidden_projection(columns: &[String], inner: Query) -> Query {
    const INNER_ALIAS: &str = "__sf_hidden_sample";
    let mut select = plain_select();
    select.projection = columns
        .iter()
        .map(|column| {
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                Ident::new(INNER_ALIAS),
                ident::quote(column),
            ]))
        })
        .collect();
    select.from = vec![TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner),
            alias: Some(TableAlias {
                explicit: false,
                name: Ident::new(INNER_ALIAS),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

fn fresh_seed() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64)
        .unwrap_or(42)
}

/// `SELECT ... INTO :var` is Snowflake Scripting only
/// (<https://docs.snowflake.com/en/sql-reference/constructs/into>), and the
/// emulator has no scripting runtime.
fn reject_select_into(select: &mut Select) -> Result<(), EmulatorError> {
    if select.into.take().is_some() {
        return Err(EmulatorError::Unsupported(
            "SELECT ... INTO is only valid inside Snowflake Scripting, which this emulator does \
             not implement"
                .to_string(),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Row-source columns
// ---------------------------------------------------------------------------

/// Columns produced by a row source, or `None` when they cannot be resolved
/// without planning (table functions other than `FLATTEN`, semantic views, …).
pub async fn relation_columns(
    session: &Session,
    factor: &TableFactor,
    scope: &Scope,
) -> Option<Relation> {
    match factor {
        TableFactor::Table {
            name, alias, args, ..
        } => {
            if args.is_some() {
                return None;
            }
            let cte_key = last_ident_key(name);
            let (columns, displays) = match scope.cte_columns(&cte_key) {
                Some(columns) => (
                    columns.clone(),
                    scope.cte_displays(&cte_key).cloned().unwrap_or_default(),
                ),
                None => table_columns(session, name).await?,
            };
            let (columns, displays) = apply_alias_columns(columns, displays, alias.as_ref());
            Some(Relation {
                qualifier: Some(
                    alias
                        .as_ref()
                        .map(|alias| alias.name.value.clone())
                        .unwrap_or(cte_key),
                ),
                columns,
                displays,
            })
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            // `FROM (VALUES ...) AS v(a, b)` is a derived table over a `VALUES`
            // body; its column names only exist in the alias.
            let (columns, displays) = match query_output_spelled(session, subquery, scope).await {
                Some((columns, displays)) => (columns, displays),
                None => alias
                    .as_ref()
                    .map(|alias| {
                        (
                            alias
                                .columns
                                .iter()
                                .map(|column| column.name.value.clone())
                                .collect(),
                            alias
                                .columns
                                .iter()
                                .map(|column| ident::display_ident(&column.name))
                                .collect(),
                        )
                    })
                    .unwrap_or_default(),
            };
            let (columns, displays) = apply_alias_columns(columns, displays, alias.as_ref());
            Some(Relation {
                qualifier: alias.as_ref().map(|alias| alias.name.value.clone()),
                columns,
                displays,
            })
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let mut relation =
                Box::pin(relation_columns(session, &table_with_joins.relation, scope)).await?;
            for join in &table_with_joins.joins {
                let joined = Box::pin(relation_columns(session, &join.relation, scope)).await?;
                relation.columns.extend(joined.columns);
                relation.displays.extend(joined.displays);
            }
            if let Some(alias) = alias {
                relation.qualifier = Some(alias.name.value.clone());
            }
            Some(relation)
        }
        TableFactor::Function { name, alias, .. } => {
            let columns = table_function_columns(session, name).await?;
            let displays = columns
                .iter()
                .map(|column| snowflake_name(column))
                .collect();
            let (columns, displays) = apply_alias_columns(columns, displays, alias.as_ref());
            Some(Relation {
                qualifier: alias.as_ref().map(|alias| alias.name.value.clone()),
                columns,
                displays,
            })
        }
        TableFactor::TableFunction { expr, alias } => {
            let Expr::Function(function) = expr else {
                return None;
            };
            let columns = table_function_columns(session, &function.name).await?;
            let displays = columns
                .iter()
                .map(|column| snowflake_name(column))
                .collect();
            let (columns, displays) = apply_alias_columns(columns, displays, alias.as_ref());
            Some(Relation {
                qualifier: alias.as_ref().map(|alias| alias.name.value.clone()),
                columns,
                displays,
            })
        }
        _ => None,
    }
}

/// The columns `FLATTEN` returns, in Snowflake's order.
/// The columns a table function in a `FROM` clause produces.
///
/// A row-generating built-in's list lives in [`super::flatten_rewrite`], which is
/// what produces the columns; a user-defined table function declares them
/// (`RETURNS TABLE(...)`). A factor that is neither has no column list before it is
/// planned, and the caller has to cope with not knowing it.
async fn table_function_columns(session: &Session, name: &ObjectName) -> Option<Vec<String>> {
    if let Some(outputs) = super::flatten_rewrite::row_source_outputs(&last_ident_key(name)) {
        return Some(outputs.iter().map(|name| name.to_string()).collect());
    }
    super::udf_rewrite::table_function_columns(session, name).await
}

fn apply_alias_columns(
    columns: Vec<String>,
    displays: Vec<String>,
    alias: Option<&TableAlias>,
) -> (Vec<String>, Vec<String>) {
    match alias {
        Some(alias) if !alias.columns.is_empty() => (
            alias
                .columns
                .iter()
                .map(|column| column.name.value.clone())
                .collect(),
            alias
                .columns
                .iter()
                .map(|column| ident::display_ident(&column.name))
                .collect(),
        ),
        _ => (columns, displays),
    }
}

/// Every source of a `FROM` clause, in `SELECT *` order.
pub async fn from_columns(
    session: &Session,
    from: &[TableWithJoins],
    scope: &Scope,
) -> Option<Vec<Relation>> {
    let mut relations = Vec::new();
    for element in from {
        relations.push(Box::pin(relation_columns(session, &element.relation, scope)).await?);
        for join in &element.joins {
            relations.push(Box::pin(relation_columns(session, &join.relation, scope)).await?);
        }
    }
    Some(relations)
}

/// Visible column names of one row source: the base table's, or the derived
/// table's own projection when the source is a subquery.
pub async fn visible_relation_columns(
    session: &Session,
    factor: &TableFactor,
    scope: &Scope,
) -> Option<Vec<String>> {
    relation_columns(session, factor, scope)
        .await
        .map(|relation| relation.columns)
}

/// Resolve a table name against the session and return its visible columns and
/// their Snowflake-visible spellings.
async fn table_columns(session: &Session, name: &ObjectName) -> Option<(Vec<String>, Vec<String>)> {
    if let Some(columns) = view_columns(session, name).await {
        return Some(columns);
    }
    let parts = object_name_parts(name);
    let (database, schema, table) = match parts.as_slice() {
        [table] => (
            session.database.clone(),
            session.schema.clone(),
            table.clone(),
        ),
        [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
        [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
        _ => return None,
    };
    let provider = match session.table_provider(&database, &schema, &table).await {
        Ok(provider) => provider,
        Err(error) => {
            tracing::debug!("resolve {database}.{schema}.{table}: {error}");
            return None;
        }
    };
    if let Some(snowflake) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    {
        return Some(
            snowflake
                .columns()
                .iter()
                .map(|column| (column.name.clone(), column.display_name()))
                .unzip(),
        );
    }
    let columns: Vec<String> = provider
        .schema()
        .fields()
        .iter()
        .filter(|field| !field.name().starts_with(HIDDEN_PREFIX))
        .map(|field| field.name().clone())
        .collect();
    let displays = columns
        .iter()
        .map(|column| snowflake_name(column))
        .collect();
    Some((columns, displays))
}

/// The column list a CTE declares explicitly (`WITH c (a, b) AS ...`).
fn declared_cte_columns(cte: &Cte) -> Vec<String> {
    cte.alias
        .columns
        .iter()
        .map(|column| column.name.value.clone())
        .collect()
}

/// Snowflake-visible spellings of the column list a CTE declares.
fn declared_cte_displays(cte: &Cte) -> Vec<String> {
    cte.alias
        .columns
        .iter()
        .map(|column| ident::display_ident(&column.name))
        .collect()
}

/// A [`Scope`] holding the `WITH` bindings `query` declares.
///
/// The passes that run after the rewrite chain (`TIMEZONE` projection handling)
/// resolve row sources against the catalog and would otherwise read a table where
/// the query reads a CTE binding.
pub async fn scope_for_query(session: &Session, query: &Query) -> Scope {
    let mut scope = Scope::default();
    register_query_ctes(session, query, &mut scope).await;
    scope
}

/// Register the `WITH` bindings a query declares, in order, so `cte_name2` can
/// read `cte_name1`'s columns and a binding shadows a table of the same name.
pub async fn register_query_ctes(session: &Session, query: &Query, scope: &mut Scope) {
    let Some(with) = query.with.as_ref() else {
        return;
    };
    for cte in &with.cte_tables {
        let cte_columns = if cte.alias.columns.is_empty() {
            query_output_spelled(session, &cte.query, scope)
                .await
                .map(|(keys, displays)| CteColumns { keys, displays })
                .unwrap_or_default()
        } else {
            CteColumns {
                keys: declared_cte_columns(cte),
                displays: declared_cte_displays(cte),
            }
        };
        scope
            .ctes
            .insert(cte.alias.name.value.to_lowercase(), cte_columns);
    }
}

/// Columns a view exposes, from its stored definition: the storage keys and
/// the Snowflake-visible spellings the view recorded (or that the column names
/// fold to when no list was recorded).
async fn view_columns(session: &Session, name: &ObjectName) -> Option<(Vec<String>, Vec<String>)> {
    let parts = object_name_parts(name);
    let (database, schema, view) = match parts.as_slice() {
        [view] => (
            session.database.clone(),
            session.schema.clone(),
            view.clone(),
        ),
        [schema, view] => (session.database.clone(), schema.clone(), view.clone()),
        [database, schema, view] => (database.clone(), schema.clone(), view.clone()),
        _ => return None,
    };
    let definition = session
        .catalog()
        .view_definition(&database, &schema, &view)
        .await?;
    if !definition.columns.is_empty() {
        let displays = definition
            .columns
            .iter()
            .enumerate()
            .map(|(position, column)| {
                definition
                    .column_display
                    .get(position)
                    .filter(|display| !display.is_empty())
                    .cloned()
                    .unwrap_or_else(|| snowflake_name(column))
            })
            .collect();
        return Some((definition.columns, displays));
    }
    let statements = Parser::parse_sql(&SnowflakeDialect {}, &definition.sql).ok()?;
    let Some(Statement::Query(query)) = statements.into_iter().next() else {
        return None;
    };
    Box::pin(query_output_spelled(session, &query, &Scope::default())).await
}

/// Output columns of a query, as a `SELECT *` over it would see them.
pub async fn query_output_columns(
    session: &Session,
    query: &Query,
    scope: &Scope,
) -> Option<Vec<String>> {
    query_output_spelled(session, query, scope)
        .await
        .map(|(columns, _)| columns)
}

/// Output columns of a query in both spellings: the storage keys a plan names
/// and the Snowflake-visible spellings an object-construct key keeps.
async fn query_output_spelled(
    session: &Session,
    query: &Query,
    scope: &Scope,
) -> Option<(Vec<String>, Vec<String>)> {
    // The query's own `WITH` bindings are visible to its body, and a binding
    // shadows a table of the same name (`WITH t AS (...) SELECT * FROM t`), so
    // they are registered here and not only by the rewrite chain: `CREATE VIEW`
    // derives its column list from the rewritten statement alone, and read those
    // columns off the table otherwise.
    let mut scope = scope.clone();
    Box::pin(register_query_ctes(session, query, &mut scope)).await;
    let scope = &scope;
    set_expr_output_spelled(session, query.body.as_ref(), scope).await
}

/// Output columns of a query body in both spellings. A set operation answers
/// its leftmost branch's columns, and sqlparser parses a UNION ALL chain
/// left-deep, so the left spine is walked: the output columns come from the
/// leftmost branch however deep the chain nests.
async fn set_expr_output_spelled(
    session: &Session,
    body: &SetExpr,
    scope: &Scope,
) -> Option<(Vec<String>, Vec<String>)> {
    match body {
        SetExpr::Select(select) => select_output_spelled(session, select, scope).await,
        SetExpr::SetOperation { left, .. } => {
            Box::pin(set_expr_output_spelled(session, left, scope)).await
        }
        SetExpr::Query(query) => Box::pin(query_output_spelled(session, query, scope)).await,
        SetExpr::Values(values) => values_output_columns(values).map(|columns| {
            let displays = columns
                .iter()
                .map(|column| snowflake_name(column))
                .collect();
            (columns, displays)
        }),
        _ => None,
    }
}

/// The names a `VALUES` list gives its columns when the query declares none:
/// `COLUMN1` … `COLUMNn`, stored lower-cased like every other column name here
/// (and like the plan's own field names), which is also what the plan calls them
/// — (`sql-reference/constructs/values`).
///
/// The width is the first row's: a list whose rows disagree on arity is a
/// Snowflake error, and reading it as the first row leaves the planner to report
/// that.
fn values_output_columns(values: &Values) -> Option<Vec<String>> {
    let width = values.rows.first()?.content.len();
    Some(
        (1..=width)
            .map(|position| format!("column{position}"))
            .collect(),
    )
}

async fn select_output_spelled(
    session: &Session,
    select: &Select,
    scope: &Scope,
) -> Option<(Vec<String>, Vec<String>)> {
    let has_plain_wildcard = select.projection.iter().any(|item| match item {
        SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
            is_plain_wildcard(options)
        }
        _ => false,
    });
    let mut relations = if has_plain_wildcard {
        Box::pin(from_columns(session, &select.from, scope)).await
    } else {
        None
    };
    let mut columns = Vec::new();
    let mut displays = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(options) if is_plain_wildcard(options) => {
                for relation in relations.as_ref()? {
                    columns.extend(relation.columns.iter().cloned());
                    displays.extend(relation.displays.iter().cloned());
                }
            }
            SelectItem::QualifiedWildcard(kind, options) if is_plain_wildcard(options) => {
                let qualifier = match kind {
                    SelectItemQualifiedWildcardKind::ObjectName(name) => last_ident_key(name),
                    SelectItemQualifiedWildcardKind::Expr(_) => return None,
                };
                let relation = relations
                    .as_ref()?
                    .iter()
                    .find(|relation| relation.qualifier.as_deref() == Some(qualifier.as_str()))?;
                columns.extend(relation.columns.iter().cloned());
                displays.extend(relation.displays.iter().cloned());
            }
            SelectItem::UnnamedExpr(expr) => {
                columns.push(
                    expr_output_name(expr)
                        .unwrap_or_else(|| super::query_names::expression_text(expr)),
                );
                let needs_source = match expr {
                    Expr::Identifier(ident) => ident.value.contains('~'),
                    Expr::CompoundIdentifier(parts) => {
                        parts.last().is_some_and(|ident| ident.value.contains('~'))
                    }
                    _ => false,
                };
                if needs_source && relations.is_none() {
                    relations = Box::pin(from_columns(session, &select.from, scope)).await;
                }
                displays.push(expr_output_display(
                    expr,
                    relations.as_deref().unwrap_or(&[]),
                ));
            }
            SelectItem::ExprWithAlias { alias, .. } => {
                columns.push(alias.value.clone());
                displays.push(ident::display_ident(alias));
            }
            SelectItem::ExprWithAliases { aliases, .. } => {
                for alias in aliases {
                    columns.push(alias.value.clone());
                    displays.push(ident::display_ident(alias));
                }
            }
            _ => return None,
        }
    }
    Some((columns, displays))
}

/// The Snowflake-visible spelling of an unnamed projection expression: a bare
/// column carries the spelling it was written with (an unquoted one folds to
/// upper case, a quoted one keeps its case), which is the source column's
/// spelling after the casing pass. An internal collision key (`a~<digest>`) is
/// not a spelling, so its source column's display is looked up instead.
fn expr_output_display(expr: &Expr, relations: &[Relation]) -> String {
    match expr {
        Expr::Identifier(ident) if ident.value.contains('~') => {
            bare_column_display(None, ident, relations)
        }
        Expr::Identifier(ident) => ident::display_ident(ident),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let last = parts.len() - 1;
            if parts[last].value.contains('~') {
                bare_column_display(
                    Some(&parts[last - 1].value.to_lowercase()),
                    &parts[last],
                    relations,
                )
            } else {
                ident::display_ident(&parts[last])
            }
        }
        _ => super::query_names::expression_text(expr),
    }
}

fn bare_column_display(qualifier: Option<&str>, ident: &Ident, relations: &[Relation]) -> String {
    let key = ident.value.to_lowercase();
    let written = ident::display_ident(ident);
    let visible: Vec<&Relation> = relations
        .iter()
        .filter(|relation| match qualifier {
            Some(qualifier) => relation.qualifier.as_deref() == Some(qualifier),
            None => true,
        })
        .collect();
    for relation in &visible {
        if let Some(display) = relation
            .displays
            .iter()
            .find(|display| **display == written)
        {
            return display.clone();
        }
    }
    for relation in &visible {
        for (index, column) in relation.columns.iter().enumerate() {
            if column.eq_ignore_ascii_case(&key) {
                return relation
                    .displays
                    .get(index)
                    .cloned()
                    .unwrap_or_else(|| snowflake_name(column));
            }
        }
    }
    written
}

fn is_plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

/// `QUALIFY` is a reserved word, so it cannot name a column or a table
/// (`sql-reference/reserved-keywords`).
///
/// `sqlparser` reads it as an alias in `SELECT 1 AS qualify`, in
/// `FROM t AS qualify` and in `FROM t, LATERAL FLATTEN(…) AS qualify`, where Snowflake reports a syntax error instead of
/// returning a column (or table) called `QUALIFY`. A double-quoted `"qualify"` is
/// an ordinary identifier, which the reserved-word pages allow.
fn reject_reserved_aliases(select: &Select) -> Result<(), EmulatorError> {
    for item in &select.projection {
        if let SelectItem::ExprWithAlias { alias, .. } = item {
            reject_reserved_ident(alias)?;
        }
    }
    for table in &select.from {
        reject_relation_alias(&table.relation)?;
        for join in &table.joins {
            reject_relation_alias(&join.relation)?;
        }
    }
    Ok(())
}

fn reject_relation_alias(factor: &TableFactor) -> Result<(), EmulatorError> {
    // Every `TableFactor` variant carries an alias, so one match covers all the
    // positions a reserved word could name (`FROM t AS qualify`,
    // `LATERAL FLATTEN(…) AS qualify`, `UNNEST(…) AS qualify`, …).
    match factor {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::XmlTable { alias, .. }
        | TableFactor::SemanticView { alias, .. } => {
            if let Some(alias) = alias {
                reject_alias(alias)?;
            }
        }
    }
    // A nested join, a pivot and a match-recognize each wrap a further relation,
    // which the visitor does not reach: it only descends into `Query` nodes.
    match factor {
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            reject_relation_alias(&table_with_joins.relation)?;
            for join in &table_with_joins.joins {
                reject_relation_alias(&join.relation)?;
            }
        }
        TableFactor::Pivot { table, .. }
        | TableFactor::Unpivot { table, .. }
        | TableFactor::MatchRecognize { table, .. } => reject_relation_alias(table)?,
        _ => {}
    }
    Ok(())
}

fn reject_alias(alias: &TableAlias) -> Result<(), EmulatorError> {
    reject_reserved_ident(&alias.name)?;
    for column in &alias.columns {
        reject_reserved_ident(&column.name)?;
    }
    Ok(())
}

fn reject_reserved_ident(
    ident: &datafusion::sql::sqlparser::ast::Ident,
) -> Result<(), EmulatorError> {
    if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("qualify") {
        return Err(EmulatorError::Sql(
            "SQL compilation error: QUALIFY is a reserved word and cannot be used as an alias"
                .to_string(),
        ));
    }
    Ok(())
}

/// Give every unaliased expression projection an explicit alias of its own text.
///
/// A view body, a CTE and a derived table are row sources whose output names the
/// *outer* query has to know before anything is planned: [`select_output_columns`]
/// guesses them ([`expr_output_name`] turns `UPPER(g)` into `upper`), while
/// DataFusion names the derived field after the planned expression
/// (`upper(t.g)`). The two disagree, so `SELECT *` over such a source — and every
/// view, which `expand_view` inlines as one — failed with "No field named upper".
/// An alias is a name both sides then read from the same place.
///
/// A bare column reference is left alone, because its name is already the
/// column's (`SELECT t.v` reports `V`, not `t.v`).
/// How many columns a query body's projection produces.
///
/// The rewrites above have expanded wildcards by this point, so the projection
/// length is the output width.
fn output_column_count(body: &SetExpr) -> usize {
    match body {
        SetExpr::Select(select) => select.projection.len(),
        SetExpr::SetOperation { left, .. } => output_column_count(left),
        SetExpr::Query(query) => output_column_count(&query.body),
        _ => 0,
    }
}

/// Settle the output names of a body an outer query resolves before planning.
///
/// An unnamed expression is named after its text, and a name that repeats — two
/// identical expressions, two aliases, two columns — is made unique, with the
/// client-visible spelling recorded for the report (`SELECT * FROM (SELECT 1, 1)`
/// is two columns named `1`, as live answers).
fn name_output_columns(
    scope: &Scope,
    query: &mut Query,
) -> Result<HashMap<String, String>, EmulatorError> {
    let mut counter = scope.counter.lock().expect("name counter lock");
    let outcome = super::query_names::unique_nested_query(
        query,
        &scope.aliases,
        &mut scope.names.lock().expect("names lock"),
        &mut counter,
    );
    drop(counter);
    outcome
}

/// A set operation's `ORDER BY` names only its output columns, so a qualified
/// reference is `000904 invalid identifier` as live answers.
fn reject_set_operation_order_by(order_by: Option<&OrderBy>) -> Result<(), EmulatorError> {
    let Some(OrderBy {
        kind: OrderByKind::Expressions(expressions),
        ..
    }) = order_by
    else {
        return Ok(());
    };
    struct QualifiedFinder {
        nesting: usize,
        error: Option<EmulatorError>,
    }
    impl VisitorMut for QualifiedFinder {
        type Break = ();

        fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nesting += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.nesting -= 1;
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.nesting > 0 {
                return ControlFlow::Continue(());
            }
            if let Expr::CompoundIdentifier(parts) = expr {
                self.error = Some(super::casing::invalid_identifier(parts));
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    for expression in expressions {
        let mut expr = expression.expr.clone();
        let mut finder = QualifiedFinder {
            nesting: 0,
            error: None,
        };
        let _ = expr.visit(&mut finder);
        if let Some(error) = finder.error {
            return Err(error);
        }
    }
    Ok(())
}

/// The qualifiers a select's row sources can be referenced by, lower-cased; a
/// source without an alias is recorded under the empty string.
fn source_qualifiers(select: &Select) -> Vec<String> {
    let mut qualifiers = Vec::new();
    fn walk(factor: &TableFactor, qualifiers: &mut Vec<String>) {
        if let TableFactor::NestedJoin {
            table_with_joins, ..
        } = factor
        {
            walk(&table_with_joins.relation, qualifiers);
            for join in &table_with_joins.joins {
                walk(&join.relation, qualifiers);
            }
            return;
        }
        // `factor_alias` answers a table's own name or the alias; a source with
        // neither is reachable only unqualified.
        qualifiers.push(
            factor_alias(factor)
                .map(|alias| alias.to_lowercase())
                .unwrap_or_default(),
        );
    }
    for element in &select.from {
        walk(&element.relation, &mut qualifiers);
        for join in &element.joins {
            walk(&join.relation, &mut qualifiers);
        }
    }
    qualifiers
}

/// [`reject_ambiguous_references`] over every clause of one `SELECT`.
fn reject_ambiguous_select(select: &Select, scope: &Scope) -> Result<(), EmulatorError> {
    let qualifiers = source_qualifiers(select);
    for item in &select.projection {
        reject_ambiguous_references(scope, &qualifiers, item)?;
    }
    for clause in [
        select.selection.as_ref(),
        select.having.as_ref(),
        select.qualify.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        reject_ambiguous_references(scope, &qualifiers, clause)?;
    }
    reject_ambiguous_references(scope, &qualifiers, &select.group_by)?;
    for element in &select.from {
        for join in &element.joins {
            reject_ambiguous_references(scope, &qualifiers, &join.join_operator)?;
        }
    }
    Ok(())
}

/// Refuse a reference to a row source's repeated output name, which is how live
/// answers `SELECT q.x FROM (SELECT a AS x, g AS x FROM t) q`: `002028 (42601)
/// ambiguous column name 'X'`.
fn reject_ambiguous_references<V: datafusion::sql::sqlparser::ast::Visit>(
    scope: &Scope,
    qualifiers: &[String],
    clause: &V,
) -> Result<(), EmulatorError> {
    let mut found: Option<String> = None;
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(clause, |expr| {
        let hit = match expr {
            Expr::Identifier(ident) => scope.ambiguous_name(qualifiers, &ident.value),
            // A qualified reference names one source: `t.a` is not ambiguous even
            // when another source repeats `a`.
            Expr::CompoundIdentifier(idents) if idents.len() >= 2 => scope.ambiguous_name(
                &[idents[idents.len() - 2].value.to_lowercase()],
                &idents[idents.len() - 1].value,
            ),
            _ => None,
        };
        match hit {
            Some(display) => {
                found = Some(display);
                ControlFlow::Break(())
            }
            None => ControlFlow::Continue(()),
        }
    });
    match found {
        Some(display) => Err(super::query_names::ambiguous(display)),
        None => Ok(()),
    }
}

fn expr_output_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(idents) => idents.last().map(|ident| ident.value.clone()),
        Expr::Function(function) => Some(last_ident_key(&function.name)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// SELECT * RENAME ...
// ---------------------------------------------------------------------------

async fn expand_wildcards(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    if !select.projection.iter().any(has_wildcard_options) {
        return Ok(());
    }
    let relations = from_columns(session, &select.from, scope)
        .await
        .ok_or_else(unresolvable_rename)?;
    if relations.iter().all(|relation| relation.columns.is_empty()) {
        return Err(unresolvable_rename());
    }
    let multiple = relations.len() > 1;
    let mut expanded = Vec::with_capacity(select.projection.len());
    for item in std::mem::take(&mut select.projection) {
        let (kind, options) = match item {
            SelectItem::Wildcard(options) => (None, options),
            SelectItem::QualifiedWildcard(kind, options) => (Some(kind), options),
            other => {
                expanded.push(other);
                continue;
            }
        };
        let selected: Vec<(Option<String>, String)> = match &kind {
            None => relations
                .iter()
                .flat_map(|relation| {
                    relation
                        .columns
                        .iter()
                        .map(|column| (relation.qualifier.clone(), column.clone()))
                })
                .collect(),
            Some(SelectItemQualifiedWildcardKind::ObjectName(name)) => {
                let qualifier = last_ident_key(name);
                let relation = relations
                    .iter()
                    .find(|relation| relation.qualifier.as_deref() == Some(qualifier.as_str()))
                    .ok_or_else(|| {
                        EmulatorError::InvalidIdentifier(format!(
                            "invalid identifier '{qualifier}' in SELECT {qualifier}.*"
                        ))
                    })?;
                relation
                    .columns
                    .iter()
                    .map(|column| (relation.qualifier.clone(), column.clone()))
                    .collect()
            }
            Some(SelectItemQualifiedWildcardKind::Expr(_)) => {
                return Err(EmulatorError::Unsupported(
                    "SELECT <expr>.* RENAME is not supported".to_string(),
                ));
            }
        };
        expanded.extend(expand_wildcard_items(&selected, &options, multiple)?);
    }
    select.projection = expanded;
    Ok(())
}

/// Widen a `SELECT`'s plain wildcards into the columns they stand for.
///
/// A pass that indexes the projection by output position — the `INSERT … SELECT`
/// value shapes and the text-length guard — needs one item per column, but
/// `SELECT *` leaves the width to the planner. The resolved row source is the same
/// list a `SELECT *` returns, so such a pass sees the columns it will actually
/// receive instead of stopping at the wildcard.
///
/// Only what can be resolved without planning is expanded: an unresolvable row
/// source, or a qualified wildcard whose qualifier matches no source, is left in
/// place and `false` comes back. The caller must then treat the projection as
/// non-positional rather than shifting its indices.
pub async fn expand_plain_wildcards(session: &Session, select: &mut Select, scope: &Scope) -> bool {
    if !select.projection.iter().any(is_plain_wildcard_item) {
        return false;
    }
    let Some(relations) = from_columns(session, &select.from, scope).await else {
        return false;
    };
    if relations.is_empty() || relations.iter().all(|relation| relation.columns.is_empty()) {
        return false;
    }
    let multiple_relations = relations.len() > 1;
    let mut expanded = Vec::with_capacity(select.projection.len());
    let mut changed = false;
    for item in std::mem::take(&mut select.projection) {
        match item {
            SelectItem::Wildcard(options) if is_plain_wildcard(&options) => {
                changed = true;
                for relation in &relations {
                    expanded.extend(
                        relation.columns.iter().map(|column| {
                            wildcard_column_item(relation, column, multiple_relations)
                        }),
                    );
                }
            }
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) if is_plain_wildcard(&options) => {
                let qualifier = last_ident_key(&name);
                match relations
                    .iter()
                    .find(|relation| relation.qualifier.as_deref() == Some(qualifier.as_str()))
                {
                    Some(relation) => {
                        changed = true;
                        expanded.extend(relation.columns.iter().map(|column| {
                            wildcard_column_item(relation, column, multiple_relations)
                        }));
                    }
                    None => expanded.push(SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(name),
                        options,
                    )),
                }
            }
            other => expanded.push(other),
        }
    }
    if changed {
        select.projection = expanded;
    }
    changed
}

/// One column of a widened wildcard: a bare reference unless the `FROM` has more
/// than one source, where the output has to keep its own qualifier.
fn wildcard_column_item(relation: &Relation, column: &str, multiple_relations: bool) -> SelectItem {
    SelectItem::UnnamedExpr(column_ident(
        relation.qualifier.as_deref(),
        column,
        multiple_relations,
    ))
}

fn is_plain_wildcard_item(item: &SelectItem) -> bool {
    match item {
        SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
            is_plain_wildcard(options)
        }
        _ => false,
    }
}

fn unresolvable_rename() -> EmulatorError {
    EmulatorError::Unsupported(
        "SELECT * with ILIKE / EXCLUDE / REPLACE / RENAME needs the row source's column list, \
         which cannot be resolved for this FROM clause"
            .to_string(),
    )
}

fn has_wildcard_options(item: &SelectItem) -> bool {
    match item {
        SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
            !is_plain_wildcard(options)
        }
        _ => false,
    }
}

/// Apply `ILIKE` / `EXCLUDE` / `REPLACE` / `RENAME` to one wildcard's columns,
/// in the order the documentation requires: `ILIKE`, `EXCLUDE`, `REPLACE`,
/// `RENAME` (<https://docs.snowflake.com/en/sql-reference/sql/select>).
fn expand_wildcard_items(
    columns: &[(Option<String>, String)],
    options: &WildcardAdditionalOptions,
    multiple_relations: bool,
) -> Result<Vec<SelectItem>, EmulatorError> {
    let columns = filter_wildcard_columns(columns.to_vec(), options, None)?;
    let replacements: Vec<ReplaceSelectElement> = options
        .opt_replace
        .as_ref()
        .map(|replace| replace.items.iter().map(|item| (**item).clone()).collect())
        .unwrap_or_default();
    let renames = renames(options.opt_rename.as_ref());

    let mut items = Vec::with_capacity(columns.len());
    for (qualifier, column) in columns {
        // REPLACE substitutes the value; RENAME then renames the (possibly
        // replaced) output column. Both may apply to the same column.
        let replaced = replacements
            .iter()
            .find(|replacement| replacement.column_name.value.eq_ignore_ascii_case(&column))
            .map(|replacement| replacement.expr.clone());
        let renamed = renames
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&column))
            .map(|(_, renamed)| renamed.clone());
        let expr = replaced
            .unwrap_or_else(|| column_ident(qualifier.as_deref(), &column, multiple_relations));
        match renamed {
            Some(renamed) => items.push(SelectItem::ExprWithAlias {
                expr,
                alias: ident::quote(&renamed),
            }),
            None if !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => {
                items.push(SelectItem::ExprWithAlias {
                    expr,
                    alias: ident::quote(&column),
                });
            }
            None => items.push(SelectItem::UnnamedExpr(expr)),
        }
    }
    Ok(items)
}

/// A column reference for an expanded wildcard. Qualified when the `FROM` has
/// more than one source, bare otherwise so the output keeps its plain name.
fn column_ident(qualifier: Option<&str>, column: &str, multiple_relations: bool) -> Expr {
    match qualifier {
        Some(qualifier) if multiple_relations => {
            Expr::CompoundIdentifier(vec![ident::quote(qualifier), ident::quote(column)])
        }
        _ => Expr::Identifier(ident::quote(column)),
    }
}

fn renames(rename: Option<&RenameSelectItem>) -> Vec<(String, String)> {
    match rename {
        None => Vec::new(),
        Some(RenameSelectItem::Single(rename)) => {
            vec![(rename.ident.value.clone(), rename.alias.value.clone())]
        }
        Some(RenameSelectItem::Multiple(renames)) => renames
            .iter()
            .map(|rename| (rename.ident.value.clone(), rename.alias.value.clone()))
            .collect(),
    }
}

/// Apply `ILIKE` / `EXCLUDE` to a wildcard's `(qualifier, name)` columns in the
/// documented order. `callee` names the function whose `*` is being expanded
/// (`OBJECT_CONSTRUCT`, …) so a refusal reports that call; `None` is `SELECT *`.
fn filter_wildcard_columns(
    mut columns: Vec<(Option<String>, String)>,
    options: &WildcardAdditionalOptions,
    callee: Option<&str>,
) -> Result<Vec<(Option<String>, String)>, EmulatorError> {
    if options.opt_exclude.is_some() && options.opt_ilike.is_some() {
        return Err(EmulatorError::Unsupported(match callee {
            Some(name) => format!("ILIKE and EXCLUDE cannot be combined in {name}(*)"),
            None => "ILIKE and EXCLUDE cannot be combined in one SELECT *".to_string(),
        }));
    }
    if let Some(ilike) = options.opt_ilike.as_ref() {
        columns = apply_ilike(columns, ilike);
        if columns.is_empty() {
            return Err(EmulatorError::Sql(
                "001080 (42601): SELECT with no columns".to_string(),
            ));
        }
    }
    if let Some(exclude) = options.opt_exclude.as_ref() {
        columns = apply_exclude(columns, exclude, callee)?;
    }
    Ok(columns)
}

fn apply_ilike(
    columns: Vec<(Option<String>, String)>,
    ilike: &IlikeSelectItem,
) -> Vec<(Option<String>, String)> {
    let pattern = ilike.pattern.to_lowercase();
    columns
        .into_iter()
        .filter(|(_, column)| like_matches(&pattern, &column.to_lowercase()))
        .collect()
}

/// Snowflake `ILIKE` wildcards: `_` matches one character, `%` any sequence.
pub(crate) fn like_matches(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let mut states = vec![vec![false; text.len() + 1]; pattern.len() + 1];
    states[0][0] = true;
    for index in 1..=pattern.len() {
        if pattern[index - 1] == '%' {
            states[index][0] = states[index - 1][0];
        }
    }
    for index in 1..=pattern.len() {
        for position in 1..=text.len() {
            states[index][position] = match pattern[index - 1] {
                '%' => states[index - 1][position] || states[index][position - 1],
                '_' => states[index - 1][position - 1],
                character => states[index - 1][position - 1] && character == text[position - 1],
            };
        }
    }
    states[pattern.len()][text.len()]
}

fn apply_exclude(
    columns: Vec<(Option<String>, String)>,
    exclude: &ExcludeSelectItem,
    callee: Option<&str>,
) -> Result<Vec<(Option<String>, String)>, EmulatorError> {
    let excluded: Vec<String> = match exclude {
        ExcludeSelectItem::Single(name) => vec![last_ident_key(name)],
        ExcludeSelectItem::Multiple(names) => names.iter().map(last_ident_key).collect(),
    };
    for name in &excluded {
        if !columns
            .iter()
            .any(|(_, column)| column.eq_ignore_ascii_case(name))
        {
            return Err(EmulatorError::InvalidIdentifier(match callee {
                Some(callee) => format!("invalid identifier '{name}' in {callee}(* EXCLUDE)"),
                None => format!("invalid identifier '{name}' in SELECT * EXCLUDE"),
            }));
        }
    }
    Ok(columns
        .into_iter()
        .filter(|(_, column)| {
            !excluded
                .iter()
                .any(|name| name.eq_ignore_ascii_case(column))
        })
        .collect())
}

// ---------------------------------------------------------------------------
// OBJECT_CONSTRUCT(*) wildcard
// ---------------------------------------------------------------------------

/// `OBJECT_CONSTRUCT(*)` and `OBJECT_CONSTRUCT_KEEP_NULL(*)` construct the
/// object from the columns of the row source in scope. `sqlparser` parses the
/// wildcard (and its `ILIKE` / `EXCLUDE` forms) as a function argument the
/// planner cannot turn into columns, so the key/value pairs are expanded here
/// from the same column walk and modifier rules `SELECT *` uses
/// (<https://docs.snowflake.com/en/sql-reference/functions/object_construct>).
async fn expand_object_construct_wildcards(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let has_wildcard = select.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(expression)
        | SelectItem::ExprWithAlias {
            expr: expression, ..
        } => has_object_construct_wildcard(expression),
        _ => false,
    });
    if !has_wildcard {
        return Ok(());
    }
    let relations = from_columns(session, &select.from, scope)
        .await
        .ok_or_else(|| object_construct_columns_error("OBJECT_CONSTRUCT"))?;
    let multiple = relations.len() > 1;
    let mut error = None;
    for item in select.projection.iter_mut() {
        let expression = match item {
            SelectItem::UnnamedExpr(expression) => expression,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        visit_current_query_expressions_mut(expression, |expression| {
            if error.is_some() {
                return ControlFlow::Break(());
            }
            let Expr::Function(function) = expression else {
                return ControlFlow::Continue(());
            };
            match expand_object_construct_wildcard(function, &relations, multiple) {
                Ok(_) => ControlFlow::Continue(()),
                Err(found) => {
                    error = Some(found);
                    ControlFlow::Break(())
                }
            }
        });
        if error.is_some() {
            break;
        }
    }
    match error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn object_construct_columns_error(name: &str) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "{name}(*) cannot enumerate the row source's columns"
    ))
}

fn has_object_construct_wildcard(expression: &Expr) -> bool {
    let mut found = false;
    visit_current_query_expressions(expression, |expression| {
        if let Expr::Function(function) = expression
            && object_construct_name(function).is_some()
            && let FunctionArguments::List(list) = &function.args
            && list.args.iter().any(is_wildcard_argument)
        {
            found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    found
}

fn is_wildcard_argument(argument: &FunctionArg) -> bool {
    matches!(
        argument,
        FunctionArg::Unnamed(
            FunctionArgExpr::Wildcard
                | FunctionArgExpr::WildcardWithOptions(_)
                | FunctionArgExpr::QualifiedWildcard(_)
        )
    )
}

/// The upper-cased name when `function` is one of the two object constructors.
fn object_construct_name(function: &Function) -> Option<String> {
    let name = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())?
        .value
        .to_ascii_uppercase();
    matches!(
        name.as_str(),
        "OBJECT_CONSTRUCT" | "OBJECT_CONSTRUCT_KEEP_NULL"
    )
    .then_some(name)
}

fn expand_object_construct_wildcard(
    function: &mut Function,
    relations: &[Relation],
    multiple: bool,
) -> Result<bool, EmulatorError> {
    let Some(name) = object_construct_name(function) else {
        return Ok(false);
    };
    let FunctionArguments::List(list) = &mut function.args else {
        return Ok(false);
    };
    let Some(position) = list.args.iter().position(is_wildcard_argument) else {
        return Ok(false);
    };
    if list.args.len() != 1 {
        return Err(EmulatorError::Sql(format!(
            "{name}(*) takes no other arguments"
        )));
    }
    let columns = match &list.args[position] {
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => visible_object_columns(relations),
        FunctionArg::Unnamed(FunctionArgExpr::WildcardWithOptions(options)) => {
            reject_unsupported_wildcard_options(options, &name)?;
            let all = visible_object_columns(relations);
            filter_object_columns(all, options, &name)?
        }
        FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(qualifier)) => {
            let wanted = last_ident_key(qualifier);
            let relation = relations
                .iter()
                .find(|relation| relation.qualifier.as_deref() == Some(wanted.as_str()))
                .ok_or_else(|| {
                    EmulatorError::InvalidIdentifier(format!(
                        "invalid identifier '{wanted}' in {name}({wanted}.*)"
                    ))
                })?;
            relation_visible_object_columns(relation)
        }
        _ => return Ok(false),
    };
    if columns.is_empty() {
        return Err(object_construct_columns_error(&name));
    }
    let mut expanded = Vec::with_capacity(columns.len() * 2);
    for (qualifier, key, display) in columns {
        expanded.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
            Value::SingleQuotedString(display).into(),
        ))));
        expanded.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(column_ident(
            qualifier.as_deref(),
            &key,
            multiple,
        ))));
    }
    list.args = expanded;
    Ok(true)
}

fn reject_unsupported_wildcard_options(
    options: &WildcardAdditionalOptions,
    name: &str,
) -> Result<(), EmulatorError> {
    if options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
    {
        return Err(EmulatorError::Unsupported(format!(
            "{name}(*) supports only ILIKE and EXCLUDE on the wildcard"
        )));
    }
    Ok(())
}

fn visible_object_columns(relations: &[Relation]) -> Vec<(Option<String>, String, String)> {
    relations
        .iter()
        .flat_map(relation_visible_object_columns)
        .collect()
}

fn relation_visible_object_columns(relation: &Relation) -> Vec<(Option<String>, String, String)> {
    relation
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| !column.starts_with(HIDDEN_PREFIX))
        .map(|(index, column)| {
            (
                relation.qualifier.clone(),
                column.clone(),
                relation
                    .displays
                    .get(index)
                    .cloned()
                    .unwrap_or_else(|| snowflake_name(column)),
            )
        })
        .collect()
}

/// Apply the wildcard's `ILIKE` / `EXCLUDE` to the visible columns while keeping
/// each surviving column's storage key for the value reference.
fn filter_object_columns(
    columns: Vec<(Option<String>, String, String)>,
    options: &WildcardAdditionalOptions,
    name: &str,
) -> Result<Vec<(Option<String>, String, String)>, EmulatorError> {
    let names = columns
        .iter()
        .map(|(qualifier, _, display)| (qualifier.clone(), display.clone()))
        .collect();
    let filtered = filter_wildcard_columns(names, options, Some(name))?;
    let mut selected = Vec::with_capacity(filtered.len());
    let mut cursor = 0usize;
    for wanted in filtered {
        while cursor < columns.len() {
            let candidate = &columns[cursor];
            cursor += 1;
            if candidate.0 == wanted.0 && candidate.2 == wanted.1 {
                selected.push(candidate.clone());
                break;
            }
        }
    }
    Ok(selected)
}

/// Walk the expressions of the current SELECT without descending into nested
/// subquery bodies: an inner `HASH(*)`/`HASH_AGG(*)`/`OBJECT_CONSTRUCT(*)` belongs
/// to that subquery's own rewrite, which runs after the outer select (through
/// `rewrite_expression_subqueries`).
struct CurrentQueryExpressions<'a, F> {
    nested: usize,
    visit: &'a mut F,
}

impl<F> datafusion::sql::sqlparser::ast::Visitor for CurrentQueryExpressions<'_, F>
where
    F: FnMut(&Expr) -> ControlFlow<()>,
{
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.nested += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.nested = self.nested.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &Expr) -> ControlFlow<()> {
        if self.nested == 0 {
            (self.visit)(expression)
        } else {
            ControlFlow::Continue(())
        }
    }
}

struct CurrentQueryExpressionsMut<'a, F> {
    nested: usize,
    visit: &'a mut F,
}

impl<F> VisitorMut for CurrentQueryExpressionsMut<'_, F>
where
    F: FnMut(&mut Expr) -> ControlFlow<()>,
{
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nested += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nested = self.nested.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
        if self.nested == 0 {
            (self.visit)(expression)
        } else {
            ControlFlow::Continue(())
        }
    }
}

pub(crate) fn visit_current_query_expressions<V, F>(value: &V, mut visit: F)
where
    V: datafusion::sql::sqlparser::ast::Visit,
    F: FnMut(&Expr) -> ControlFlow<()>,
{
    let mut visitor = CurrentQueryExpressions {
        nested: 0,
        visit: &mut visit,
    };
    let _ = datafusion::sql::sqlparser::ast::Visit::visit(value, &mut visitor);
}

pub(crate) fn visit_current_query_expressions_mut<V, F>(value: &mut V, mut visit: F)
where
    V: VisitMut,
    F: FnMut(&mut Expr) -> ControlFlow<()>,
{
    let mut visitor = CurrentQueryExpressionsMut {
        nested: 0,
        visit: &mut visit,
    };
    let _ = datafusion::sql::sqlparser::ast::VisitMut::visit(value, &mut visitor);
}

// ---------------------------------------------------------------------------
// HASH(*) wildcard
// ---------------------------------------------------------------------------

/// `HASH(*)` and its `ILIKE` / `EXCLUDE` / qualified forms, in the SELECT list
/// or GROUP BY (<https://docs.snowflake.com/en/sql-reference/functions/hash>).
/// sqlparser already parses the wildcard options as a function argument; this
/// replaces them with the visible columns in order.
async fn expand_hash_wildcards(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let in_projection = select.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(expression)
        | SelectItem::ExprWithAlias {
            expr: expression, ..
        } => has_hash_wildcard(expression),
        _ => false,
    });
    let in_group_by = match &select.group_by {
        GroupByExpr::Expressions(expressions, _) => expressions.iter().any(has_hash_wildcard),
        _ => false,
    };
    if !in_projection && !in_group_by {
        return Ok(());
    }
    let relations = from_columns(session, &select.from, scope)
        .await
        .ok_or_else(|| hash_columns_error("HASH"))?;
    let multiple = relations.len() > 1;
    let mut error = None;
    for item in select.projection.iter_mut() {
        let expression = match item {
            SelectItem::UnnamedExpr(expression) => expression,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        expand_hash_in_expression(expression, &relations, multiple, &mut error);
    }
    if let GroupByExpr::Expressions(expressions, _) = &mut select.group_by {
        for expression in expressions.iter_mut() {
            expand_hash_in_expression(expression, &relations, multiple, &mut error);
        }
    }
    match error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn hash_columns_error(name: &str) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "{name}(*) cannot enumerate the row source's columns"
    ))
}

fn has_hash_wildcard(expression: &Expr) -> bool {
    let mut found = false;
    visit_current_query_expressions(expression, |expression| {
        if let Expr::Function(function) = expression
            && hash_name(function).is_some()
            && let FunctionArguments::List(list) = &function.args
            && list.args.iter().any(is_wildcard_argument)
        {
            found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    found
}

fn hash_name(function: &Function) -> Option<String> {
    let name = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())?
        .value
        .to_ascii_uppercase();
    (name == "HASH").then_some(name)
}

fn expand_hash_in_expression(
    expression: &mut Expr,
    relations: &[Relation],
    multiple: bool,
    error: &mut Option<EmulatorError>,
) {
    visit_current_query_expressions_mut(expression, |expression| {
        if error.is_some() {
            return ControlFlow::Break(());
        }
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        match expand_hash_wildcard(function, relations, multiple) {
            Ok(_) => ControlFlow::Continue(()),
            Err(found) => {
                *error = Some(found);
                ControlFlow::Break(())
            }
        }
    });
}

fn hash_qualifier_marker(argument: &FunctionArg) -> Option<String> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(function))) = argument else {
        return None;
    };
    let name = function.name.0.last().and_then(|part| part.as_ident())?;
    if !name
        .value
        .eq_ignore_ascii_case("sf_hash_qualified_wildcard")
    {
        return None;
    }
    let arguments = super::ast_helpers::call_arguments(function)?;
    let [Expr::Value(value)] = arguments.as_slice() else {
        return None;
    };
    match &value.value {
        Value::SingleQuotedString(qualifier) => Some(qualifier.clone()),
        _ => None,
    }
}

fn hash_relation_columns(
    relations: &[Relation],
    wanted: &str,
    name: &str,
) -> Result<Vec<(Option<String>, String, String)>, EmulatorError> {
    let wanted = wanted.to_ascii_lowercase();
    let relation = relations
        .iter()
        .find(|relation| relation.qualifier.as_deref() == Some(wanted.as_str()))
        .ok_or_else(|| {
            EmulatorError::InvalidIdentifier(format!(
                "invalid identifier '{wanted}' in {name}({wanted}.*)"
            ))
        })?;
    Ok(relation_visible_object_columns(relation))
}

fn expand_hash_wildcard(
    function: &mut Function,
    relations: &[Relation],
    multiple: bool,
) -> Result<bool, EmulatorError> {
    let Some(name) = hash_name(function) else {
        return Ok(false);
    };
    let FunctionArguments::List(list) = &mut function.args else {
        return Ok(false);
    };
    let (qualifier, position) = match list.args.as_slice() {
        [argument] if is_wildcard_argument(argument) => (None, 0),
        [first, argument] if is_wildcard_argument(argument) => {
            let qualifier = hash_qualifier_marker(first)
                .ok_or_else(|| EmulatorError::Sql(format!("{name}(*) takes no other arguments")))?;
            (Some(qualifier), 1)
        }
        _ => {
            if list.args.iter().any(is_wildcard_argument) {
                return Err(EmulatorError::Sql(format!(
                    "{name}(*) takes no other arguments"
                )));
            }
            return Ok(false);
        }
    };
    let columns = match &list.args[position] {
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => match qualifier.as_deref() {
            Some(wanted) => hash_relation_columns(relations, wanted, &name)?,
            None => visible_object_columns(relations),
        },
        FunctionArg::Unnamed(FunctionArgExpr::WildcardWithOptions(options)) => {
            reject_unsupported_wildcard_options(options, &name)?;
            let all = match qualifier.as_deref() {
                Some(wanted) => hash_relation_columns(relations, wanted, &name)?,
                None => visible_object_columns(relations),
            };
            filter_object_columns(all, options, &name)?
        }
        FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(qualifier)) => {
            let wanted = last_ident_key(qualifier);
            hash_relation_columns(relations, &wanted, &name)?
        }
        _ => return Ok(false),
    };
    if columns.is_empty() {
        return Err(hash_columns_error(&name));
    }
    let mut expanded = Vec::with_capacity(columns.len());
    for (qualifier, key, _) in columns {
        expanded.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(column_ident(
            qualifier.as_deref(),
            &key,
            multiple,
        ))));
    }
    list.args = expanded;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Shadowed qualified ORDER BY columns
// ---------------------------------------------------------------------------

/// Prefix of the row-source copy a shadowed `ORDER BY` column adds.
const HIDDEN_ORDER_PREFIX: &str = "__sf_hidden_order_";

/// One `FROM` slot whose source carries a hidden sort column.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum OrderSlot {
    From(usize),
    Join(usize, usize),
}

struct OrderSource {
    slot: OrderSlot,
    qualifier: String,
    alias: Ident,
}

struct HiddenOrderColumn {
    slot: OrderSlot,
    qualifier: String,
    column: String,
    hidden_name: String,
    source_expr: Expr,
    hidden_expr: Expr,
}

/// One projected expression a `DISTINCT` sort key may read.
struct SelectedOrderExpression {
    canonical: String,
    output: Option<Ident>,
}

/// The row sources a `DISTINCT` sort key resolves against. A qualified source
/// reference and its unqualified spelling name the same column; two different
/// source qualifiers name two different columns.
struct DistinctOrderScope<'a> {
    sources: &'a [OrderSource],
    relations: Option<&'a [Relation]>,
}

impl DistinctOrderScope<'_> {
    fn relation_for(&self, source: &OrderSource) -> Option<&Relation> {
        self.relations?.iter().find(|relation| {
            relation
                .qualifier
                .as_deref()
                .is_some_and(|qualifier| qualifier.eq_ignore_ascii_case(&source.qualifier))
        })
    }

    fn source_has_column(&self, source: &OrderSource, column: &str) -> Option<bool> {
        let relation = self.relation_for(source)?;
        Some(
            relation
                .columns
                .iter()
                .any(|candidate| candidate.eq_ignore_ascii_case(column)),
        )
    }

    fn column_key(
        &self,
        qualifier: Option<&Ident>,
        column: &Ident,
        aliases: Option<&HashSet<String>>,
    ) -> String {
        let column = column.value.to_lowercase();
        if let Some(qualifier) = qualifier {
            let qualifier = qualifier.value.to_lowercase();
            if self
                .sources
                .iter()
                .any(|source| source.qualifier == qualifier)
            {
                return format!("{qualifier}\u{1f}{column}");
            }
            return format!("?{qualifier}\u{1f}{column}");
        }
        // A bare name in `ORDER BY` resolves to a select-list alias before the
        // row source, so it is not the same key as a selected source column.
        if aliases.is_some_and(|aliases| aliases.contains(&column)) {
            return format!("@alias\u{1f}{column}");
        }
        let mut owners = self
            .sources
            .iter()
            .filter(|source| self.source_has_column(source, &column) == Some(true));
        if let Some(owner) = owners.next()
            && owners.next().is_none()
        {
            return format!("{}\u{1f}{column}", owner.qualifier);
        }
        if self.relations.is_none() && self.sources.len() == 1 {
            return format!("{}\u{1f}{column}", self.sources[0].qualifier);
        }
        format!("?\u{1f}{column}")
    }

    fn canonical(&self, expr: &Expr, aliases: Option<&HashSet<String>>) -> String {
        let mut normalized = expr.clone();
        let _ = normalized.visit(&mut CanonicalOrderExpr {
            scope: self,
            aliases,
        });
        normalized.to_string()
    }

    /// The Snowflake spelling of a sort key that names one source column
    /// (`T.A`), or `None` when the expression is not such a reference.
    fn source_reference_display(&self, expr: &Expr) -> Option<String> {
        match expr {
            Expr::Identifier(ident) => {
                let column = ident.value.to_lowercase();
                let source = self
                    .sources
                    .iter()
                    .find(|source| self.source_has_column(source, &column) == Some(true));
                if let Some(source) = source {
                    return Some(format!(
                        "{}.{}",
                        ident::display_ident(&source.alias),
                        ident::display_ident(ident)
                    ));
                }
                if self.relations.is_none() && self.sources.len() == 1 {
                    return Some(format!(
                        "{}.{}",
                        ident::display_ident(&self.sources[0].alias),
                        ident::display_ident(ident)
                    ));
                }
                None
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let qualifier = &parts[parts.len() - 2];
                let column = &parts[parts.len() - 1];
                let source = self
                    .sources
                    .iter()
                    .find(|source| source.qualifier == qualifier.value.to_lowercase())?;
                if let Some(relation) = self.relation_for(source)
                    && !relation
                        .columns
                        .iter()
                        .any(|candidate| candidate.eq_ignore_ascii_case(&column.value))
                {
                    return None;
                }
                Some(format!(
                    "{}.{}",
                    ident::display_ident(qualifier),
                    ident::display_ident(column)
                ))
            }
            _ => None,
        }
    }
}

struct CanonicalOrderExpr<'a, 'b, 'c> {
    scope: &'a DistinctOrderScope<'b>,
    aliases: Option<&'c HashSet<String>>,
}

impl VisitorMut for CanonicalOrderExpr<'_, '_, '_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        while let Expr::Nested(inner) = expr {
            *expr = (**inner).clone();
        }
        match expr {
            Expr::Identifier(ident) => {
                let key = self.scope.column_key(None, ident, self.aliases);
                ident.value = key;
                ident.quote_style = None;
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let qualifier = parts[parts.len() - 2].clone();
                let column = parts[parts.len() - 1].clone();
                let key = self
                    .scope
                    .column_key(Some(&qualifier), &column, self.aliases);
                let mut ident = Ident::new(key);
                ident.quote_style = None;
                *expr = Expr::Identifier(ident);
            }
            Expr::Function(function) => {
                for part in &mut function.name.0 {
                    if let ObjectNamePart::Identifier(ident) = part {
                        ident.value = ident.value.to_lowercase();
                        ident.quote_style = None;
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

struct DistinctOrderBy<'a, 'b, 'c> {
    scope: &'a DistinctOrderScope<'b>,
    selected: &'c [SelectedOrderExpression],
    aliases: &'c HashSet<String>,
    single_row_aggregate: bool,
    nesting: usize,
    skip_aggregates: usize,
    error: Option<EmulatorError>,
}

impl DistinctOrderBy<'_, '_, '_> {
    fn matching_selected(&self, expr: &Expr) -> Option<&SelectedOrderExpression> {
        let canonical = self.scope.canonical(expr, Some(self.aliases));
        self.selected
            .iter()
            .find(|selected| selected.canonical == canonical)
    }
}

impl VisitorMut for DistinctOrderBy<'_, '_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        if self.nesting > 0 || self.skip_aggregates > 0 {
            return ControlFlow::Continue(());
        }
        if let Some(selected) = self.matching_selected(expr) {
            if let Some(output) = selected.output.clone() {
                *expr = Expr::Identifier(output);
            }
            return ControlFlow::Continue(());
        }
        if let Expr::Function(function) = expr {
            if function.over.is_some() {
                self.error = Some(super::correlated_rewrite::invalid_order_by(expr));
                return ControlFlow::Break(());
            }
            if is_aggregate_name(&last_ident_key(&function.name)) {
                self.skip_aggregates += 1;
                return ControlFlow::Continue(());
            }
        }
        if matches!(
            expr,
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        ) {
            self.error = Some(super::correlated_rewrite::invalid_order_by(expr));
            return ControlFlow::Break(());
        }
        match expr {
            Expr::Identifier(ident) => {
                if self.aliases.contains(&ident.value.to_lowercase()) {
                    return ControlFlow::Continue(());
                }
                if let Some(display) = self.scope.source_reference_display(expr) {
                    if self.single_row_aggregate {
                        *expr = Expr::Value(Value::Null.into());
                        return ControlFlow::Continue(());
                    }
                    self.error = Some(super::correlated_rewrite::invalid_order_by_text(display));
                    return ControlFlow::Break(());
                }
            }
            Expr::CompoundIdentifier(_) => {
                if let Some(display) = self.scope.source_reference_display(expr) {
                    if self.single_row_aggregate {
                        *expr = Expr::Value(Value::Null.into());
                        return ControlFlow::Continue(());
                    }
                    self.error = Some(super::correlated_rewrite::invalid_order_by_text(display));
                    return ControlFlow::Break(());
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.nesting == 0
            && self.skip_aggregates > 0
            && matches!(expr, Expr::Function(function)
                if function.over.is_none()
                    && is_aggregate_name(&last_ident_key(&function.name)))
        {
            self.skip_aggregates -= 1;
        }
        ControlFlow::Continue(())
    }
}

/// Rewrite a `DISTINCT` query's sort keys against its select-list expressions.
///
/// Live resolves a qualified sort key by source column and accepts it when the
/// select list supplies that expression (or an expression built from it), even
/// under an alias of the same name; `SELECT DISTINCT a AS a ... ORDER BY t.a`
/// therefore sorts, while `SELECT DISTINCT -a AS a ... ORDER BY t.a` is `002024`
/// because the select list projects `-a`, not `a`. Replacing the matched
/// subexpression with the output name also keeps DataFusion from demanding the
/// missing source column in its own `DISTINCT` check.
fn rewrite_distinct_order_by(
    select: &Select,
    expressions: &mut [OrderByExpr],
    sources: &[OrderSource],
    relations: Option<&[Relation]>,
) -> Result<(), EmulatorError> {
    if select.projection.iter().any(is_plain_wildcard_item) {
        return Ok(());
    }
    let scope = DistinctOrderScope { sources, relations };
    let mut selected = Vec::new();
    let mut aliases = HashSet::new();
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                aliases.insert(alias.value.to_lowercase());
                selected.push(SelectedOrderExpression {
                    canonical: scope.canonical(expr, None),
                    output: Some(alias.clone()),
                });
            }
            SelectItem::UnnamedExpr(expr) => {
                let output = match expr {
                    Expr::Identifier(ident) => Some(ident.clone()),
                    Expr::CompoundIdentifier(parts) => parts.last().cloned(),
                    _ => None,
                };
                if let Some(output) = &output {
                    aliases.insert(output.value.to_lowercase());
                }
                selected.push(SelectedOrderExpression {
                    canonical: scope.canonical(expr, None),
                    output,
                });
            }
            _ => return Ok(()),
        }
    }
    if selected.is_empty() {
        return Ok(());
    }
    // A repeated output name cannot be referenced by name; leaving a matched
    // sort key as written avoids turning `ORDER BY t.a` into the ambiguous `a`
    // of `SELECT a, -a AS a`.
    let mut output_counts: HashMap<String, usize> = HashMap::new();
    for expression in &selected {
        if let Some(output) = &expression.output {
            *output_counts
                .entry(output.value.to_lowercase())
                .or_default() += 1;
        }
    }
    for expression in &mut selected {
        if expression.output.as_ref().is_some_and(|output| {
            output_counts
                .get(&output.value.to_lowercase())
                .copied()
                .unwrap_or(0)
                > 1
        }) {
            expression.output = None;
        }
    }
    let single_row_aggregate = is_single_row_aggregate(select);
    for expression in expressions.iter_mut() {
        let mut visitor = DistinctOrderBy {
            scope: &scope,
            selected: &selected,
            aliases: &aliases,
            single_row_aggregate,
            nesting: 0,
            skip_aggregates: 0,
            error: None,
        };
        let _ = expression.expr.visit(&mut visitor);
        if let Some(error) = visitor.error {
            return Err(error);
        }
    }
    Ok(())
}

fn is_single_row_aggregate(select: &Select) -> bool {
    (match &select.group_by {
        GroupByExpr::Expressions(expressions, _) => expressions.is_empty(),
        GroupByExpr::All(_) => select.projection.iter().all(projection_has_aggregate),
    }) && (select.having.is_some() || select.projection.iter().any(projection_has_aggregate))
}

fn order_by_error_display(expr: &Expr, sources: &[OrderSource]) -> String {
    match expr {
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => format!(
            "{}.{}",
            ident::display_ident(&parts[parts.len() - 2]),
            ident::display_ident(&parts[parts.len() - 1])
        ),
        Expr::Identifier(ident) if sources.len() == 1 => format!(
            "{}.{}",
            ident::display_ident(&sources[0].alias),
            ident::display_ident(ident)
        ),
        _ => expr.to_string(),
    }
}

/// Keep a qualified `ORDER BY` source column distinct from a select-list alias of
/// the same name by carrying the value as a hidden column of the row source.
///
/// Snowflake resolves `SELECT -a AS a FROM t ORDER BY t.a` by source column, so
/// the rows sort by `t.a`, while an unqualified `ORDER BY a` or `-a` reads the
/// alias. DataFusion resolves `t.a` to the source column and adds it to the
/// select projection for the sort; the projection already has an unqualified `a`,
/// and its schema check refuses a qualified `t.a` beside an unqualified `a` as
/// ambiguous. Putting the copy on the row source instead leaves the select list
/// — and therefore subquery width, `GROUP BY ALL` and write targets — untouched.
async fn hoist_shadowed_order_by(
    session: &Session,
    select: &mut Select,
    order_by: Option<&mut OrderBy>,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let Some(OrderBy {
        kind: OrderByKind::Expressions(expressions),
        ..
    }) = order_by
    else {
        return Ok(());
    };
    if expressions.is_empty() {
        return Ok(());
    }
    let sources = order_sources(select);
    if sources.is_empty() {
        return Ok(());
    }
    if select.distinct.is_some() {
        if select.projection.iter().any(is_plain_wildcard_item) {
            let _ = expand_plain_wildcards(session, select, scope).await;
        }
        let relations = from_columns(session, &select.from, scope).await;
        return rewrite_distinct_order_by(select, expressions, &sources, relations.as_deref());
    }
    let output_names: HashSet<String> = select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_lowercase()),
            _ => None,
        })
        .collect();
    if output_names.is_empty() {
        return Ok(());
    }
    if shadowed_sort_expr(expressions, &output_names, &sources).is_none() {
        return Ok(());
    }
    if select.projection.iter().any(is_plain_wildcard_item)
        && !expand_plain_wildcards(session, select, scope).await
    {
        return Ok(());
    }
    let originals: Vec<Expr> = expressions
        .iter()
        .map(|expression| expression.expr.clone())
        .collect();
    let mut hidden: Vec<HiddenOrderColumn> = Vec::new();
    let mut replacements: HashMap<(usize, String), usize> = HashMap::new();
    let mut taken = output_names.clone();
    let mut counter = 0usize;
    for expression in expressions.iter_mut() {
        let mut visitor = ShadowedOrderColumns {
            output_names: &output_names,
            sources: &sources,
            nesting: 0,
            hidden: &mut hidden,
            replacements: &mut replacements,
            taken: &mut taken,
            counter: &mut counter,
        };
        let _ = expression.expr.visit(&mut visitor);
    }
    if hidden.is_empty() {
        return Ok(());
    }
    let explicit_grouping = match &select.group_by {
        GroupByExpr::Expressions(group_by, _) => !group_by.is_empty(),
        GroupByExpr::All(_) => true,
    };
    // A grouped query has to see the hidden copy as a grouping key as well, so
    // DataFusion accepts it in `ORDER BY`; adding an equal value beside the
    // original key does not change the groups.
    let mut grouped_hidden: HashSet<String> = HashSet::new();
    if let GroupByExpr::Expressions(group_by, _) = &mut select.group_by {
        let single_source = sources.len() == 1;
        let additions: Vec<(String, Expr)> = hidden
            .iter()
            .filter(|column| group_by_references(group_by, column, single_source))
            .map(|column| {
                (
                    column.hidden_name.to_lowercase(),
                    column.hidden_expr.clone(),
                )
            })
            .collect();
        for (name, expression) in additions {
            grouped_hidden.insert(name);
            group_by.push(expression);
        }
    }
    // An aggregate with no grouping key returns one row, so live accepts a
    // qualified source sort key there; a constant sort key leaves that shape
    // valid for DataFusion without changing the single row.
    let single_row_aggregate = is_single_row_aggregate(select);
    if single_row_aggregate {
        for expression in expressions.iter_mut() {
            let _ = expression.expr.visit(&mut HiddenOrderToNull { nesting: 0 });
        }
    } else if explicit_grouping {
        for (index, expression) in expressions.iter_mut().enumerate() {
            let mut checker = UngroupedHiddenRef {
                nesting: 0,
                aggregates: Vec::new(),
                grouped: &grouped_hidden,
                found: false,
            };
            let _ = expression.expr.visit(&mut checker);
            if checker.found {
                let offending = originals.get(index).unwrap_or(&expression.expr);
                return Err(super::correlated_rewrite::invalid_order_by_text(
                    order_by_error_display(offending, &sources),
                ));
            }
        }
    }
    let mut slots: Vec<OrderSlot> = Vec::new();
    for column in &hidden {
        if !slots.contains(&column.slot) {
            slots.push(column.slot);
        }
    }
    let mut wrapped = Vec::new();
    for slot in slots {
        let Some(factor) = order_factor(select, slot).cloned() else {
            return Err(EmulatorError::Unsupported(
                "ORDER BY source column lost its row source".to_string(),
            ));
        };
        let columns: Vec<&HiddenOrderColumn> =
            hidden.iter().filter(|column| column.slot == slot).collect();
        let Some(wrapper) = wrap_order_factor(factor, &columns) else {
            return Err(EmulatorError::Unsupported(
                "ORDER BY source column could not be wrapped".to_string(),
            ));
        };
        wrapped.push((slot, wrapper));
    }
    for (slot, factor) in wrapped {
        if let Some(target) = order_factor_mut(select, slot) {
            *target = factor;
        }
    }
    Ok(())
}

fn order_sources(select: &Select) -> Vec<OrderSource> {
    let mut sources = Vec::new();
    let push = |slot: OrderSlot, factor: &TableFactor, sources: &mut Vec<OrderSource>| {
        let Some(alias) = order_wrapper_alias(factor) else {
            return;
        };
        let qualifier = alias.name.value.to_lowercase();
        sources.push(OrderSource {
            slot,
            qualifier,
            alias: alias.name,
        });
    };
    for (index, item) in select.from.iter().enumerate() {
        push(OrderSlot::From(index), &item.relation, &mut sources);
        for (join, entry) in item.joins.iter().enumerate() {
            push(OrderSlot::Join(index, join), &entry.relation, &mut sources);
        }
    }
    sources
}

fn order_wrapper_alias(factor: &TableFactor) -> Option<TableAlias> {
    let alias = match factor {
        TableFactor::Table { name, alias, .. } => match alias {
            Some(alias) => alias,
            None => {
                let name = ident::idents(name).last().copied()?.clone();
                return Some(TableAlias {
                    explicit: false,
                    name,
                    columns: Vec::new(),
                    at: None,
                });
            }
        },
        TableFactor::Derived { alias, .. } | TableFactor::TableFunction { alias, .. } => {
            alias.as_ref()?
        }
        _ => return None,
    };
    Some(TableAlias {
        explicit: alias.explicit,
        name: alias.name.clone(),
        columns: Vec::new(),
        at: alias.at.clone(),
    })
}

fn order_factor(select: &Select, slot: OrderSlot) -> Option<&TableFactor> {
    match slot {
        OrderSlot::From(index) => select.from.get(index).map(|item| &item.relation),
        OrderSlot::Join(index, join) => select
            .from
            .get(index)
            .and_then(|item| item.joins.get(join))
            .map(|join| &join.relation),
    }
}

fn order_factor_mut(select: &mut Select, slot: OrderSlot) -> Option<&mut TableFactor> {
    match slot {
        OrderSlot::From(index) => select.from.get_mut(index).map(|item| &mut item.relation),
        OrderSlot::Join(index, join) => select
            .from
            .get_mut(index)
            .and_then(|item| item.joins.get_mut(join))
            .map(|join| &mut join.relation),
    }
}

fn shadowed_source_index(
    expr: &Expr,
    output_names: &HashSet<String>,
    sources: &[OrderSource],
) -> Option<usize> {
    let Expr::CompoundIdentifier(parts) = expr else {
        return None;
    };
    let [qualifier, column] = parts.as_slice() else {
        return None;
    };
    if !output_names.contains(&column.value.to_lowercase()) {
        return None;
    }
    let qualifier = qualifier.value.to_lowercase();
    sources
        .iter()
        .position(|source| source.qualifier == qualifier)
}

fn shadowed_sort_expr(
    expressions: &[OrderByExpr],
    output_names: &HashSet<String>,
    sources: &[OrderSource],
) -> Option<usize> {
    let mut probe = expressions.to_vec();
    for (index, expression) in probe.iter_mut().enumerate() {
        let mut finder = ShadowedOrderFinder {
            output_names,
            sources,
            nesting: 0,
            found: false,
        };
        let _ = expression.expr.visit(&mut finder);
        if finder.found {
            return Some(index);
        }
    }
    None
}

struct ShadowedOrderFinder<'a> {
    output_names: &'a HashSet<String>,
    sources: &'a [OrderSource],
    nesting: usize,
    found: bool,
}

impl VisitorMut for ShadowedOrderFinder<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.nesting > 0 {
            return ControlFlow::Continue(());
        }
        if shadowed_source_index(expr, self.output_names, self.sources).is_some() {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

struct ShadowedOrderColumns<'a> {
    output_names: &'a HashSet<String>,
    sources: &'a [OrderSource],
    /// Depth inside a subquery in the sort expression, whose columns belong to
    /// that subquery.
    nesting: usize,
    hidden: &'a mut Vec<HiddenOrderColumn>,
    replacements: &'a mut HashMap<(usize, String), usize>,
    taken: &'a mut HashSet<String>,
    counter: &'a mut usize,
}

impl VisitorMut for ShadowedOrderColumns<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.nesting > 0 {
            return ControlFlow::Continue(());
        }
        let Some(source_index) = shadowed_source_index(expr, self.output_names, self.sources)
        else {
            return ControlFlow::Continue(());
        };
        let Expr::CompoundIdentifier(parts) = expr else {
            return ControlFlow::Continue(());
        };
        let column = parts[1].value.to_lowercase();
        let key = (source_index, column.clone());
        let hidden_index = match self.replacements.get(&key) {
            Some(index) => *index,
            None => {
                let name = loop {
                    let candidate = format!("{HIDDEN_ORDER_PREFIX}{}", *self.counter);
                    *self.counter += 1;
                    if self.taken.insert(candidate.clone()) {
                        break candidate;
                    }
                };
                let source = &self.sources[source_index];
                let hidden_expr =
                    Expr::CompoundIdentifier(vec![source.alias.clone(), Ident::new(&name)]);
                self.hidden.push(HiddenOrderColumn {
                    slot: source.slot,
                    qualifier: source.qualifier.clone(),
                    column,
                    hidden_name: name,
                    source_expr: expr.clone(),
                    hidden_expr,
                });
                let index = self.hidden.len() - 1;
                self.replacements.insert(key, index);
                index
            }
        };
        *expr = self.hidden[hidden_index].hidden_expr.clone();
        ControlFlow::Continue(())
    }
}

fn group_by_references(group_by: &[Expr], column: &HiddenOrderColumn, single_source: bool) -> bool {
    group_by.iter().any(|expr| match expr {
        Expr::Identifier(ident) => {
            single_source && ident.value.eq_ignore_ascii_case(&column.column)
        }
        Expr::CompoundIdentifier(parts) => matches!(
            parts.as_slice(),
            [qualifier, name]
                if qualifier.value.eq_ignore_ascii_case(&column.qualifier)
                    && name.value.eq_ignore_ascii_case(&column.column)
        ),
        _ => false,
    })
}

struct HiddenOrderToNull {
    nesting: usize,
}

impl VisitorMut for HiddenOrderToNull {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.nesting > 0 {
            return ControlFlow::Continue(());
        }
        if let Expr::CompoundIdentifier(parts) = expr
            && parts
                .last()
                .is_some_and(|ident| ident.value.starts_with(HIDDEN_ORDER_PREFIX))
        {
            *expr = Expr::Value(Value::Null.into());
        }
        ControlFlow::Continue(())
    }
}

struct UngroupedHiddenRef<'a> {
    nesting: usize,
    aggregates: Vec<bool>,
    grouped: &'a HashSet<String>,
    found: bool,
}

impl VisitorMut for UngroupedHiddenRef<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.nesting -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let parent = self.aggregates.last().copied().unwrap_or(false);
        let aggregate = matches!(expr, Expr::Function(function)
            if function.over.is_none()
                && is_aggregate_name(&last_ident_key(&function.name)));
        self.aggregates.push(parent || aggregate);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let inside_aggregate = self.aggregates.pop().unwrap_or(false);
        if inside_aggregate || self.nesting > 0 {
            return ControlFlow::Continue(());
        }
        if let Expr::CompoundIdentifier(parts) = expr
            && let Some(ident) = parts.last()
            && ident.value.starts_with(HIDDEN_ORDER_PREFIX)
            && !self.grouped.contains(&ident.value.to_lowercase())
        {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn wrap_order_factor(factor: TableFactor, columns: &[&HiddenOrderColumn]) -> Option<TableFactor> {
    let alias = order_wrapper_alias(&factor)?;
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT *").ok()?;
    let Some(Statement::Query(skeleton)) = statements.pop() else {
        return None;
    };
    let skeleton = *skeleton;
    let SetExpr::Select(inner) = *skeleton.body.clone() else {
        return None;
    };
    let mut inner = *inner;
    inner.projection = vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())];
    for column in columns {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: column.source_expr.clone(),
            alias: Ident::new(&column.hidden_name),
        });
    }
    inner.from = vec![TableWithJoins {
        relation: factor,
        joins: Vec::new(),
    }];
    Some(TableFactor::Derived {
        lateral: false,
        subquery: Box::new(Query {
            body: Box::new(SetExpr::Select(Box::new(inner))),
            ..skeleton
        }),
        alias: Some(alias),
        sample: None,
    })
}

// ---------------------------------------------------------------------------
// ORDER BY ALL
// ---------------------------------------------------------------------------

/// `ORDER BY ALL` with a wildcard projection orders by the row source's columns.
async fn expand_order_by_all_wildcard(
    session: &Session,
    select: &mut Select,
    order_by: Option<&mut OrderBy>,
    scope: &Scope,
) {
    let Some(order_by) = order_by else {
        return;
    };
    let options = match &order_by.kind {
        OrderByKind::All(options) => *options,
        OrderByKind::Expressions(expressions)
            if expressions.len() == 1
                && expressions[0].with_fill.is_none()
                && is_all_identifier(&expressions[0].expr) =>
        {
            expressions[0].options
        }
        _ => return,
    };
    if !select.projection.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        return;
    }
    let Some(relations) = from_columns(session, &select.from, scope).await else {
        return;
    };
    let multiple = relations.len() > 1;
    let mut expressions = Vec::new();
    for relation in &relations {
        for column in &relation.columns {
            expressions.push(OrderByExpr {
                expr: column_ident(relation.qualifier.as_deref(), column, multiple),
                options,
                with_fill: None,
            });
        }
    }
    if !expressions.is_empty() {
        order_by.kind = OrderByKind::Expressions(expressions);
    }
}

fn apply_order_by_all(
    select: &Select,
    order_by: Option<&mut OrderBy>,
) -> Result<(), EmulatorError> {
    let Some(order_by) = order_by else {
        return Ok(());
    };
    let options = match &order_by.kind {
        OrderByKind::All(options) => *options,
        // `SnowflakeDialect` does not enable `supports_order_by_all`, so
        // `ORDER BY ALL` arrives as a bare `all` identifier.
        OrderByKind::Expressions(expressions)
            if expressions.len() == 1
                && expressions[0].with_fill.is_none()
                && is_all_identifier(&expressions[0].expr) =>
        {
            expressions[0].options
        }
        _ => return Ok(()),
    };
    if select.projection.iter().any(projection_has_aggregate) {
        // Snowflake: "You cannot specify ORDER BY ALL if a column in the SELECT
        // list uses an aggregate function."
        return Err(EmulatorError::Sql(
            "001020 (42601): ORDER BY ALL is not allowed with an aggregate function in the \
             SELECT list"
                .to_string(),
        ));
    }
    // By position, which is what `ORDER BY ALL` means (`sql-reference/constructs/
    // order-by`): it orders the select list, so a repeated output name is not a
    // name reference that could be ambiguous (live rejects `SELECT 1 AS x, 2 AS x
    // ORDER BY x` as ambiguous and accepts `… ORDER BY ALL`).
    let mut expressions = Vec::with_capacity(select.projection.len());
    for (index, item) in select.projection.iter().enumerate() {
        if matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        ) {
            return Err(EmulatorError::Unsupported(
                "ORDER BY ALL with a wildcard projection is not supported".to_string(),
            ));
        }
        expressions.push(OrderByExpr {
            expr: Expr::Value(datafusion::sql::sqlparser::ast::ValueWithSpan::from(
                Value::Number((index + 1).to_string(), false),
            )),
            options,
            with_fill: None,
        });
    }
    order_by.kind = OrderByKind::Expressions(expressions);
    Ok(())
}

fn is_all_identifier(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(ident)
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("all"))
}

pub(crate) fn projection_has_aggregate(item: &SelectItem) -> bool {
    let mut found = false;
    let _ = visit_expressions(item, |expr| {
        if let Expr::Function(function) = expr
            && function.over.is_none()
            && !function.within_group.is_empty()
        {
            found = true;
        }
        if let Expr::Function(function) = expr
            && function.over.is_none()
            && is_aggregate_name(&last_ident_key(&function.name))
        {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

pub(crate) fn is_aggregate_name(name: &str) -> bool {
    matches!(
        name.to_uppercase().as_str(),
        "COUNT"
            | "SUM"
            | "AVG"
            | "MIN"
            | "MAX"
            | "MEDIAN"
            | "STDDEV"
            | "STDDEV_POP"
            | "STDDEV_SAMP"
            | "VARIANCE"
            | "VAR_POP"
            | "VAR_SAMP"
            | "ARRAY_AGG"
            | "OBJECT_AGG"
            | "LISTAGG"
            | "ANY_VALUE"
            | "APPROX_COUNT_DISTINCT"
    )
}

// ---------------------------------------------------------------------------
// TOP / FETCH
// ---------------------------------------------------------------------------

const HIDDEN_TOP_ROW: &str = "__sf_hidden_top_row";
const HIDDEN_TOP_TIES: &str = "__sf_hidden_top_ties";
const HIDDEN_TOP_TOTAL: &str = "__sf_hidden_top_total";
const HIDDEN_TOP_KEY: &str = "__sf_hidden_top_key_";
const TOP_ALIAS: &str = "__sf_hidden_top";

/// Returns `true` when the query was replaced by a row-number wrapper, in which
/// case the caller must not write the old body back.
async fn apply_top(
    session: &Session,
    query: &mut Query,
    select: &mut Select,
    scope: &Scope,
) -> Result<bool, EmulatorError> {
    let Some(top) = select.top.take() else {
        return Ok(false);
    };
    let quantity = top_quantity(&top)?;
    let keys = order_by_keys(query.order_by.as_ref());
    apply_row_limit(
        session,
        query,
        select,
        scope,
        quantity,
        top.percent,
        top.with_ties,
        keys,
    )
    .await
}

/// Returns `true` when the query was replaced by a row-number wrapper.
async fn apply_fetch(
    session: &Session,
    query: &mut Query,
    select: &mut Select,
    scope: &Scope,
) -> Result<bool, EmulatorError> {
    let Some(fetch) = query.fetch.take() else {
        return Ok(false);
    };
    let Fetch {
        with_ties,
        percent,
        quantity,
    } = fetch;
    let count = match quantity.as_ref() {
        Some(expr) => integer_quantity(expr)?,
        None => Some(1),
    };
    if with_ties || percent {
        let keys = order_by_keys(query.order_by.as_ref());
        return apply_row_limit(
            session, query, select, scope, count, percent, with_ties, keys,
        )
        .await;
    }
    set_limit(query, count.map(|count| number(count.to_string())));
    Ok(false)
}

fn order_by_keys(order_by: Option<&OrderBy>) -> Vec<OrderByExpr> {
    match order_by.map(|order_by| &order_by.kind) {
        Some(OrderByKind::Expressions(expressions)) => expressions.clone(),
        _ => Vec::new(),
    }
}

async fn apply_row_limit(
    session: &Session,
    query: &mut Query,
    select: &mut Select,
    scope: &Scope,
    quantity: Option<u64>,
    percent: bool,
    with_ties: bool,
    keys: Vec<OrderByExpr>,
) -> Result<bool, EmulatorError> {
    let Some(quantity) = quantity else {
        return Ok(false);
    };
    if !percent && !with_ties {
        set_limit(query, Some(number(quantity.to_string())));
        return Ok(false);
    }
    let _ = (session, scope);
    wrap_with_row_number(query, select, quantity, percent, with_ties, keys)?;
    Ok(true)
}

/// Rewrite the enclosing query into
///
/// ```sql
/// SELECT * FROM (SELECT <projection>, <order keys>, <rank columns> FROM ...) t
///  WHERE <rank predicate> ORDER BY <keys>
/// ```
///
/// The rank and key columns are hidden (`__sf_hidden_*`) and stripped from the
/// result.
fn wrap_with_row_number(
    query: &mut Query,
    select: &Select,
    quantity: u64,
    percent: bool,
    with_ties: bool,
    keys: Vec<OrderByExpr>,
) -> Result<(), EmulatorError> {
    if select.distinct.is_some() {
        return Err(EmulatorError::Unsupported(
            "TOP ... PERCENT / WITH TIES combined with DISTINCT is not supported".to_string(),
        ));
    }
    let mut inner = select.clone();
    let mut inner_query = query.clone();
    inner_query.order_by = None;
    inner_query.limit_clause = None;
    inner_query.fetch = None;
    let mut outer_order = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let name = format!("{HIDDEN_TOP_KEY}{index}");
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: key.expr.clone(),
            alias: Ident::new(&name),
        });
        outer_order.push(OrderByExpr {
            expr: Expr::Identifier(Ident::new(name)),
            options: key.options,
            with_fill: None,
        });
    }
    let window_order = keys;
    inner.projection.push(SelectItem::ExprWithAlias {
        expr: window_function("row_number", window_order.clone(), Vec::new()),
        alias: Ident::new(HIDDEN_TOP_ROW),
    });
    if with_ties {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: window_function("rank", window_order, Vec::new()),
            alias: Ident::new(HIDDEN_TOP_TIES),
        });
    }
    if percent {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: window_function("count", Vec::new(), Vec::new()),
            alias: Ident::new(HIDDEN_TOP_TOTAL),
        });
    }
    *inner_query.body = SetExpr::Select(Box::new(inner));
    let predicate = match (percent, with_ties) {
        (true, true) => ceiling_predicate(HIDDEN_TOP_TIES, quantity),
        (true, false) => ceiling_predicate(HIDDEN_TOP_ROW, quantity),
        (false, true) => comparison_predicate(HIDDEN_TOP_TIES, quantity),
        (false, false) => comparison_predicate(HIDDEN_TOP_ROW, quantity),
    };
    let mut select = plain_select();
    select.projection = vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())];
    select.from = vec![TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner_query),
            alias: Some(TableAlias {
                explicit: true,
                name: Ident::new(TOP_ALIAS),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    select.selection = Some(predicate);
    *query = Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select))),
        order_by: if outer_order.is_empty() {
            None
        } else {
            Some(OrderBy {
                kind: OrderByKind::Expressions(outer_order),
                interpolate: None,
            })
        },
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    Ok(())
}

/// `rank <= n`
fn comparison_predicate(column: &str, quantity: u64) -> Expr {
    binary(
        Expr::Identifier(Ident::new(column)),
        BinaryOperator::LtEq,
        number(quantity.to_string()),
    )
}

/// `(rank - 1) * 100 < percent * total`, i.e. `rank <= ceil(percent/100 * total)`.
fn ceiling_predicate(column: &str, percent: u64) -> Expr {
    // Parenthesised so that rendering the statement and parsing it again (the
    // engine rewrites queries by string round-trip) keeps the intended tree.
    let rank = Expr::Nested(Box::new(binary(
        Expr::Nested(Box::new(binary(
            Expr::Identifier(Ident::new(column)),
            BinaryOperator::Minus,
            number("1"),
        ))),
        BinaryOperator::Multiply,
        number("100"),
    )));
    let threshold = Expr::Nested(Box::new(binary(
        number(percent.to_string()),
        BinaryOperator::Multiply,
        Expr::Identifier(Ident::new(HIDDEN_TOP_TOTAL)),
    )));
    binary(rank, BinaryOperator::Lt, threshold)
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

fn number(text: impl Into<String>) -> Expr {
    Expr::Value(Value::Number(text.into(), false).into())
}

fn window_function(name: &str, order_by: Vec<OrderByExpr>, args: Vec<Expr>) -> Expr {
    window_function_partitioned(name, order_by, args, Vec::new())
}

fn window_function_partitioned(
    name: &str,
    order_by: Vec<OrderByExpr>,
    args: Vec<Expr>,
    partition_by: Vec<Expr>,
) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: if args.is_empty() && name == "count" {
                vec![FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
            } else {
                args.into_iter()
                    .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                    .collect()
            },
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None::<NullTreatment>,
        over: Some(WindowType::WindowSpec(WindowSpec {
            window_name: None,
            partition_by,
            order_by,
            window_frame: None,
        })),
        within_group: Vec::new(),
    })
}

fn top_quantity(top: &Top) -> Result<Option<u64>, EmulatorError> {
    match &top.quantity {
        None => Ok(None),
        Some(TopQuantity::Constant(value)) => Ok(Some(*value)),
        Some(TopQuantity::Expr(expr)) => integer_quantity(expr),
    }
}

/// `NULL`, `''` and `$$$$` mean "no limit"
/// (<https://docs.snowflake.com/en/sql-reference/constructs/limit>).
fn integer_quantity(expr: &Expr) -> Result<Option<u64>, EmulatorError> {
    let Expr::Value(value) = expr else {
        return Err(EmulatorError::Sql(
            "invalid row count: expected a non-negative integer constant".to_string(),
        ));
    };
    match &value.value {
        Value::Number(text, _) => text.parse::<u64>().map(Some).map_err(|_| {
            EmulatorError::Sql(format!(
                "invalid row count '{text}': expected a non-negative integer"
            ))
        }),
        Value::Null => Ok(None),
        Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) if text.is_empty() => {
            Ok(None)
        }
        Value::DollarQuotedString(text) if text.value.is_empty() => Ok(None),
        other => Err(EmulatorError::Sql(format!(
            "invalid row count '{other}': expected a non-negative integer"
        ))),
    }
}

fn set_limit(query: &mut Query, limit: Option<Expr>) {
    let offset = match query.limit_clause.take() {
        Some(LimitClause::LimitOffset { offset, .. }) => offset,
        Some(other) => {
            query.limit_clause = Some(other);
            return;
        }
        None => None,
    };
    query.limit_clause = Some(LimitClause::LimitOffset {
        limit,
        offset,
        limit_by: Vec::new(),
    });
}

// ---------------------------------------------------------------------------
// $<col_position>
// ---------------------------------------------------------------------------

async fn rewrite_column_positions(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    if !select.projection.iter().any(item_has_position) {
        return Ok(());
    }
    let Some(relations) = from_columns(session, &select.from, scope).await else {
        return Ok(());
    };
    let columns = flattened_columns(&relations);
    if columns.is_empty() {
        return Ok(());
    }
    let multiple = relations.len() > 1;
    let mut visitor = ColumnPosition {
        columns: &columns,
        relations: &relations,
        multiple,
    };
    for item in &mut select.projection {
        if let ControlFlow::Break(error) = item.visit(&mut visitor) {
            return Err(error);
        }
    }
    if let Some(selection) = select.selection.as_mut()
        && let ControlFlow::Break(error) = selection.visit(&mut visitor)
    {
        return Err(error);
    }
    if let Some(having) = select.having.as_mut()
        && let ControlFlow::Break(error) = having.visit(&mut visitor)
    {
        return Err(error);
    }
    if let Some(qualify) = select.qualify.as_mut()
        && let ControlFlow::Break(error) = qualify.visit(&mut visitor)
    {
        return Err(error);
    }
    Ok(())
}

/// `$<n>` inside `ORDER BY` refers to the same `FROM` columns as the select
/// list, so it is resolved against them here.
async fn rewrite_order_by_positions(
    session: &Session,
    select: &Select,
    query: &mut Query,
    scope: &Scope,
) {
    let Some(order_by) = query.order_by.as_mut() else {
        return;
    };
    let OrderByKind::Expressions(expressions) = &mut order_by.kind else {
        return;
    };
    if !expressions
        .iter()
        .any(|expression| expression_has_position(&expression.expr))
    {
        return;
    }
    let Some(relations) = from_columns(session, &select.from, scope).await else {
        return;
    };
    let columns = flattened_columns(&relations);
    if columns.is_empty() {
        return;
    }
    let multiple = relations.len() > 1;
    let mut visitor = ColumnPosition {
        columns: &columns,
        relations: &relations,
        multiple,
    };
    for expression in expressions {
        let _ = expression.expr.visit(&mut visitor);
    }
}

/// The `FROM` columns in order, each paired with the row source it belongs to, so
/// a bare `$<n>` counts across the whole clause the way Snowflake documents it.
fn flattened_columns(relations: &[Relation]) -> Vec<(Option<String>, String)> {
    relations
        .iter()
        .flat_map(|relation| {
            relation
                .columns
                .iter()
                .map(|column| (relation.qualifier.clone(), column.clone()))
        })
        .collect()
}

fn expression_has_position(expr: &Expr) -> bool {
    let mut found = false;
    let _ = visit_expressions(expr, |expr| {
        if column_position(expr).is_some() || qualified_column_position(expr).is_some() {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn item_has_position(item: &SelectItem) -> bool {
    let mut found = false;
    let _ = visit_expressions(item, |expr| {
        if column_position(expr).is_some() || qualified_column_position(expr).is_some() {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

/// `$<n>` parses as a placeholder; Snowflake reads it as the n-th (1-based)
/// column of the `FROM` clause (<https://docs.snowflake.com/en/sql-reference/sql/select>).
///
/// Over a `VALUES` literal the same reference is what names its positional
/// columns, `$1` for `COLUMN1` (`sql-reference/constructs/values`).
fn column_position(expr: &Expr) -> Option<usize> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let Value::Placeholder(text) = &value.value else {
        return None;
    };
    placeholder_position(text)
}

/// `v.$<n>`, which `sqlparser` reads as a compound identifier whose last part is
/// the unquoted word `$<n>`. The qualifier picks the row source, so the position
/// is counted within that source's own columns rather than across the `FROM`
/// clause: `SELECT v1.$2, v2.$2 FROM (VALUES …) v1, (VALUES …) v2`.
///
/// A quoted `"$1"` is an ordinary identifier — a column that is actually called
/// `$1` — and is left alone.
fn qualified_column_position(expr: &Expr) -> Option<(String, usize)> {
    let Expr::CompoundIdentifier(parts) = expr else {
        return None;
    };
    let [.., qualifier, position] = parts.as_slice() else {
        return None;
    };
    if position.quote_style.is_some() {
        return None;
    }
    let position = placeholder_position(&position.value)?;
    Some((qualifier.value.clone(), position))
}

/// The digits of `$<digits>`, or `None` for any other placeholder (`?`, `:name`,
/// a named `$variable`, which is a value rather than a position).
fn placeholder_position(text: &str) -> Option<usize> {
    let digits = text.strip_prefix('$')?;
    if digits.is_empty() || !digits.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

struct ColumnPosition<'a> {
    columns: &'a [(Option<String>, String)],
    relations: &'a [Relation],
    multiple: bool,
}

impl ColumnPosition<'_> {
    /// The identifier a positional reference stands for: `None` when the
    /// qualifier names no row source here (so the reference is not a position and
    /// the planner reports the unknown name), an error when the position is past
    /// the end of the row source it counts in.
    fn resolve(
        &self,
        qualifier: Option<&str>,
        position: usize,
    ) -> Result<Option<Expr>, EmulatorError> {
        match qualifier {
            Some(name) => {
                let Some(relation) = self.relations.iter().find(|relation| {
                    relation
                        .qualifier
                        .as_deref()
                        .is_some_and(|qualifier| qualifier.eq_ignore_ascii_case(name))
                }) else {
                    return Ok(None);
                };
                let Some(column) = relation.columns.get(position.wrapping_sub(1)) else {
                    return Err(EmulatorError::Sql(format!(
                        "invalid column position: {name}.${position} ({name} has {} columns)",
                        relation.columns.len()
                    )));
                };
                Ok(Some(Expr::CompoundIdentifier(vec![
                    ident::bare(name),
                    ident::bare(column),
                ])))
            }
            None => {
                let Some((from, column)) = self.columns.get(position.wrapping_sub(1)) else {
                    return Err(EmulatorError::Sql(format!(
                        "invalid column position: ${position} (the row source has {} columns)",
                        self.columns.len()
                    )));
                };
                Ok(Some(column_ident(from.as_deref(), column, self.multiple)))
            }
        }
    }
}

impl VisitorMut for ColumnPosition<'_> {
    type Break = EmulatorError;
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<EmulatorError> {
        let resolved = if let Some(position) = column_position(expr) {
            self.resolve(None, position)
        } else if let Some((qualifier, position)) = qualified_column_position(expr) {
            self.resolve(Some(&qualifier), position)
        } else {
            return ControlFlow::Continue(());
        };
        match resolved {
            Ok(Some(replacement)) => {
                *expr = replacement;
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub(crate) fn plain_select() -> Select {
    Select {
        select_token: AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: Vec::new(),
        exclude: None,
        into: None,
        from: Vec::new(),
        lateral_views: Vec::new(),
        prewhere: None,
        selection: None,
        connect_by: Vec::new(),
        group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: datafusion::sql::sqlparser::ast::SelectFlavor::Standard,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limit_from_clause_is_removed() {
        assert_eq!(
            strip_limit_from_clause("SELECT 1 FROM t LIMIT 2 FROM 'abc'"),
            "SELECT 1 FROM t LIMIT 2"
        );
        assert_eq!(
            strip_limit_from_clause("SELECT 1 FROM t LIMIT 2"),
            "SELECT 1 FROM t LIMIT 2"
        );
        assert_eq!(
            strip_limit_from_clause("SELECT 'LIMIT 2 FROM x' AS s"),
            "SELECT 'LIMIT 2 FROM x' AS s"
        );
        assert_eq!(
            strip_limit_from_clause("SELECT 1 FROM t ORDER BY 1 LIMIT 10 OFFSET 2"),
            "SELECT 1 FROM t ORDER BY 1 LIMIT 10 OFFSET 2"
        );
    }
}
