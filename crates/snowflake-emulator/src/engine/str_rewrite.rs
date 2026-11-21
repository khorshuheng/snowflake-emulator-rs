//! AST rewrite for Snowflake string functions.
//!
//! The functions themselves live in [`super::str_udf`]; this layer covers the
//! calls whose *shape* DataFusion cannot plan or whose name is an operator,
//! mirroring [`super::tz_rewrite`]:
//!
//! - `a || b` — a `BinaryOperator`, not a function call, and it must follow
//!   Snowflake's NULL rule (any NULL operand yields NULL).
//! - `SUBSTR(x, start[, len])` / `SUBSTRING(x FROM start FOR len)` — sqlparser
//!   parses these into `Expr::Substring`, never into a `Function`, so a plain
//!   UDF registration would never see them.
//!
//! Everything else (`LEFT`, `RIGHT`, `INSERT`, `INITCAP`, `ASCII`, …) arrives as
//! an ordinary `Expr::Function` and only needs its name swapped so the UDF wins
//! over any DataFusion builtin with the same name.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName,
    Query, SelectItem, SetExpr, Statement, Value, ValueWithSpan, VisitMut, VisitorMut,
};

use super::str_udf::{StrFunction, function_expr};

pub fn rewrite_statement(statement: &mut Statement) {
    let mut visitor = StrVisitor::default();
    let _ = statement.visit(&mut visitor);
}

#[derive(Default)]
struct StrVisitor {
    /// Original text of each unnamed projection, per query level, so the
    /// output column can keep the name Snowflake would have shown.
    projections: Vec<Vec<Option<String>>>,
}

impl VisitorMut for StrVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.projections.push(projection_names(&query.body));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let Some(originals) = self.projections.pop() else {
            return ControlFlow::Continue(());
        };
        let mut cursor = 0usize;
        apply_projection_names(query.body.as_mut(), &originals, &mut cursor);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(rewritten) = rewrite_expr(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

/// Original text of every unnamed projection in `body`, in traversal order.
///
/// Set operations are walked (`SELECT … UNION SELECT …` puts each branch in its
/// own `Select`, and those branches never produce their own `Query` event), but
/// nested queries are not: the visitor emits a separate `pre_visit_query` frame
/// for those, and recursing here would consume their names twice.
fn projection_names(body: &SetExpr) -> Vec<Option<String>> {
    let mut names = Vec::new();
    collect_projection_names(body, &mut names);
    names
}

fn collect_projection_names(body: &SetExpr, names: &mut Vec<Option<String>>) {
    match body {
        SetExpr::Select(select) => names.extend(select.projection.iter().map(|item| match item {
            SelectItem::UnnamedExpr(expr) => Some(expr.to_string()),
            _ => None,
        })),
        SetExpr::SetOperation { left, right, .. } => {
            collect_projection_names(left, names);
            collect_projection_names(right, names);
        }
        _ => {}
    }
}

/// Name each rewritten projection after the SQL the user wrote.
///
/// Only an expression the rewrite actually changed gets an alias; untouched
/// projections keep DataFusion's own naming.
fn apply_projection_names(body: &mut SetExpr, originals: &[Option<String>], cursor: &mut usize) {
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                let Some(original) = originals.get(*cursor) else {
                    return;
                };
                *cursor += 1;
                let Some(original) = original else { continue };
                let SelectItem::UnnamedExpr(expr) = item else {
                    continue;
                };
                if expr.to_string() != *original {
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: Ident::with_quote('"', original.clone()),
                    };
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            apply_projection_names(left, originals, cursor);
            apply_projection_names(right, originals, cursor);
        }
        _ => {}
    }
}

fn rewrite_expr(expr: &Expr) -> Option<Expr> {
    match expr {
        // `expr COLLATE 'spec'`: collation is accepted only where the emulator
        // can honour it (the case-sensitive defaults), and rejected otherwise
        // rather than silently returning case-sensitive results.
        Expr::Collate { expr, collation } => collate_expr(expr, collation),
        // `x || y` concatenates in Snowflake and returns NULL if either side is
        // NULL; DataFusion's own concat operator agrees, but routing it through
        // `sf_str_concat` also covers the 3+ operand chains sqlparser leaves as
        // nested binary ops, and keeps one implementation of the rule.
        Expr::BinaryOp {
            left,
            op: BinaryOperator::StringConcat,
            right,
        } => Some(function_expr(
            StrFunction::Concat.name(),
            vec![(**left).clone(), (**right).clone()],
        )),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let start = substring_from
                .as_ref()
                .map_or_else(|| int_literal(1), |start| (**start).clone());
            let mut args = vec![(**expr).clone(), start];
            if let Some(length) = substring_for {
                args.push((**length).clone());
            }
            Some(function_expr(StrFunction::Substr.name(), args))
        }
        // `a LIKE b [ESCAPE c]` is an AST node, never a function call.
        Expr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => predicate_expr(
            StrFunction::Like,
            *negated,
            *any,
            expr,
            pattern,
            escape_char,
        ),
        Expr::ILike {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => predicate_expr(
            StrFunction::ILike,
            *negated,
            *any,
            expr,
            pattern,
            escape_char,
        ),
        Expr::RLike {
            negated,
            expr,
            pattern,
            ..
        } => {
            let call = function_expr(
                StrFunction::Rlike.name(),
                vec![(**expr).clone(), (**pattern).clone()],
            );
            Some(negate(*negated, call))
        }
        // `POSITION(needle IN haystack)`: note the AST stores the needle in
        // `expr` and the haystack in `in`.
        Expr::Position { expr, r#in } => Some(function_expr(
            StrFunction::Position.name(),
            vec![(**expr).clone(), (**r#in).clone()],
        )),
        // `LISTAGG(expr[, delim]) [WITHIN GROUP (ORDER BY …)]`.
        //
        // Mapped onto DataFusion's `string_agg`, with two Snowflake differences
        // handled here: the delimiter defaults to the empty string, and a group
        // whose values are *all* NULL yields `''` (an empty group still yields
        // NULL, which `COUNT(*)` distinguishes).
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("LISTAGG") => {
            listagg_expr(function)
        }
        // `COLLATION(expr)` reports the collation attached to a value. This
        // emulator only carries the binary default, so the answer is NULL.
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("COLLATION") => {
            Some(Expr::Value(Value::Null.into()))
        }
        // `EQUAL_NULL(a, b)` is NULL-safe equality.
        Expr::Function(function)
            if function.name.to_string().eq_ignore_ascii_case("EQUAL_NULL") =>
        {
            let args = plain_args(function)?;
            let [left, right] = <[Expr; 2]>::try_from(args).ok()?;
            Some(Expr::IsNotDistinctFrom(Box::new(left), Box::new(right)))
        }
        // `IFF(cond, a, b)` is Snowflake's ternary.
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("IFF") => {
            let args = plain_args(function)?;
            let [condition, then_value, else_value] = <[Expr; 3]>::try_from(args).ok()?;
            Some(case_expr(
                None,
                vec![(condition, then_value)],
                Some(else_value),
            ))
        }
        // `NVL2(x, a, b)` is "a when x is not null, else b".
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("NVL2") => {
            let args = plain_args(function)?;
            let [value, then_value, else_value] = <[Expr; 3]>::try_from(args).ok()?;
            let condition = Expr::IsNotNull(Box::new(value));
            Some(case_expr(
                None,
                vec![(condition, then_value)],
                Some(else_value),
            ))
        }
        // `IFNULL(x, y)` is two-argument COALESCE.
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("IFNULL") => {
            let args = plain_args(function)?;
            Some(function_expr("coalesce", args))
        }
        // `DECODE(expr, search1, result1, …, default)`.
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("DECODE") => {
            decode_expr(plain_args(function)?)
        }
        Expr::Function(function) => {
            let name = function.name.to_string().to_ascii_uppercase();
            let target = match name.as_str() {
                "SUBSTR" | "SUBSTRING" => StrFunction::Substr,
                "LEFT" => StrFunction::Left,
                "RIGHT" => StrFunction::Right,
                "INSERT" => StrFunction::Insert,
                "INITCAP" => StrFunction::Initcap,
                "CONCAT" => StrFunction::Concat,
                "ASCII" => StrFunction::Ascii,
                "UNICODE" => StrFunction::Unicode,
                "CHR" | "CHAR" => StrFunction::Chr,
                "SPACE" => StrFunction::Space,
                "REPEAT" => StrFunction::Repeat,
                // CHARINDEX is documented as an alias of POSITION, with the
                // same argument order.
                "POSITION" | "CHARINDEX" => StrFunction::Position,
                "RLIKE" | "REGEXP_LIKE" | "REGEXP" => StrFunction::Rlike,
                "REGEXP_COUNT" => StrFunction::RegexpCount,
                "REGEXP_INSTR" => StrFunction::RegexpInstr,
                "REGEXP_SUBSTR" => StrFunction::RegexpSubstr,
                "REGEXP_SUBSTR_ALL" | "REGEXP_EXTRACT_ALL" => StrFunction::RegexpSubstrAll,
                "REGEXP_REPLACE" => StrFunction::RegexpReplace,
                "SPLIT" => StrFunction::Split,
                "SPLIT_PART" => StrFunction::SplitPart,
                "STRTOK" => StrFunction::Strtok,
                "STRTOK_TO_ARRAY" => StrFunction::StrtokToArray,
                "ARRAY_TO_STRING" => StrFunction::ArrayToString,
                // `TO_CHAR` for TIMESTAMP_TZ is rewritten earlier by
                // `tz_rewrite`; everything else dispatches on the runtime type.
                "TO_CHAR" | "TO_VARCHAR" => StrFunction::ToChar,
                // Conversion functions live in `str_convert`.
                "TO_BOOLEAN"
                | "TRY_TO_BOOLEAN"
                | "TO_DATE"
                | "DATE"
                | "TRY_TO_DATE"
                | "TO_TIME"
                | "TIME"
                | "TRY_TO_TIME"
                | "TRY_TO_TIMESTAMP"
                | "TRY_TO_TIMESTAMP_LTZ"
                | "TRY_TO_TIMESTAMP_NTZ"
                | "TRY_TO_TIMESTAMP_TZ"
                | "FORMAT_STRING_TEMPLATE" => {
                    return convert_call(function, &name);
                }
                "TO_BINARY" => StrFunction::ToBinary,
                "TRY_TO_BINARY" => StrFunction::TryToBinary,
                // STARTSWITH/ENDSWITH are spelled with underscores upstream.
                "STARTSWITH" => {
                    let args = plain_args(function)?;
                    return Some(function_expr("starts_with", args));
                }
                "ENDSWITH" => {
                    let args = plain_args(function)?;
                    return Some(function_expr("ends_with", args));
                }
                _ => return codec_function(function, &name),
            };
            let args = plain_args(function)?;
            Some(function_expr(target.name(), args))
        }
        _ => None,
    }
}

/// Codec/digest functions live in [`super::str_codec`]; their names are mapped
/// there so this module never duplicates the table.
fn codec_function(
    function: &datafusion::sql::sqlparser::ast::Function,
    name: &str,
) -> Option<Expr> {
    use super::str_codec::CodecFunction;
    let target = match name {
        "BASE64_ENCODE" => CodecFunction::Base64Encode,
        "BASE64_DECODE_BINARY" => CodecFunction::Base64DecodeBinary,
        "BASE64_DECODE_STRING" => CodecFunction::Base64DecodeString,
        "TRY_BASE64_DECODE_BINARY" => CodecFunction::TryBase64DecodeBinary,
        "TRY_BASE64_DECODE_STRING" => CodecFunction::TryBase64DecodeString,
        "HEX_ENCODE" => CodecFunction::HexEncode,
        "HEX_DECODE_BINARY" => CodecFunction::HexDecodeBinary,
        "HEX_DECODE_STRING" => CodecFunction::HexDecodeString,
        "TRY_HEX_DECODE_BINARY" => CodecFunction::TryHexDecodeBinary,
        "TRY_HEX_DECODE_STRING" => CodecFunction::TryHexDecodeString,
        // MD5_HEX / SHA1_HEX / SHA2_HEX are documented aliases.
        "MD5" | "MD5_HEX" => CodecFunction::Md5,
        "MD5_BINARY" => CodecFunction::Md5Binary,
        "MD5_NUMBER_LOWER64" => CodecFunction::Md5NumberLower64,
        "MD5_NUMBER_UPPER64" => CodecFunction::Md5NumberUpper64,
        "SHA1" | "SHA1_HEX" => CodecFunction::Sha1,
        "SHA1_BINARY" => CodecFunction::Sha1Binary,
        "SHA2" | "SHA2_HEX" => CodecFunction::Sha2,
        "SHA2_BINARY" => CodecFunction::Sha2Binary,
        "COMPRESS" => CodecFunction::Compress,
        "DECOMPRESS_BINARY" => CodecFunction::DecompressBinary,
        "DECOMPRESS_STRING" => CodecFunction::DecompressString,
        "UUID_STRING" => CodecFunction::UuidString,
        "RANDSTR" => CodecFunction::RandStr,
        "HASH" => CodecFunction::Hash,
        // `HASH_AGG` is an aggregate, rewritten to the registered UDAF.
        "HASH_AGG" => return aggregate_call(function, name, "sf_codec_hash_agg"),
        _ => return misc_function(function, name),
    };
    let args = plain_args(function)?;
    Some(function_expr(target.name(), args))
}

/// Rename an aggregate call while keeping its argument list, `DISTINCT`, filter
/// and `ORDER BY` clauses.
fn aggregate_call(
    function: &datafusion::sql::sqlparser::ast::Function,
    _name: &str,
    target: &str,
) -> Option<Expr> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    Some(Expr::Function(datafusion::sql::sqlparser::ast::Function {
        name: ObjectName::from(vec![Ident::new(target)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(list.clone()),
        filter: function.filter.clone(),
        null_treatment: function.null_treatment,
        // Keep `OVER`: a windowed `HASH_AGG` must stay a window function.
        over: function.over.clone(),
        within_group: Vec::new(),
    }))
}

/// Conversion functions in [`super::str_convert`].
fn convert_call(function: &datafusion::sql::sqlparser::ast::Function, name: &str) -> Option<Expr> {
    use super::str_convert::ConvertFunction;
    let target = match name {
        "TO_BOOLEAN" => ConvertFunction::ToBoolean,
        "TRY_TO_BOOLEAN" => ConvertFunction::TryToBoolean,
        "TO_DATE" | "DATE" => ConvertFunction::ToDate,
        "TRY_TO_DATE" => ConvertFunction::TryToDate,
        "TO_TIME" | "TIME" => ConvertFunction::ToTime,
        "TRY_TO_TIME" => ConvertFunction::TryToTime,
        // The three `TRY_TO_TIMESTAMP_*` spellings share one parser.
        "TRY_TO_TIMESTAMP"
        | "TRY_TO_TIMESTAMP_LTZ"
        | "TRY_TO_TIMESTAMP_NTZ"
        | "TRY_TO_TIMESTAMP_TZ" => ConvertFunction::TryToTimestamp,
        "FORMAT_STRING_TEMPLATE" => ConvertFunction::FormatTemplate,
        _ => return None,
    };
    let args = plain_args(function)?;
    Some(function_expr(target.name(), args))
}

/// Similarity, phonetic and URL/IP parsers live in [`super::str_misc`].
fn misc_function(function: &datafusion::sql::sqlparser::ast::Function, name: &str) -> Option<Expr> {
    use super::str_misc::MiscFunction;
    let target = match name {
        "EDITDISTANCE" => MiscFunction::EditDistance,
        "JAROWINKLER_SIMILARITY" => MiscFunction::JaroWinkler,
        "RTRIMMED_LENGTH" => MiscFunction::RtrimmedLength,
        "SOUNDEX" => MiscFunction::Soundex,
        "SOUNDEX_P123" => MiscFunction::SoundexP123,
        "PARSE_URL" => MiscFunction::ParseUrl,
        "PARSE_IP" => MiscFunction::ParseIp,
        _ => return None,
    };
    let args = plain_args(function)?;
    Some(function_expr(target.name(), args))
}

/// Pull the positional arguments out of a plain function call.
///
/// Returns `None` for calls that use Snowflake-only argument syntax this layer
/// does not model (`*`, named arguments, `DISTINCT`), leaving them to fail
/// loudly at planning time instead of being silently rebuilt without an
/// argument.
fn plain_args(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<Expr>> {
    use datafusion::sql::sqlparser::ast::FunctionArguments;
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}

/// Build the call for a `LIKE`/`ILIKE` node, expanding `LIKE ANY (…)`.
///
/// `functions/like_any`: the `ANY` form matches if any pattern matches, and
/// accepts either a list or a single-row subquery. A subquery cannot be
/// expanded into an `OR` at rewrite time, so it is left to the planner to
/// reject rather than silently dropping the predicate.
fn predicate_expr(
    function: StrFunction,
    negated: bool,
    any: bool,
    expr: &Expr,
    pattern: &Expr,
    escape_char: &Option<ValueWithSpan>,
) -> Option<Expr> {
    let escape = escape_char
        .as_ref()
        .map(|escape| Expr::Value(escape.clone()));
    // `LIKE ALL (…)` parses as `pattern = ALL(…)`, `LIKE ANY (…)` as
    // `pattern = Tuple(…)` with `any = true`; both expand to a boolean chain.
    let all = like_all_patterns(pattern);
    if any || all.is_some() {
        let is_all = all.is_some();
        let patterns = match (all, pattern) {
            (Some(patterns), _) => patterns,
            (None, Expr::Tuple(patterns)) => patterns.clone(),
            // The subquery form cannot be expanded here; let the planner reject
            // it rather than silently dropping the predicate.
            (None, _) => return None,
        };
        let mut calls = patterns.into_iter().map(|pattern| {
            let mut args = vec![expr.clone(), pattern];
            if let Some(escape) = &escape {
                args.push(escape.clone());
            }
            function_expr(function.name(), args)
        });
        let first = calls.next()?;
        let operator = if is_all {
            BinaryOperator::And
        } else {
            BinaryOperator::Or
        };
        // `Expr::Nested` renders as `(…)`, and it has to: the chain is
        // substituted into whatever position the original predicate occupied,
        // and rendering to text without parentheses would change precedence
        // (`a LIKE ANY (…) AND b` must stay `(p1 OR p2) AND b`).
        let chain = Expr::Nested(Box::new(calls.fold(first, |left, right| Expr::BinaryOp {
            left: Box::new(left),
            op: operator.clone(),
            right: Box::new(right),
        })));
        return Some(negate(negated, chain));
    }
    let mut args = vec![expr.clone(), pattern.clone()];
    if let Some(escape) = escape {
        args.push(escape);
    }
    Some(negate(negated, function_expr(function.name(), args)))
}

/// The patterns of a `LIKE ALL (…)` / `ILIKE ALL (…)` call, which sqlparser
/// parses as an ordinary function named `ALL` whose arguments are the patterns.
/// `LIKE ANY (…)`, by contrast, arrives as a `Tuple` with `any = true`.
fn like_all_patterns(pattern: &Expr) -> Option<Vec<Expr>> {
    let Expr::Function(function) = pattern else {
        return None;
    };
    if !function.name.to_string().eq_ignore_ascii_case("ALL") {
        return None;
    }
    let datafusion::sql::sqlparser::ast::FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|argument| match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Tuple(items))) => Some(items.clone()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
        .map(|tuples| tuples.into_iter().flatten().collect())
        .or_else(|| {
            list.args
                .iter()
                .map(|argument| match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        })
}

/// `COLLATE`: `en-cs`/`utf8` are the binary comparisons this emulator already
/// performs, so they are no-ops; every other spec would change comparison
/// results and is rejected instead of being ignored.
fn collate_expr(expr: &Expr, collation: &ObjectName) -> Option<Expr> {
    let spec = collation
        .to_string()
        .trim_matches('\'')
        .to_ascii_lowercase();
    match spec.as_str() {
        "en-cs" | "utf8" | "binary" | "" => Some(expr.clone()),
        // Raised at evaluation time with a clear message instead of leaving a
        // `Collate` node for the planner to reject.
        _ => Some(function_expr(
            StrFunction::CollateUnsupported.name(),
            vec![
                expr.clone(),
                Expr::Value(Value::SingleQuotedString(spec).into()),
            ],
        )),
    }
}

/// `LISTAGG` as `string_agg`, keeping Snowflake's delimiter default and its
/// all-NULL rule.
fn listagg_expr(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Expr> {
    use datafusion::sql::sqlparser::ast::{
        FunctionArgumentClause, FunctionArgumentList, FunctionArguments,
    };
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if !list.clauses.is_empty() {
        return None;
    }
    let mut args = plain_args(function)?;
    if args.is_empty() || args.len() > 2 {
        return None;
    }
    // Default delimiter is '' (not string_agg's required argument).
    if args.len() == 1 {
        args.push(Expr::Value(Value::SingleQuotedString(String::new()).into()));
    }
    let value = args[0].clone();
    let mut clauses = Vec::new();
    if !function.within_group.is_empty() {
        clauses.push(FunctionArgumentClause::OrderBy(
            function.within_group.clone(),
        ));
    }
    let aggregate = Expr::Function(datafusion::sql::sqlparser::ast::Function {
        name: ObjectName::from(vec![Ident::new("string_agg")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: list.duplicate_treatment,
            args: args
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
            clauses,
        }),
        filter: function.filter.clone(),
        null_treatment: function.null_treatment,
        // Dropping `OVER` would turn a windowed aggregate into a plain one.
        over: function.over.clone(),
        within_group: Vec::new(),
    });
    if function.over.is_some() {
        // A windowed LISTAGG keeps the aggregate's own frame; the row-count
        // wrapper below is an aggregate and cannot appear beside a window.
        return Some(aggregate);
    }
    let grouping_marker = function_expr("count", vec![Expr::Value(Value::Null.into())]);
    let rows = function_expr("count", vec![Expr::Value(Value::Null.into())]);
    let coalesced = function_expr(
        "coalesce",
        vec![
            aggregate,
            Expr::Value(Value::SingleQuotedString(String::new()).into()),
        ],
    );
    // `COUNT(NULL)` is always 0; use `COUNT(*)`-style `COUNT(1)` for the row test.
    let _ = grouping_marker;
    let row_count = function_expr(
        "count",
        vec![Expr::Value(Value::Number("1".to_string(), false).into())],
    );
    let _ = rows;
    let _ = value;
    Some(case_expr(
        None,
        vec![(greater_than_zero(&row_count), coalesced)],
        Some(Expr::Value(Value::Null.into())),
    ))
}

/// `expr > 0` for a numeric expression.
fn greater_than_zero(expr: &Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(expr.clone()),
        op: BinaryOperator::Gt,
        right: Box::new(Expr::Value(Value::Number("0".to_string(), false).into())),
    }
}

/// Build a `CASE` expression; `operand` makes it a simple (`CASE x WHEN …`) form.
fn case_expr(operand: Option<Expr>, arms: Vec<(Expr, Expr)>, else_result: Option<Expr>) -> Expr {
    use datafusion::sql::sqlparser::ast::CaseWhen;
    use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: operand.map(Box::new),
        conditions: arms
            .into_iter()
            .map(|(condition, result)| CaseWhen { condition, result })
            .collect(),
        else_result: else_result.map(Box::new),
    }
}

/// `DECODE(expr, search1, result1, …, default)` as a simple `CASE`.
///
/// Snowflake matches with `IS NOT DISTINCT FROM` semantics (NULL matches NULL),
/// which a plain `CASE expr WHEN …` does not provide, so the operand is compared
/// explicitly.
fn decode_expr(args: Vec<Expr>) -> Option<Expr> {
    if args.len() < 3 {
        return None;
    }
    let mut args = args.into_iter();
    let operand = args.next()?;
    let mut pairs = Vec::new();
    let mut rest: Vec<Expr> = args.collect();
    let default = if rest.len() % 2 == 1 {
        rest.pop()
    } else {
        None
    };
    for pair in rest.chunks(2) {
        let condition =
            Expr::IsNotDistinctFrom(Box::new(operand.clone()), Box::new(pair[0].clone()));
        pairs.push((condition, pair[1].clone()));
    }
    Some(case_expr(None, pairs, default))
}

/// `NOT <expr>` when `negated`, otherwise the expression unchanged.
fn negate(negated: bool, expr: Expr) -> Expr {
    if !negated {
        return expr;
    }
    // `Display` prints `NOT <expr>` without parentheses, so a composite operand
    // has to carry its own to keep `NOT (a OR b)` from rendering as
    // `NOT a OR b`.
    let expr = match expr {
        Expr::Nested(_) => expr,
        composite @ Expr::BinaryOp { .. } => Expr::Nested(Box::new(composite)),
        other => other,
    };
    Expr::UnaryOp {
        op: datafusion::sql::sqlparser::ast::UnaryOperator::Not,
        expr: Box::new(expr),
    }
}

fn int_literal(value: i64) -> Expr {
    Expr::Value(Value::Number(value.to_string(), false).into())
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn rewrite(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        for statement in &mut statements {
            rewrite_statement(statement);
        }
        statements
            .iter()
            .map(|statement| statement.to_string())
            .collect::<Vec<_>>()
            .join("; ")
    }

    #[test]
    fn concat_operator_becomes_a_null_poisoning_call() {
        assert_eq!(
            rewrite("SELECT a || b FROM t"),
            "SELECT sf_str_concat(a, b) AS \"a || b\" FROM t"
        );
    }

    #[test]
    fn concat_chains_are_left_associated() {
        assert_eq!(
            rewrite("SELECT a || b || c FROM t"),
            "SELECT sf_str_concat(sf_str_concat(a, b), c) AS \"a || b || c\" FROM t"
        );
    }

    #[test]
    fn substr_is_rewritten_from_the_dedicated_ast_node() {
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 2, 3) FROM t"),
            "SELECT sf_str_substr(a, 2, 3) AS \"SUBSTR(a, 2, 3)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT SUBSTRING(a FROM 2 FOR 3) FROM t"),
            "SELECT sf_str_substr(a, 2, 3) AS \"SUBSTRING(a FROM 2 FOR 3)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT SUBSTR(a) FROM t"),
            "SELECT sf_str_substr(a, 1) AS \"SUBSTR(a)\" FROM t"
        );
    }

    #[test]
    fn plain_functions_only_change_their_name() {
        assert_eq!(
            rewrite("SELECT LEFT(a, 2), RIGHT(a, 2), INSERT(a, 1, 2, 'x') FROM t"),
            "SELECT sf_str_left(a, 2) AS \"LEFT(a, 2)\", sf_str_right(a, 2) AS \"RIGHT(a, 2)\", \
             sf_str_insert(a, 1, 2, 'x') AS \"INSERT(a, 1, 2, 'x')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT CONCAT(a, b), INITCAP(a), ASCII(a), UNICODE(a) FROM t"),
            "SELECT sf_str_concat(a, b) AS \"CONCAT(a, b)\", sf_str_initcap(a) AS \"INITCAP(a)\", \
             sf_str_ascii(a) AS \"ASCII(a)\", sf_str_unicode(a) AS \"UNICODE(a)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT CHAR(65), CHR(65), SPACE(3) FROM t"),
            "SELECT sf_str_chr(65) AS \"CHAR(65)\", sf_str_chr(65) AS \"CHR(65)\", \
             sf_str_space(3) AS \"SPACE(3)\" FROM t"
        );
    }

    #[test]
    fn rewritten_projections_keep_the_name_the_user_wrote() {
        // Snowflake names an unaliased column after its SQL text. The rewrite
        // must not leak `sf_str_*` or DataFusion's typed literal rendering.
        assert_eq!(
            rewrite("SELECT SUBSTR('abcdef', 1, 2) FROM t"),
            "SELECT sf_str_substr('abcdef', 1, 2) AS \"SUBSTR('abcdef', 1, 2)\" FROM t"
        );
        // An explicit alias always wins.
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 1, 2) AS s FROM t"),
            "SELECT sf_str_substr(a, 1, 2) AS s FROM t"
        );
    }

    #[test]
    fn casts_and_columns_inside_projections_still_rewrite() {
        assert_eq!(
            rewrite("SELECT CAST(a || b AS VARCHAR) FROM t"),
            "SELECT CAST(sf_str_concat(a, b) AS VARCHAR) AS \"CAST(a || b AS VARCHAR)\" FROM t"
        );
    }

    #[test]
    fn unrelated_functions_and_already_rewritten_calls_are_left_alone() {
        assert_eq!(
            rewrite("SELECT UPPER(a), LENGTH(a), sf_str_concat(a, b) FROM t"),
            "SELECT UPPER(a), LENGTH(a), sf_str_concat(a, b) FROM t"
        );
    }

    #[test]
    fn nested_calls_are_rewritten_bottom_up() {
        assert_eq!(
            rewrite("SELECT SUBSTR(INITCAP(a || b), 1, 3) FROM t"),
            "SELECT sf_str_substr(sf_str_initcap(sf_str_concat(a, b)), 1, 3) \
             AS \"SUBSTR(INITCAP(a || b), 1, 3)\" FROM t"
        );
    }

    #[test]
    fn predicates_and_group_keys_are_rewritten_without_aliasing() {
        // Only projection items get an alias; predicates and grouping keys are
        // plain expressions.
        assert_eq!(
            rewrite("SELECT a FROM t WHERE SUBSTR(a, 1, 1) = 'x' GROUP BY SUBSTR(a, 1, 1)"),
            "SELECT a FROM t WHERE sf_str_substr(a, 1, 1) = 'x' GROUP BY sf_str_substr(a, 1, 1)"
        );
        assert_eq!(
            rewrite("SELECT 1 FROM t ORDER BY LEFT(a, 2)"),
            "SELECT 1 FROM t ORDER BY sf_str_left(a, 2)"
        );
    }

    #[test]
    fn set_operation_branches_keep_their_names() {
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 1, 2) FROM t UNION ALL SELECT SUBSTR(b, 1, 2) FROM t"),
            "SELECT sf_str_substr(a, 1, 2) AS \"SUBSTR(a, 1, 2)\" FROM t UNION ALL \
             SELECT sf_str_substr(b, 1, 2) AS \"SUBSTR(b, 1, 2)\" FROM t"
        );
    }

    #[test]
    fn nested_queries_do_not_consume_each_others_names() {
        assert_eq!(
            rewrite("SELECT SUBSTR(a, 1, 1) FROM (SELECT SUBSTR(b, 2, 2) AS b FROM t)"),
            "SELECT sf_str_substr(a, 1, 1) AS \"SUBSTR(a, 1, 1)\" FROM \
             (SELECT sf_str_substr(b, 2, 2) AS b FROM t)"
        );
    }

    #[test]
    fn wildcard_and_named_arguments_are_not_rebuilt() {
        // `INSERT` here is the DDL keyword path, not the function; and `*` must
        // never be flattened into an argument list.
        assert_eq!(rewrite("SELECT COUNT(*) FROM t"), "SELECT COUNT(*) FROM t");
    }

    #[test]
    fn like_and_ilike_become_function_calls() {
        assert_eq!(
            rewrite("SELECT a LIKE 'x%' FROM t"),
            "SELECT sf_str_like(a, 'x%') AS \"a LIKE 'x%'\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT a NOT ILIKE 'x' ESCAPE '!' FROM t"),
            "SELECT NOT sf_str_ilike(a, 'x', '!') AS \"a NOT ILIKE 'x' ESCAPE '!'\" FROM t"
        );
    }

    #[test]
    fn like_any_and_like_all_expand_to_boolean_chains() {
        assert_eq!(
            rewrite("SELECT a LIKE ANY ('x%','y%') FROM t"),
            "SELECT (sf_str_like(a, 'x%') OR sf_str_like(a, 'y%')) AS \"a LIKE ANY ('x%', 'y%')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT a LIKE ALL ('x%','y%') FROM t"),
            "SELECT (sf_str_like(a, 'x%') AND sf_str_like(a, 'y%')) AS \"a LIKE ALL('x%', 'y%')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT a NOT LIKE ANY ('x%','y%') FROM t"),
            "SELECT NOT (sf_str_like(a, 'x%') OR sf_str_like(a, 'y%')) AS \"a NOT LIKE ANY ('x%', 'y%')\" FROM t"
        );
    }

    #[test]
    fn an_expanded_chain_keeps_its_precedence() {
        // `AND` binds tighter than the `OR` a LIKE ANY expands to, so without
        // parentheses the rendered SQL would mean something else.
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE a LIKE ANY ('x%','y%') AND b = 1"),
            "SELECT 1 FROM t WHERE (sf_str_like(a, 'x%') OR sf_str_like(a, 'y%')) AND b = 1"
        );
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE NOT (a LIKE ALL ('x%','y%') OR b = 1)"),
            "SELECT 1 FROM t WHERE NOT ((sf_str_like(a, 'x%') AND sf_str_like(a, 'y%')) OR b = 1)"
        );
    }

    #[test]
    fn rlike_and_regexp_share_one_implementation() {
        assert_eq!(
            rewrite("SELECT a RLIKE 'b', a NOT REGEXP 'c' FROM t"),
            "SELECT sf_str_rlike(a, 'b') AS \"a RLIKE 'b'\", NOT sf_str_rlike(a, 'c') AS \"a NOT REGEXP 'c'\" FROM t"
        );
    }

    #[test]
    fn position_forms_normalise_to_one_argument_order() {
        // `POSITION(x IN y)` puts the needle in `expr` and the haystack in `in`.
        assert_eq!(
            rewrite("SELECT POSITION('b' IN a) FROM t"),
            "SELECT sf_str_position('b', a) AS \"POSITION('b' IN a)\" FROM t"
        );
        // CHARINDEX is an alias with the same order.
        assert_eq!(
            rewrite("SELECT CHARINDEX('b', a), POSITION('b', a, 2) FROM t"),
            "SELECT sf_str_position('b', a) AS \"CHARINDEX('b', a)\", sf_str_position('b', a, 2) AS \"POSITION('b', a, 2)\" FROM t"
        );
    }

    #[test]
    fn regexp_functions_are_renamed_with_their_arity_intact() {
        assert_eq!(
            rewrite("SELECT REGEXP_REPLACE(a, 'x', 'y', 1, 0, 'i') FROM t"),
            "SELECT sf_str_regexp_replace(a, 'x', 'y', 1, 0, 'i') AS \"REGEXP_REPLACE(a, 'x', 'y', 1, 0, 'i')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT REGEXP_EXTRACT_ALL(a, 'x') FROM t"),
            "SELECT sf_str_regexp_substr_all(a, 'x') AS \"REGEXP_EXTRACT_ALL(a, 'x')\" FROM t"
        );
    }

    #[test]
    fn conditional_functions_become_case_expressions() {
        assert_eq!(
            rewrite("SELECT IFF(a > 1, 'x', 'y') FROM t"),
            "SELECT CASE WHEN a > 1 THEN 'x' ELSE 'y' END AS \"IFF(a > 1, 'x', 'y')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT NVL2(a, 'x', 'y') FROM t"),
            "SELECT CASE WHEN a IS NOT NULL THEN 'x' ELSE 'y' END AS \"NVL2(a, 'x', 'y')\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT IFNULL(a, 'x') FROM t"),
            "SELECT coalesce(a, 'x') AS \"IFNULL(a, 'x')\" FROM t"
        );
        // DECODE matches NULL against NULL, which needs IS NOT DISTINCT FROM.
        assert_eq!(
            rewrite("SELECT DECODE(a, 1, 'one', 'other') FROM t"),
            "SELECT CASE WHEN a IS NOT DISTINCT FROM 1 THEN 'one' ELSE 'other' END \
             AS \"DECODE(a, 1, 'one', 'other')\" FROM t"
        );
    }

    #[test]
    fn equal_null_becomes_a_null_safe_comparison() {
        assert_eq!(
            rewrite("SELECT 1 FROM t WHERE EQUAL_NULL(a, b)"),
            "SELECT 1 FROM t WHERE a IS NOT DISTINCT FROM b"
        );
    }

    #[test]
    fn to_char_and_to_binary_are_dispatched() {
        assert_eq!(
            rewrite("SELECT TO_CHAR(a), TO_VARCHAR(a) FROM t"),
            "SELECT sf_str_to_char(a) AS \"TO_CHAR(a)\", sf_str_to_char(a) AS \"TO_VARCHAR(a)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT TO_BINARY(a, 'BASE64'), TRY_TO_BINARY(a) FROM t"),
            "SELECT sf_str_to_binary(a, 'BASE64') AS \"TO_BINARY(a, 'BASE64')\", \
             sf_str_try_to_binary(a) AS \"TRY_TO_BINARY(a)\" FROM t"
        );
    }

    #[test]
    fn listagg_defaults_its_delimiter_and_preserves_the_all_null_rule() {
        // No delimiter: Snowflake concatenates with ''.
        let sql = rewrite("SELECT LISTAGG(v) FROM t");
        assert!(sql.contains("string_agg(v, '')"), "{sql}");
        // An empty group is NULL, an all-NULL group is ''.
        assert!(
            sql.to_ascii_lowercase()
                .starts_with("select case when count(1) > 0"),
            "{sql}"
        );
        assert!(sql.contains("ELSE NULL END"), "{sql}");
        assert_eq!(
            rewrite("SELECT LISTAGG(v, '-') FROM t"),
            "SELECT CASE WHEN count(1) > 0 THEN coalesce(string_agg(v, '-'), '') ELSE NULL END \
             AS \"LISTAGG(v, '-')\" FROM t"
        );
    }

    #[test]
    fn listagg_within_group_becomes_the_aggregate_order_by() {
        assert_eq!(
            rewrite("SELECT LISTAGG(v, '-') WITHIN GROUP (ORDER BY v DESC) FROM t"),
            "SELECT CASE WHEN count(1) > 0 THEN \
             coalesce(string_agg(v, '-' ORDER BY v DESC), '') ELSE NULL END \
             AS \"LISTAGG(v, '-') WITHIN GROUP (ORDER BY v DESC)\" FROM t"
        );
    }

    #[test]
    fn a_windowed_listagg_keeps_its_over_clause() {
        // The row-count wrapper is an aggregate and cannot coexist with a window,
        // so a windowed LISTAGG is emitted as the plain aggregate.
        let sql = rewrite("SELECT LISTAGG(v, ',') OVER (PARTITION BY g) FROM t");
        assert_eq!(
            sql,
            "SELECT string_agg(v, ',') OVER (PARTITION BY g) AS \"LISTAGG(v, ',') OVER (PARTITION BY g)\" FROM t"
        );
        assert!(!sql.contains("COUNT"), "{sql}");
    }

    #[test]
    fn a_windowed_hash_agg_keeps_its_over_clause() {
        let sql = rewrite("SELECT HASH_AGG(v) OVER (PARTITION BY g) FROM t");
        assert!(sql.contains("OVER (PARTITION BY g)"), "{sql}");
        assert!(sql.contains("sf_codec_hash_agg(v)"), "{sql}");
    }

    #[test]
    fn hash_agg_is_renamed_to_its_udaf() {
        assert_eq!(
            rewrite("SELECT HASH_AGG(v) FROM t"),
            "SELECT sf_codec_hash_agg(v) AS \"HASH_AGG(v)\" FROM t"
        );
    }

    #[test]
    fn collation_is_a_no_op_only_for_binary_specs() {
        // The binary defaults are what this emulator already does.
        assert_eq!(
            rewrite("SELECT a COLLATE 'utf8' FROM t"),
            "SELECT a AS \"a COLLATE 'utf8'\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT a COLLATE 'en-cs' FROM t"),
            "SELECT a AS \"a COLLATE 'en-cs'\" FROM t"
        );
        // Anything else fails at evaluation with a clear message.
        assert_eq!(
            rewrite("SELECT a COLLATE 'en-ci' FROM t"),
            "SELECT sf_str_collate_unsupported(a, 'en-ci') AS \"a COLLATE 'en-ci'\" FROM t"
        );
        // COLLATION reports nothing because only the binary default is carried.
        assert_eq!(
            rewrite("SELECT COLLATION(a) FROM t"),
            "SELECT NULL AS \"COLLATION(a)\" FROM t"
        );
    }
}
