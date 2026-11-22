//! `FILTER`, `TRANSFORM` and `REDUCE`: compile the lambda body once per call, then
//! evaluate it per element.
//!
//! `sqlparser` parses the lambda form (`x -> x * 2` becomes
//! `Expr::Lambda { params, body }`), but the planner cannot evaluate a body whose
//! free variable is an array element rather than a column. So the statement text is
//! rewritten, before it is parsed, into a call to a scalar function carrying the
//! body; that function evaluates the body once per element in Rust.
//!
//! **Element typing.** This emulator stores arrays as canonical JSON text, so the
//! element type is inferred from the JSON values: all integral numbers give the
//! parameter `NUMBER(38,0)`, any fraction gives `FLOAT`, all strings give `VARCHAR`,
//! and anything else (objects, arrays, booleans, a mixed array) gives the element
//! `VARIANT` semantics the rest of the engine uses - where arithmetic needs an
//! explicit cast. The body is compiled for each of those argument shapes at rewrite
//! time, and the first row picks the one its values need.
//!
//! `REDUCE` is a left fold with the documented NULL rules: a NULL array, a NULL
//! `init`, or a body that evaluates to NULL anywhere makes the whole result NULL.

use std::any::Any;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{DFSchema, Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, Expr as LogicalExpr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::common::tree_node::TreeNode;

use crate::engine::session::Session;
use crate::error::EmulatorError;

/// Which higher-order function a call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    Filter,
    Transform,
    Reduce,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Filter => "FILTER",
            Self::Transform => "TRANSFORM",
            Self::Reduce => "REDUCE",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "FILTER" => Some(Self::Filter),
            "TRANSFORM" => Some(Self::Transform),
            "REDUCE" => Some(Self::Reduce),
            _ => None,
        }
    }
}

/// The argument shapes a body is compiled for: the accumulator's type (REDUCE) and
/// the element's type.
type Shape = (Option<DataType>, DataType);

/// One registered call: the body, its parameter names and the per-shape plans.
#[derive(Debug)]
struct LambdaUdf {
    name: String,
    kind: Kind,
    params: Vec<String>,
    body: String,
    shapes: HashMap<Shape, Arc<dyn PhysicalExpr>>,
    /// Why the other shapes failed, when every shape failed.
    plan_error: Option<String>,
}

impl PartialEq for LambdaUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for LambdaUdf {}

impl Hash for LambdaUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for LambdaUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        static VARIADIC: std::sync::OnceLock<Signature> = std::sync::OnceLock::new();
        // Volatile, not immutable: DataFusion const-folds an immutable function
        // against a zero-column batch, and a lambda over a constant array then has
        // no column to answer with ("must either specify a row count or at least one
        // column"). Evaluating per row sidesteps that edge entirely.
        VARIADIC.get_or_init(|| Signature::variadic_any(Volatility::Volatile))
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        // Arrays are canonical JSON text in this emulator, and so is the result:
        // the rows chain into `ARRAY_SIZE`, `FLATTEN` and the other array functions.
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        // A scalar argument is one value; an array argument carries its own length.
        let scalar = matches!(args.args.first(), Some(ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arguments = args
            .args
            .iter()
            .map(|value| value.clone().into_array(rows))
            .collect::<DfResult<Vec<ArrayRef>>>()?;
        let value = self.evaluate(&arguments, rows)?;
        Ok(match (scalar, value) {
            (true, ColumnarValue::Array(array)) => {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
            }
            (_, value) => value,
        })
    }
}

impl LambdaUdf {
    fn evaluate(&self, arguments: &[ArrayRef], rows: usize) -> DfResult<ColumnarValue> {
        let array = arguments[0].clone();
        if rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(StringArray::from(
                Vec::<Option<String>>::new(),
            ))));
        }
        if matches!(array.data_type(), DataType::Null) || array.len() < rows {
            return Ok(ColumnarValue::Array(Arc::new(StringArray::from(vec![
                None::<String>;
                rows
            ]))));
        }
        let text = array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Plan(format!(
                    "{} expects an array, found {}",
                    self.kind.name(),
                    array.data_type()
                ))
            })?;
        let init = arguments.get(1).cloned();
        let mut out: Vec<Option<String>> = Vec::with_capacity(rows);
        for row in 0..rows {
            if text.is_null(row) {
                out.push(None);
                continue;
            }
            let elements = parse_elements(text.value(row)).map_err(|error| {
                datafusion::error::DataFusionError::Plan(format!(
                    "{}: {error}",
                    self.kind.name()
                ))
            })?;
            let shape: Shape = match self.kind {
                Kind::Reduce => {
                    let init = init.as_ref().ok_or_else(|| {
                        datafusion::error::DataFusionError::Plan(
                            "REDUCE requires an initial value".to_string(),
                        )
                    })?;
                    let accumulator = ScalarValue::try_from_array(init, row)?;
                    if accumulator.is_null() {
                        out.push(None);
                        continue;
                    }
                    (Some(accumulator.data_type().clone()), infer(&elements))
                }
                _ => (None, infer(&elements)),
            };
            let elements = typed_elements(&elements, &shape.1);
            let _ = &elements;
            let compiled = self.shapes.get(&shape).ok_or_else(|| {
                datafusion::error::DataFusionError::Plan(format!(
                    "{} has no plan for element type {}{}",
                    self.kind.name(),
                    shape.1,
                    self.plan_error
                        .as_ref()
                        .map(|error| format!(" ({error})"))
                        .unwrap_or_default()
                ))
            })?;
            let value = match self.kind {
                Kind::Transform => {
                    let mut values = Vec::with_capacity(elements.len());
                    for element in &elements {
                        values.push(self.evaluate_row(compiled, &shape, std::slice::from_ref(&element.scalar))?);
                    }
                    Some(json_array(&values, shape.1 == DataType::Utf8))
                }
                Kind::Filter => {
                    let mut kept: Vec<String> = Vec::new();
                    for element in &elements {
                        let verdict =
                            self.evaluate_row(compiled, &shape, std::slice::from_ref(&element.scalar))?;
                        // "If the filter condition evaluates to NULL, the corresponding
                        // array element is filtered out."
                        if truthy(&verdict)? {
                            kept.push(element.json.clone());
                        }
                    }
                    Some(format!("[{}]", kept.join(",")))
                }
                Kind::Reduce => {
                    let init = init.as_ref().expect("checked above");
                    let mut accumulator = ScalarValue::try_from_array(init, row)?;
                    for element in &elements {
                        accumulator = self.evaluate_row(
                            compiled,
                            &shape,
                            &[accumulator, element.scalar.clone()],
                        )?;
                        if accumulator.is_null() {
                            break;
                        }
                    }
                    scalar_text(&accumulator)
                }
            };
            out.push(value);
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }

    fn evaluate_row(
        &self,
        compiled: &Arc<dyn PhysicalExpr>,
        shape: &Shape,
        values: &[ScalarValue],
    ) -> DfResult<ScalarValue> {
        let columns = values
            .iter()
            .map(|value| value.to_array_of_size(1))
            .collect::<DfResult<Vec<ArrayRef>>>()?;
        let types = param_types(shape);
        let fields = self
            .params
            .iter()
            .zip(types.iter())
            .map(|(name, data_type)| Field::new(name, data_type.clone(), true))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        let evaluated = compiled.evaluate(&batch)?;
        let array = evaluated.into_array(1)?;
        ScalarValue::try_from_array(&array, 0)
    }
}

/// The parameter types a shape compiles to, in lambda-parameter order.
fn param_types(shape: &Shape) -> Vec<DataType> {
    match shape.0 {
        Some(ref accumulator) => vec![accumulator.clone(), shape.1.clone()],
        None => vec![shape.1.clone()],
    }
}

/// One array element: its JSON text (for output) and the scalar the body sees.
#[derive(Debug, Clone)]
struct Element {
    scalar: ScalarValue,
    json: String,
}

/// Parse a JSON array into elements, keeping each one's canonical text.
fn parse_elements(text: &str) -> Result<Vec<Element>, String> {
    let parsed: serde_json::Value =
        serde_json::from_str(text).map_err(|error| format!("array text is not JSON: {error}"))?;
    let serde_json::Value::Array(items) = parsed else {
        return Err("array text is not a JSON array".to_string());
    };
    Ok(items
        .into_iter()
        .map(|item| Element {
            scalar: ScalarValue::Utf8(Some(item.to_string())),
            json: item.to_string(),
        })
        .collect())
}

/// The element type the values need: integral numbers, floats, strings, or variant.
fn infer(elements: &[Element]) -> DataType {
    let mut integral = true;
    let mut any = false;
    let mut fraction = false;
    let mut strings = true;
    for element in elements {
        any = true;
        match element.scalar {
            ScalarValue::Utf8(Some(ref text)) => {
                if serde_json::from_str::<f64>(text).is_ok() {
                    strings = false;
                    if text.contains('.') || text.contains('e') || text.contains('E') {
                        fraction = true;
                        integral = false;
                    }
                } else {
                    integral = false;
                    fraction = false;
                    // A JSON string value arrives quoted.
                    if !text.starts_with('"') {
                        strings = false;
                    }
                }
            }
            _ => {
                integral = false;
                strings = false;
            }
        }
    }
    if !any {
        return DataType::Int64;
    }
    if integral {
        return DataType::Int64;
    }
    if fraction && strings == false && is_all_numeric(elements) {
        return DataType::Float64;
    }
    if strings {
        return DataType::Utf8;
    }
    // Objects, arrays, booleans and mixed arrays keep VARIANT semantics. The shape
    // key needs to differ from VARCHAR even though both are SQL VARCHAR, because
    // the *values* differ: a VARCHAR parameter receives the unquoted string, a
    // VARIANT one the element's JSON text.
    DataType::LargeUtf8
}

fn is_all_numeric(elements: &[Element]) -> bool {
    elements.iter().all(|element| match &element.scalar {
        ScalarValue::Utf8(Some(text)) => serde_json::from_str::<f64>(text).is_ok(),
        _ => false,
    })
}

/// The element scalars a shape's body expects.
fn typed_elements(elements: &[Element], element_type: &DataType) -> Vec<Element> {
    elements
        .iter()
        .map(|element| Element {
            scalar: typed_scalar(element, element_type),
            json: element.json.clone(),
        })
        .collect()
}

/// The element's value as the shape's type: a JSON number becomes `Int64`/`Float64`,
/// a JSON string becomes the plain string for `VARCHAR`, and anything else keeps its
/// JSON text (VARIANT semantics).
fn typed_scalar(element: &Element, element_type: &DataType) -> ScalarValue {
    let text = &element.json;
    match element_type {
        DataType::Int64 => serde_json::from_str::<i64>(text)
            .map(|value| ScalarValue::Int64(Some(value)))
            .unwrap_or_else(|_| ScalarValue::Int64(None)),
        DataType::Float64 => serde_json::from_str::<f64>(text)
            .map(|value| ScalarValue::Float64(Some(value)))
            .unwrap_or_else(|_| ScalarValue::Float64(None)),
        DataType::Utf8 => ScalarValue::Utf8(Some(
            serde_json::from_str::<String>(text).unwrap_or_else(|_| text.clone()),
        )),
        _ => ScalarValue::Utf8(Some(text.clone())),
    }
}

/// Each element's canonical JSON text, quoted again when the result is VARCHAR.
fn json_of(elements: &[Element], element_type: &DataType) -> Vec<String> {
    elements
        .iter()
        .map(|element| {
            if element_type == &DataType::Utf8 {
                json_value(&element.json, true)
            } else {
                element.json.clone()
            }
        })
        .collect()
}

/// `text` as a JSON value: quoted when it is a plain string.
fn json_value(text: &str, is_string: bool) -> String {
    if is_string {
        serde_json::to_string(text).unwrap_or_else(|_| format!("\"{text}\""))
    } else {
        text.to_string()
    }
}

/// A JSON array holding each value's canonical text.
fn json_array(values: &[ScalarValue], encode_strings: bool) -> String {
    let items = values
        .iter()
        .map(|value| match scalar_text(value) {
            Some(text) => json_value(&text, encode_strings),
            None => "null".to_string(),
        })
        .collect::<Vec<_>>();
    format!("[{}]", items.join(","))
}

fn scalar_text(value: &ScalarValue) -> Option<String> {
    if value.is_null() {
        return None;
    }
    match value {
        ScalarValue::Utf8(Some(text)) => Some(text.clone()),
        other => Some(other.to_string()),
    }
}

fn truthy(value: &ScalarValue) -> DfResult<bool> {
    match value {
        ScalarValue::Boolean(Some(flag)) => Ok(*flag),
        // A NULL predicate drops the element, as documented.
        ScalarValue::Boolean(None) | ScalarValue::Null => Ok(false),
        other => Err(datafusion::error::DataFusionError::Plan(format!(
            "FILTER predicate must be BOOLEAN, found {}",
            other.data_type()
        ))),
    }
}

/// The SQL spelling of an Arrow type, for the synthetic parameter source.
///
/// Arrow-native names, not Snowflake's: the parameter is a scalar the body's
/// arithmetic runs on, and Snowflake's `NUMBER(38,0)` is a `Decimal128(38,0)` that
/// DataFusion refuses to add in a bare context.
fn arrow_sql_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Int64 => "BIGINT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 => "VARCHAR".to_string(),
        DataType::Boolean => "BOOLEAN".to_string(),
        other => format!("{other}"),
    }
}

/// Unqualify the columns a synthetic `FROM` introduced.
fn unqualify(expression: LogicalExpr) -> DfResult<LogicalExpr> {
    expression
        .transform(|expr| match expr {
            LogicalExpr::Column(mut column) => {
                column.relation = None;
                Ok(datafusion::common::tree_node::Transformed::yes(
                    LogicalExpr::Column(column),
                ))
            }
            other => Ok(datafusion::common::tree_node::Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
}

/// Rewrite every `FILTER`/`TRANSFORM`/`REDUCE` call in `sql` into a call to a
/// registered lambda function.
///
/// Runs on the statement text before it is parsed, because the planner has no way to
/// evaluate a body whose variable is an element: what it does understand is a scalar
/// function over the array.
pub(crate) async fn rewrite_sql(session: &Session, sql: &str) -> Result<String, EmulatorError> {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0usize;
    while index < characters.len() {
        let character = characters[index];
        // Copy literals, quoted identifiers and comments verbatim: a lambda inside a
        // string is data, not a call.
        if character == '\'' || character == '"' {
            let quote = character;
            output.push(character);
            index += 1;
            while index < characters.len() {
                output.push(characters[index]);
                if characters[index] == quote {
                    if characters.get(index + 1) == Some(&quote) {
                        output.push(characters[index + 1]);
                        index += 2;
                        continue;
                    }
                    index += 1;
                    break;
                }
                index += 1;
            }
            continue;
        }
        if character == '-' && characters.get(index + 1) == Some(&'-') {
            while index < characters.len() && characters[index] != '\n' {
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '/' && characters.get(index + 1) == Some(&'*') {
            output.push_str("/*");
            index += 2;
            while index < characters.len() {
                if characters[index] == '*' && characters.get(index + 1) == Some(&'/') {
                    output.push_str("*/");
                    index += 2;
                    break;
                }
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        let rest: String = characters[index..].iter().collect();
        let Some(kind) = kind_at(&rest) else {
            output.push(character);
            index += 1;
            continue;
        };
        let mut cursor = index + kind.name().len();
        while cursor < characters.len() && characters[cursor].is_whitespace() {
            cursor += 1;
        }
        if characters.get(cursor) != Some(&'(') {
            output.push(character);
            index += 1;
            continue;
        }
        let end = matching_paren(&characters, cursor).ok_or_else(|| {
            EmulatorError::Sql(format!("{} call is not closed", kind.name()))
        })?;
        let arguments: String = characters[cursor + 1..end].iter().collect();
        let args = split_arguments(&arguments);
        let (array, init, lambda) = match (kind, args.len()) {
            (Kind::Reduce, 3) => (args[0].clone(), Some(args[1].clone()), args[2].clone()),
            (Kind::Reduce, _) => {
                return Err(EmulatorError::Sql(
                    "REDUCE(array, init, (acc, value) -> …) takes three arguments".to_string(),
                ))
            }
            (_, 2) => (args[0].clone(), None, args[1].clone()),
            _ => {
                return Err(EmulatorError::Sql(format!(
                    "{}(array, value -> …) takes two arguments",
                    kind.name()
                )))
            }
        };
        let (params, body) = split_lambda(kind, &lambda)?;
        let array = Box::pin(rewrite_sql(session, &array)).await?;
        let init = match init {
            Some(init) => Some(Box::pin(rewrite_sql(session, &init)).await?),
            None => None,
        };
        let function = register(session, kind, &params, &body).await?;
        output.push('"');
        output.push_str(&function);
        output.push('"');
        output.push('(');
        output.push_str(&array);
        if let Some(init) = &init {
            output.push_str(", ");
            output.push_str(init);
        }
        output.push(')');
        index = end + 1;
    }
    Ok(output)
}

/// The lambda kind whose name starts at the front of `text`, on a word boundary.
fn kind_at(text: &str) -> Option<Kind> {
    for kind in [Kind::Filter, Kind::Transform, Kind::Reduce] {
        let name = kind.name();
        // Compare bytes, never a byte slice of the `&str`: statement text is
        // arbitrary UTF-8 and a multibyte character may straddle the keyword length
        // (the same defect class as the T13 scanners). A head that matches an ASCII
        // keyword is ASCII, so the slice below is a char boundary.
        let Some(head) = text.as_bytes().get(..name.len()) else {
            continue;
        };
        if !head.eq_ignore_ascii_case(name.as_bytes()) {
            continue;
        }
        match text[name.len()..].chars().next() {
            Some(next) if next == '_' || next.is_alphanumeric() => continue,
            _ => return Some(kind),
        }
    }
    None
}

fn matching_paren(characters: &[char], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut index = open;
    while index < characters.len() {
        let character = characters[index];
        if let Some(active) = quote {
            if character == active {
                if characters.get(index + 1) == Some(&active) {
                    index += 2;
                    continue;
                }
                quote = None;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => quote = Some(character),
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
        index += 1;
    }
    None
}

/// Split a comma-separated argument list at the top level.
fn split_arguments(text: &str) -> Vec<String> {
    let characters: Vec<char> = text.chars().collect();
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if let Some(active) = quote {
            current.push(character);
            if character == active {
                if characters.get(index + 1) == Some(&active) {
                    current.push(characters[index + 1]);
                    index += 2;
                    continue;
                }
                quote = None;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => {
                quote = Some(character);
                current.push(character);
            }
            '(' | '[' => {
                depth += 1;
                current.push(character);
            }
            ')' | ']' => {
                depth = depth.saturating_sub(1);
                current.push(character);
            }
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(character),
        }
        index += 1;
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    parts
}

/// `params -> body` into the parameter names and the body text.
fn split_lambda(kind: Kind, lambda: &str) -> Result<(Vec<String>, String), EmulatorError> {
    let Some(arrow) = lambda.find("->") else {
        return Err(EmulatorError::Sql(format!(
            "{} expects a lambda expression (<parameter> -> <expr>)",
            kind.name()
        )));
    };
    let params = lambda[..arrow]
        .trim()
        .trim_start_matches('(')
        .trim_end_matches(')')
        .split(',')
        .map(|parameter| {
            // A parameter may declare a type (`acc NUMBER`); the name is the first
            // word. The declared type is not used: the body's own casts apply.
            parameter
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .trim()
                .to_string()
        })
        .filter(|name| !name.is_empty())
        .collect::<Vec<_>>();
    let body = lambda[arrow + 2..].trim().to_string();
    if body.is_empty() {
        return Err(EmulatorError::Sql(format!(
            "{} lambda body is empty",
            kind.name()
        )));
    }
    if body.contains("->") {
        return Err(EmulatorError::Unsupported(format!(
            "{}: a nested lambda is not supported",
            kind.name()
        )));
    }
    let expected = if kind == Kind::Reduce { 2 } else { 1 };
    if params.len() != expected {
        return Err(EmulatorError::Sql(format!(
            "{} lambda takes {expected} parameter(s), found {}",
            kind.name(),
            params.len()
        )));
    }
    Ok((params, body))
}

/// Register the call's function on the session (planning each argument shape once),
/// returning its stable name.
async fn register(
    session: &Session,
    kind: Kind,
    params: &[String],
    body: &str,
) -> Result<String, EmulatorError> {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    kind.hash(&mut hasher);
    params.hash(&mut hasher);
    body.hash(&mut hasher);
    let name = format!("__sf_lambda_{:x}", hasher.finish());
    if session.context.state().scalar_functions().contains_key(&name) {
        return Ok(name);
    }

    // Every shape the element type can take, in the order a row is likely to need.
    let element_shapes = [DataType::Int64, DataType::Float64, DataType::Utf8, DataType::LargeUtf8];
    let mut shapes: HashMap<Shape, Arc<dyn PhysicalExpr>> = HashMap::new();
    let mut first_error: Option<EmulatorError> = None;
    for element in element_shapes {
        let shape: Shape = match kind {
            // `REDUCE`'s accumulator takes the element's type for planning purposes;
            // the init value at run time must match one of the planned shapes.
            Kind::Reduce => (Some(element.clone()), element),
            _ => (None, element),
        };
        match plan_body(session, params, &shape, body).await {
            Ok(compiled) => {
                shapes.insert(shape, compiled);
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if shapes.is_empty() {
        return Err(first_error.unwrap_or_else(|| {
            EmulatorError::Sql(format!("{} body did not plan", kind.name()))
        }));
    }
    let udf = LambdaUdf {
        name: name.clone(),
        kind,
        params: params.to_vec(),
        body: body.to_string(),
        shapes,
        plan_error: first_error.map(|error| error.to_string()),
    };
    session
        .context
        .register_udf(ScalarUDF::new_from_impl(udf));
    Ok(name)
}

/// Compile the body against one argument shape.
async fn plan_body(
    session: &Session,
    params: &[String],
    shape: &Shape,
    body: &str,
) -> Result<Arc<dyn PhysicalExpr>, EmulatorError> {
    let types = param_types(shape);
    let source = params
        .iter()
        .zip(types.iter())
        .map(|(name, data_type)| {
            format!("CAST(NULL AS {}) AS \"{name}\"", arrow_sql_type(data_type))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT ({body}) AS __sf_lambda_ok FROM (SELECT {source}) __sf_lambda_source");
    let dataframe = session
        .context
        .sql(&sql)
        .await
        .map_err(|error| EmulatorError::Sql(format!("lambda body '{body}': {error}")))?;
    let datafusion::logical_expr::LogicalPlan::Projection(projection) =
        dataframe.logical_plan()
    else {
        return Err(EmulatorError::Sql(
            "lambda body did not plan to a projection".to_string(),
        ));
    };
    let expression = unqualify(projection.expr[0].clone())?;
    let schema = Arc::new(Schema::new(
        params
            .iter()
            .zip(types.iter())
            .map(|(name, data_type)| Field::new(name, data_type.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
    session
        .context
        .state()
        .create_physical_expr(expression.clone(), &df_schema)
        .map_err(EmulatorError::from)
}
