//! The cardinality, similarity, frequency and percentile-estimation aggregate
//! families: `HLL*`, `DATASKETCHES_HLL*`, `MINHASH*`,
//! `APPROXIMATE_SIMILARITY`/`APPROXIMATE_JACCARD_INDEX`, `APPROX_TOP_K*` and
//! `APPROX_PERCENTILE*`.
//!
//! The doc pages describe these as approximations over an opaque algorithm
//! state ("The state is a binary of at most 4096 Bytes", "the internal
//! representation of the t-Digest state (as a JSON object)"). Rather than
//! emulate a specific sketch format that only Snowflake and the Apache
//! DataSketches library can read, the emulator keeps the **exact** distinct
//! values / values / counts inside the state:
//!
//! - `HLL` and `DATASKETCHES_HLL` return the exact number of distinct values
//!   instead of an estimate, so `HLL(x) = HLL_ESTIMATE(HLL_ACCUMULATE(x))` holds
//!   exactly, as `functions/hll_export`'s example asserts.
//! - `APPROX_TOP_K` returns the exact counts and `APPROX_PERCENTILE` the exact
//!   interpolated percentile.
//! - `MINHASH` keeps the exact distinct values *and* the documented `k`-entry
//!   MinHash array, so `APPROXIMATE_SIMILARITY` is the exact Jaccard index.
//!
//! The cost is state size: it grows with the number of distinct values instead
//! of staying at a fixed few kilobytes. The state *shapes* and the function
//! signatures follow the pages, and `docs/aggregate-functions.md` records the
//! deviations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use serde_json::Value;

use crate::engine::agg_udf::{
    cell_f64, cell_text, constant_scalar, json_text, scalar_json,
};
use crate::model::types::SnowflakeType;

static IMMUTABLE: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// Snowflake's HyperLogLog state is "a binary of at most 4096 Bytes"
/// (`functions/hll_accumulate`); `MINHASH`'s `k` is capped at 1024 and
/// `APPROX_TOP_K`'s counter count at 100000.
const MAX_LOG_K: i64 = 21;
const MIN_LOG_K: i64 = 4;
const MAX_MINHASH_K: i64 = 1024;
const MAX_TOP_K_COUNTERS: i64 = 100_000;

// ---------------------------------------------------------------------------
// State documents
// ---------------------------------------------------------------------------

/// The document shape every state in this module uses: a `type`, a `version` and
/// the payload the function needs. It is what `HLL_EXPORT` prints and what
/// `HLL_IMPORT` reads back, so the two directions agree.
fn document(kind: &str, payload: Value) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("type".to_string(), Value::String(kind.to_string()));
    object.insert("version".to_string(), Value::from(1));
    if let Value::Object(fields) = payload {
        object.extend(fields);
    }
    Value::Object(object)
}

fn parse_document(text: &str) -> Option<Value> {
    match serde_json::from_str::<Value>(text) {
        Ok(value @ Value::Object(_)) => Some(value),
        _ => None,
    }
}

fn state_list(document: &Value, key: &str) -> Vec<Value> {
    document
        .get(key)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

/// Read a state argument: a `BINARY` payload or an `OBJECT` document.
fn state_texts(array: &ArrayRef, row: usize) -> Result<Vec<Value>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(Vec::new());
    }
    let text = match array.data_type() {
        DataType::Binary | DataType::LargeBinary => {
            let bytes = binary_at(array, row)?;
            match bytes {
                Some(bytes) => String::from_utf8(bytes).map_err(|_| invalid_state())?,
                None => return Ok(Vec::new()),
            }
        }
        _ => match cell_text(array, row) {
            Some(text) => text,
            None => return Ok(Vec::new()),
        },
    };
    let Some(document) = parse_document(&text) else {
        return Err(invalid_state());
    };
    Ok(state_list(&document, "values"))
}

fn invalid_state() -> DataFusionError {
    DataFusionError::Execution(
        "100038: the argument is not a state produced by an accumulate or combine function"
            .to_string(),
    )
}

fn binary_at(array: &ArrayRef, row: usize) -> Result<Option<Vec<u8>>> {
    use datafusion::arrow::array::LargeBinaryArray;
    match array.data_type() {
        DataType::Binary => Ok(Some(
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(invalid_state)?
                .value(row)
                .to_vec(),
        )),
        DataType::LargeBinary => Ok(Some(
            array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(invalid_state)?
                .value(row)
                .to_vec(),
        )),
        _ => Err(invalid_state()),
    }
}

/// One row's identity: its argument values as a JSON array. Equal rows produce
/// equal text, which is all the distinct sets need.
fn row_identity(arrays: &[ArrayRef], row: usize) -> Option<String> {
    let mut identity = Vec::with_capacity(arrays.len());
    let mut any = false;
    for array in arrays {
        match cell_text(array, row) {
            Some(text) => {
                any = true;
                identity.push(Value::String(text));
            }
            None => identity.push(Value::Null),
        }
    }
    // A row whose every argument is NULL is "NULL" for aggregate purposes and is
    // dropped (`sql-reference/functions-aggregation`: "If all of the values
    // passed to the aggregate function are NULL, then the aggregate function
    // returns NULL"), matching COUNT's rule of ignoring such a row.
    any.then(|| json_text(&Value::Array(identity)))
}

// ---------------------------------------------------------------------------
// Distinct-set aggregates: HLL* and DATASKETCHES_HLL*
// ---------------------------------------------------------------------------

/// What a distinct-set aggregate consumes and produces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DistinctRole {
    /// Accumulate values, return the cardinality (`HLL`, `DATASKETCHES_HLL`).
    Count,
    /// Accumulate values, return the state (`*_ACCUMULATE`).
    Accumulate,
    /// Union states, return the state (`*_COMBINE`).
    Combine,
    /// Union states, return the cardinality (`*_ESTIMATE`).
    Estimate,
    /// Union binary states, return the JSON object (`HLL_EXPORT`).
    Export,
    /// Union JSON objects, return the binary state (`HLL_IMPORT`).
    Import,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DistinctAgg {
    /// `"hll"` or `"datasketches_hll"`; also the state document's `type`.
    kind: &'static str,
    role: DistinctRole,
    /// `functions/datasketches_hll` returns DOUBLE; `functions/hll` INTEGER.
    floating: bool,
}

impl DistinctAgg {
    /// The internal name. Spelled out rather than formatted, so the registered
    /// name is a `&'static str` the planner can hold.
    fn name(&self) -> &'static str {
        match (self.kind, self.role) {
            ("hll", DistinctRole::Count) => "sf_agg_hll",
            ("hll", DistinctRole::Accumulate) => "sf_agg_hll_accumulate",
            ("hll", DistinctRole::Combine) => "sf_agg_hll_combine",
            ("hll", DistinctRole::Estimate) => "sf_agg_hll_estimate",
            ("hll", DistinctRole::Export) => "sf_agg_hll_export",
            ("hll", DistinctRole::Import) => "sf_agg_hll_import",
            ("datasketches_hll", DistinctRole::Count) => "sf_agg_dsk_hll",
            ("datasketches_hll", DistinctRole::Accumulate) => "sf_agg_dsk_hll_accumulate",
            ("datasketches_hll", DistinctRole::Combine) => "sf_agg_dsk_hll_combine",
            ("datasketches_hll", _) => "sf_agg_dsk_hll_estimate",
            (_, _) => "sf_agg_hll",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DistinctUdaf {
    function: DistinctAgg,
}

impl AggregateUDFImpl for DistinctUdaf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function.role {
            DistinctRole::Count | DistinctRole::Estimate if self.function.floating => {
                DataType::Float64
            }
            DistinctRole::Count | DistinctRole::Estimate => DataType::Int64,
            DistinctRole::Export | DistinctRole::Import => DataType::Utf8,
            DistinctRole::Accumulate | DistinctRole::Combine => DataType::Binary,
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "state"),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(DistinctAccumulator {
            function: self.function,
            values: BTreeSet::new(),
            // `HLL(*)` / `MINHASH(k, *)` widen to many columns; the number of
            // arguments is only needed to tell a `max_log_k` argument apart.
            saw_state: false,
        }))
    }
}

#[derive(Debug)]
struct DistinctAccumulator {
    function: DistinctAgg,
    values: BTreeSet<String>,
    saw_state: bool,
}

impl DistinctAccumulator {
    fn state_document(&self) -> Value {
        document(
            self.function.kind,
            serde_json::json!({
                "values": self.values.iter().map(|value| Value::String(value.clone())).collect::<Vec<_>>(),
            }),
        )
    }
}

impl Accumulator for DistinctAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.function.role {
            DistinctRole::Count | DistinctRole::Accumulate => {
                // `DATASKETCHES_HLL(<expr>[, <max_log_k>])`: the second argument
                // is the sketch parameter, not another value column.
                let mut columns: &[ArrayRef] = values;
                if self.function.kind == "datasketches_hll"
                    && columns.len() == 2
                    && is_sketch_parameter(&columns[1])
                {
                    columns = &columns[..1];
                }
                let rows = columns.first().map(|column| column.len()).unwrap_or(0);
                for row in 0..rows {
                    if let Some(identity) = row_identity(columns, row) {
                        self.values.insert(identity);
                    }
                }
            }
            _ => {
                let Some(column) = values.first() else {
                    return Ok(());
                };
                for row in 0..column.len() {
                    for value in state_texts(column, row)? {
                        if let Value::String(text) = value {
                            self.values.insert(text);
                        }
                    }
                }
                self.saw_state = true;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(match self.function.role {
            DistinctRole::Count if self.function.floating => {
                ScalarValue::Float64(Some(self.values.len() as f64))
            }
            DistinctRole::Count => ScalarValue::Int64(Some(self.values.len() as i64)),
            DistinctRole::Estimate => {
                if self.function.floating {
                    ScalarValue::Float64(Some(self.values.len() as f64))
                } else {
                    ScalarValue::Int64(Some(self.values.len() as i64))
                }
            }
            DistinctRole::Accumulate | DistinctRole::Combine | DistinctRole::Import => {
                ScalarValue::Binary(Some(json_text(&self.state_document()).into_bytes()))
            }
            DistinctRole::Export => ScalarValue::Utf8(Some(json_text(&self.state_document()))),
        })
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .values
                .iter()
                .map(|value| value.capacity())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Utf8(Some(json_text(&self.state_document())))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            for value in state_texts(array, row)? {
                if let Value::String(text) = value {
                    self.values.insert(text);
                }
            }
        }
        Ok(())
    }
}

/// `max_log_k` arrives as a repeated constant column; a value column would not
/// hold one immutable integer.
fn is_sketch_parameter(column: &ArrayRef) -> bool {
    if matches!(column.data_type(), DataType::Null) {
        return false;
    }
    let first = match cell_text(column, 0) {
        Some(text) => text,
        None => return false,
    };
    let Ok(parameter) = first.trim().parse::<i64>() else {
        return false;
    };
    if !(MIN_LOG_K..=MAX_LOG_K).contains(&parameter) {
        return false;
    }
    // Every row must agree for this to be a parameter rather than data.
    (0..column.len()).all(|row| cell_text(column, row).as_deref() == Some(first.as_str()))
}

// ---------------------------------------------------------------------------
// MINHASH / APPROXIMATE_SIMILARITY
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MinHashRole {
    /// `MINHASH(k, expr…)`: the state.
    MinHash,
    /// `MINHASH_COMBINE(state)`: the union state.
    Combine,
    /// `APPROXIMATE_SIMILARITY(state…)` / `APPROXIMATE_JACCARD_INDEX`: the index.
    Similarity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MinHashUdaf {
    role: MinHashRole,
}

impl MinHashUdaf {
    fn name(&self) -> &'static str {
        match self.role {
            MinHashRole::MinHash => "sf_agg_minhash",
            MinHashRole::Combine => "sf_agg_minhash_combine",
            MinHashRole::Similarity => "sf_agg_approximate_similarity",
        }
    }
}

impl AggregateUDFImpl for MinHashUdaf {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.role {
            MinHashRole::Similarity => DataType::Float64,
            _ => DataType::Utf8,
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "state"),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let mut hash_count = 100usize;
        let mut first_value = 0usize;
        if self.role == MinHashRole::MinHash {
            let Some(parameter) = args.exprs.first().and_then(|expr| constant_scalar(expr)) else {
                return Err(DataFusionError::Plan(
                    "MINHASH requires a constant number of hash functions".to_string(),
                ));
            };
            let count = match parameter.cast_to(&DataType::Int64)? {
                ScalarValue::Int64(Some(value)) => value,
                _ => {
                    return Err(DataFusionError::Plan(
                        "MINHASH requires a constant number of hash functions".to_string(),
                    ));
                }
            };
            if !(1..=MAX_MINHASH_K).contains(&count) {
                return Err(DataFusionError::Plan(format!(
                    "Invalid number of hash functions {count}: MINHASH requires a constant \
                     between 1 and {MAX_MINHASH_K}"
                )));
            }
            hash_count = count as usize;
            first_value = 1;
        }
        Ok(Box::new(MinHashAccumulator {
            role: self.role,
            hash_count,
            first_value,
            values: BTreeSet::new(),
            states: Vec::new(),
        }))
    }
}

#[derive(Debug)]
struct MinHashAccumulator {
    role: MinHashRole,
    hash_count: usize,
    /// Argument index of the first value column (`MINHASH` puts `k` first).
    first_value: usize,
    /// The union of every input set, which is what a combined state carries.
    values: BTreeSet<String>,
    /// One entry per input state: its distinct values and its MinHash array. The
    /// values make `APPROXIMATE_SIMILARITY` the exact Jaccard index; the hash
    /// array is the documented fallback for a state that has none.
    states: Vec<(BTreeSet<String>, Vec<i64>)>,
}

/// The `k` per-position minimum hashes: `position` picks a seed, and every value
/// is hashed with it. Deterministic, so the same input always yields the same
/// state, which the approximation would not.
fn min_hashes<'a>(values: impl Iterator<Item = &'a String>, hash_count: usize) -> Vec<i64> {
    let mut hashes = vec![u64::MAX; hash_count];
    for value in values {
        for (position, slot) in hashes.iter_mut().enumerate() {
            let hash = mix_hash(value.as_bytes(), position as u64);
            if hash < *slot {
                *slot = hash;
            }
        }
    }
    hashes
        .into_iter()
        .map(|hash| (hash & 0x7fff_ffff_ffff) as i64)
        .collect()
}

/// SplitMix64 over an FNV-1a prefix, so each position is an independent
/// "hash function" over the same value.
fn mix_hash(bytes: &[u8], position: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64 ^ position.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    let mut mixed = hash ^ (hash >> 30);
    mixed = mixed.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed ^= mixed >> 27;
    mixed = mixed.wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

impl MinHashAccumulator {
    fn document(&self) -> Value {
        document(
            "minhash",
            serde_json::json!({
                "state": min_hashes(self.values.iter(), self.hash_count),
                "values": self.values.iter().cloned().collect::<Vec<_>>(),
            }),
        )
    }
}

impl Accumulator for MinHashAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.role {
            MinHashRole::MinHash => {
                let columns = &values[self.first_value.min(values.len())..];
                let rows = columns.first().map(|column| column.len()).unwrap_or(0);
                for row in 0..rows {
                    if let Some(identity) = row_identity(columns, row) {
                        self.values.insert(identity);
                    }
                }
            }
            MinHashRole::Combine | MinHashRole::Similarity => {
                let Some(column) = values.first() else {
                    return Ok(());
                };
                for row in 0..column.len() {
                    let Some(text) = cell_text(column, row) else {
                        continue;
                    };
                    let Some(document) = parse_document(&text) else {
                        return Err(invalid_state());
                    };
                    let mut members = BTreeSet::new();
                    for value in state_list(&document, "values") {
                        if let Value::String(text) = value {
                            members.insert(text.clone());
                            self.values.insert(text);
                        }
                    }
                    let hashes: Vec<i64> = state_list(&document, "state")
                        .iter()
                        .map(|value| value.as_i64().unwrap_or(0))
                        .collect();
                    self.states.push((members, hashes));
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.role {
            MinHashRole::MinHash | MinHashRole::Combine => {
                Ok(ScalarValue::Utf8(Some(json_text(&self.document()))))
            }
            MinHashRole::Similarity => Ok(ScalarValue::Float64(self.similarity())),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .values
                .iter()
                .map(|value| value.capacity())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Utf8(Some(json_text(&self.document())))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Some(document) = parse_document(&text) else {
                return Err(invalid_state());
            };
            let mut members = BTreeSet::new();
            for value in state_list(&document, "values") {
                if let Value::String(text) = value {
                    members.insert(text.clone());
                    self.values.insert(text);
                }
            }
            let hashes: Vec<i64> = state_list(&document, "state")
                .iter()
                .map(|value| value.as_i64().unwrap_or(0))
                .collect();
            self.states.push((members, hashes));
        }
        Ok(())
    }
}

impl MinHashAccumulator {
    /// `functions/approximate_similarity`: "A floating point number between 0.0
    /// and 1.0 (inclusive), where 1.0 indicates that the sets are identical".
    ///
    /// With the exact values in the state the index is the real Jaccard ratio.
    /// More than two states — which the aggregate form allows and the page does
    /// not define — is the mean of every pair, so two states give the documented
    /// answer exactly.
    fn similarity(&self) -> Option<f64> {
        let length = self
            .states
            .iter()
            .map(|(_, hashes)| hashes.len())
            .min()
            .unwrap_or(0);
        // A single state has nothing to compare against; the aggregate form over
        // one row is the same state twice, so report 1.0.
        if self.states.len() < 2 {
            return Some(1.0);
        }
        let mut total = 0.0f64;
        let mut pairs = 0usize;
        for left in 0..self.states.len() {
            for right in left + 1..self.states.len() {
                let (left_values, left_hashes) = &self.states[left];
                let (right_values, right_hashes) = &self.states[right];
                let pair = if !left_values.is_empty() || !right_values.is_empty() {
                    // The exact Jaccard index, which is what the states' stored
                    // values make possible.
                    let union = left_values.union(right_values).count();
                    let intersection = left_values.intersection(right_values).count();
                    if union == 0 {
                        continue;
                    }
                    intersection as f64 / union as f64
                } else if length > 0 {
                    // A hand-written state without values: the documented MinHash
                    // estimator, the fraction of positions that agree.
                    let agreements = (0..length)
                        .filter(|position| left_hashes[*position] == right_hashes[*position])
                        .count();
                    agreements as f64 / length as f64
                } else {
                    continue;
                };
                total += pair;
                pairs += 1;
            }
        }
        (pairs > 0).then(|| total / pairs as f64)
    }
}

// ---------------------------------------------------------------------------
// APPROX_TOP_K
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TopKRole {
    TopK,
    Accumulate,
    Combine,
    Estimate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopKUdaf {
    role: TopKRole,
}

impl TopKUdaf {
    fn name(&self) -> &'static str {
        match self.role {
            TopKRole::TopK => "sf_agg_approx_top_k",
            TopKRole::Accumulate => "sf_agg_approx_top_k_accumulate",
            TopKRole::Combine => "sf_agg_approx_top_k_combine",
            TopKRole::Estimate => "sf_agg_approx_top_k_estimate",
        }
    }
}

impl AggregateUDFImpl for TopKUdaf {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.role {
            TopKRole::TopK | TopKRole::Estimate => DataType::Utf8,
            TopKRole::Accumulate | TopKRole::Combine => DataType::Utf8,
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "state"),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // `APPROX_TOP_K(expr[, k[, counters]])` / `..._ESTIMATE(state[, k])`
        // (`functions/approx_top_k`): `k` defaults to 1 and both `k` and
        // `counters` are constants no greater than 100000.
        let (k, counters) = match self.role {
            TopKRole::TopK => (
                literal_limit(args.exprs.get(1), 1, "k")?,
                validate_counters(literal_limit(args.exprs.get(2), MAX_TOP_K_COUNTERS as usize, "counters")?)?,
            ),
            TopKRole::Estimate => (
                literal_limit(args.exprs.get(1), 1, "k")?,
                MAX_TOP_K_COUNTERS as usize,
            ),
            TopKRole::Accumulate => (
                MAX_TOP_K_COUNTERS as usize,
                validate_counters(literal_limit(
                    args.exprs.get(1),
                    MAX_TOP_K_COUNTERS as usize,
                    "counters",
                )?)?,
            ),
            TopKRole::Combine => (
                MAX_TOP_K_COUNTERS as usize,
                validate_counters(literal_limit(
                    args.exprs.get(1),
                    MAX_TOP_K_COUNTERS as usize,
                    "counters",
                )?)?,
            ),
        };
        Ok(Box::new(TopKAccumulator {
            role: self.role,
            k,
            counters,
            counts: BTreeMap::new(),
        }))
    }
}

fn literal_limit(
    expr: Option<&Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
    default: usize,
    name: &str,
) -> Result<usize> {
    let Some(expr) = expr else {
        return Ok(default);
    };
    let Some(value) = constant_scalar(expr) else {
        return Err(DataFusionError::Plan(format!(
            "APPROX_TOP_K requires `{name}` to be a constant"
        )));
    };
    match value.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(value)) if value >= 1 => Ok(value as usize),
        _ => Err(DataFusionError::Plan(format!(
            "APPROX_TOP_K requires `{name}` to be a positive constant"
        ))),
    }
}

fn validate_counters(counters: usize) -> Result<usize> {
    if counters > MAX_TOP_K_COUNTERS as usize {
        return Err(DataFusionError::Plan(format!(
            "The maximum number of counters is {MAX_TOP_K_COUNTERS}, got {counters}"
        )));
    }
    Ok(counters)
}

#[derive(Debug)]
struct TopKAccumulator {
    role: TopKRole,
    k: usize,
    /// Kept so the parameter is validated; the counts are exact, so nothing is
    /// evicted.
    counters: usize,
    /// Value text and its count. The text round-trips into the JSON output.
    counts: BTreeMap<String, usize>,
}

impl TopKAccumulator {
    fn document(&self) -> Value {
        document(
            "top_k",
            serde_json::json!({
                "counters": self.counters,
                "counts": self
                    .counts
                    .iter()
                    .map(|(value, count)| {
                        Value::Array(vec![Value::String(value.clone()), Value::from(*count as u64)])
                    })
                    .collect::<Vec<_>>(),
            }),
        )
    }

    fn absorb_document(&mut self, document: &Value) {
        for entry in state_list(document, "counts") {
            let Value::Array(entry) = entry else { continue };
            let (Some(value), Some(count)) = (
                entry.first().and_then(|value| value.as_str()),
                entry.get(1).and_then(|value| value.as_u64()),
            ) else {
                continue;
            };
            *self.counts.entry(value.to_string()).or_default() += count as usize;
        }
    }

    /// `functions/approx_top_k`: an ARRAY of `[value, count]` pairs, most
    /// frequent first.
    fn top_values(&self) -> Value {
        let mut counts: Vec<(&String, &usize)> = self.counts.iter().collect();
        counts.sort_by(|left, right| {
            right
                .1
                .cmp(left.1)
                .then_with(|| left.0.cmp(right.0))
        });
        Value::Array(
            counts
                .into_iter()
                .take(self.k)
                .map(|(value, count)| {
                    Value::Array(vec![
                        serde_json::from_str::<Value>(value).unwrap_or(Value::String(value.clone())),
                        Value::from(*count as u64),
                    ])
                })
                .collect(),
        )
    }
}

impl Accumulator for TopKAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        match self.role {
            TopKRole::TopK | TopKRole::Accumulate => {
                for row in 0..column.len() {
                    if matches!(column.data_type(), DataType::Null) || column.is_null(row) {
                        continue;
                    }
                    // The output is an ARRAY of `[value, count]`, so the value
                    // keeps its JSON native shape (a number stays a number).
                    let value = scalar_json(&ScalarValue::try_from_array(column, row)?);
                    *self.counts.entry(json_text(&value)).or_default() += 1;
                }
            }
            TopKRole::Combine | TopKRole::Estimate => {
                for row in 0..column.len() {
                    let Some(text) = cell_text(column, row) else {
                        continue;
                    };
                    let Some(document) = parse_document(&text) else {
                        return Err(invalid_state());
                    };
                    self.absorb_document(&document);
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(match self.role {
            TopKRole::TopK | TopKRole::Estimate => {
                ScalarValue::Utf8(Some(json_text(&self.top_values())))
            }
            TopKRole::Accumulate | TopKRole::Combine => {
                ScalarValue::Utf8(Some(json_text(&self.document())))
            }
        })
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .counts
                .keys()
                .map(|value| value.capacity())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Utf8(Some(json_text(&self.document())))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            if let Some(document) = parse_document(&text) {
                self.absorb_document(&document);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// APPROX_PERCENTILE
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PercentileRole {
    ApproxPercentile,
    Accumulate,
    Combine,
    Estimate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PercentileUdaf {
    role: PercentileRole,
}

impl PercentileUdaf {
    fn name(&self) -> &'static str {
        match self.role {
            PercentileRole::ApproxPercentile => "sf_agg_approx_percentile",
            PercentileRole::Accumulate => "sf_agg_approx_percentile_accumulate",
            PercentileRole::Combine => "sf_agg_approx_percentile_combine",
            PercentileRole::Estimate => "sf_agg_approx_percentile_estimate",
        }
    }
}

impl AggregateUDFImpl for PercentileUdaf {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.role {
            PercentileRole::ApproxPercentile | PercentileRole::Estimate => DataType::Float64,
            PercentileRole::Accumulate | PercentileRole::Combine => DataType::Utf8,
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "state"),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let percentile = match self.role {
            // `APPROX_PERCENTILE(expr, percentile)` / `..._ESTIMATE(state, percentile)`.
            PercentileRole::ApproxPercentile | PercentileRole::Estimate => {
                Some(percentile_argument(args.exprs.get(1))?)
            }
            _ => None,
        };
        Ok(Box::new(PercentileAccumulator {
            role: self.role,
            percentile,
            values: Vec::new(),
        }))
    }
}

fn percentile_argument(
    expr: Option<&Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
) -> Result<f64> {
    let Some(value) = expr.and_then(|expr| constant_scalar(expr)) else {
        return Err(DataFusionError::Plan(
            "APPROX_PERCENTILE requires a constant percentile".to_string(),
        ));
    };
    let percentile = match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => value,
        _ => {
            return Err(DataFusionError::Plan(
                "APPROX_PERCENTILE requires a constant percentile".to_string(),
            ));
        }
    };
    // `functions/approx_percentile`: "A constant real value greater than or equal
    // to 0.0 and less than 1.0."
    if !(0.0..1.0).contains(&percentile) {
        return Err(DataFusionError::Plan(format!(
            "Invalid percentile value {percentile}: it must be greater than or equal to 0.0 and \
             less than 1.0"
        )));
    }
    Ok(percentile)
}

#[derive(Debug)]
struct PercentileAccumulator {
    role: PercentileRole,
    percentile: Option<f64>,
    values: Vec<f64>,
}

/// Linear interpolation over the ordered values, the same rule `PERCENTILE_CONT`
/// uses (`functions/percentile_cont`: "the result is calculated using linear
/// interpolation of the two nearest input values").
fn interpolate(sorted: &[f64], percentile: f64) -> f64 {
    if sorted.len() == 1 {
        return sorted[0];
    }
    let position = percentile * (sorted.len() - 1) as f64;
    let lower = position.floor() as usize;
    let upper = position.ceil() as usize;
    if lower == upper {
        return sorted[lower];
    }
    let fraction = position - lower as f64;
    sorted[lower] + (sorted[upper] - sorted[lower]) * fraction
}

impl PercentileAccumulator {
    fn document(&self) -> Value {
        document(
            "tdigest",
            serde_json::json!({
                "values": self.values.iter().map(|value| Value::from(*value)).collect::<Vec<_>>(),
            }),
        )
    }

    fn estimate(&mut self) -> Option<f64> {
        if self.values.is_empty() {
            return None;
        }
        self.values.sort_by(|left, right| left.total_cmp(right));
        Some(interpolate(&self.values, self.percentile.unwrap_or(0.5)))
    }
}

impl Accumulator for PercentileAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        match self.role {
            PercentileRole::ApproxPercentile | PercentileRole::Accumulate => {
                for row in 0..column.len() {
                    if let Some(value) = cell_f64(column, row)? {
                        self.values.push(value);
                    }
                }
            }
            PercentileRole::Combine | PercentileRole::Estimate => {
                for row in 0..column.len() {
                    let Some(text) = cell_text(column, row) else {
                        continue;
                    };
                    let Some(document) = parse_document(&text) else {
                        return Err(invalid_state());
                    };
                    for value in state_list(&document, "values") {
                        if let Some(value) = value.as_f64() {
                            self.values.push(value);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(match self.role {
            PercentileRole::ApproxPercentile | PercentileRole::Estimate => {
                ScalarValue::Float64(self.estimate())
            }
            PercentileRole::Accumulate | PercentileRole::Combine => {
                ScalarValue::Utf8(Some(json_text(&self.document())))
            }
        })
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.capacity() * std::mem::size_of::<f64>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Utf8(Some(json_text(&self.document())))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(text) = cell_text(array, row) else {
                continue;
            };
            let Some(document) = parse_document(&text) else {
                return Err(invalid_state());
            };
            for value in state_list(&document, "values") {
                if let Some(value) = value.as_f64() {
                    self.values.push(value);
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Scalar forms of the state readers
// ---------------------------------------------------------------------------

/// `HLL_ESTIMATE(HLL_ACCUMULATE(x))`, `HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(…)))`
/// and the rest of the nested shapes the pages show.
///
/// `functions/hll_export`'s own example is
/// `SELECT HLL(o_orderdate), HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(HLL_ACCUMULATE(o_orderdate))))`,
/// which nests aggregates; DataFusion rejects a nested aggregate, so when the
/// argument already contains one the rewrite uses these scalar forms, which read
/// the single state the inner aggregate produced. Applied to a plain column the
/// aggregate form is used instead, and that is what makes the documented
/// "combine states from several rows" pattern work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StateReader {
    /// `HLL_ESTIMATE` / `DATASKETCHES_HLL_ESTIMATE`.
    Estimate { floating: bool },
    /// `HLL_EXPORT` (binary state → object).
    Export,
    /// `HLL_IMPORT` (object → binary state).
    Import,
    /// `APPROX_TOP_K_ESTIMATE(state[, k])`.
    TopK,
    /// `APPROX_PERCENTILE_ESTIMATE(state, percentile)`.
    Percentile,
}

impl StateReader {
    pub fn name(self) -> &'static str {
        match self {
            Self::Estimate { floating: false } => "sf_hll_estimate",
            Self::Estimate { floating: true } => "sf_dsk_hll_estimate",
            Self::Export => "sf_hll_export",
            Self::Import => "sf_hll_import",
            Self::TopK => "sf_approx_top_k_estimate",
            Self::Percentile => "sf_approx_percentile_estimate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StateReaderUdf {
    reader: StateReader,
}

impl ScalarUDFImpl for StateReaderUdf {
    fn name(&self) -> &str {
        self.reader.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.reader {
            StateReader::Estimate { floating: false } => DataType::Int64,
            StateReader::Estimate { floating: true } | StateReader::Percentile => {
                DataType::Float64
            }
            StateReader::Export | StateReader::TopK => DataType::Utf8,
            StateReader::Import => DataType::Binary,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let Some(state) = arrays.first() else {
            return Err(DataFusionError::Plan(format!(
                "{} takes a state argument",
                self.reader.name()
            )));
        };
        let length = args.number_rows;
        match self.reader {
            StateReader::Estimate { floating } => {
                let mut values = Vec::with_capacity(length);
                for row in 0..length {
                    let count = state_texts(state, row)?.len();
                    values.push(if floating {
                        ScalarValue::Float64(Some(count as f64))
                    } else {
                        ScalarValue::Int64(Some(count as i64))
                    });
                }
                column(values)
            }
            StateReader::Export => {
                let mut values = Vec::with_capacity(length);
                for row in 0..length {
                    let members = state_texts(state, row)?;
                    let document = document("hll", serde_json::json!({ "values": members }));
                    values.push(ScalarValue::Utf8(Some(json_text(&document))));
                }
                column(values)
            }
            StateReader::Import => {
                let mut values = Vec::with_capacity(length);
                for row in 0..length {
                    let members = state_texts(state, row)?;
                    let document = document("hll", serde_json::json!({ "values": members }));
                    values.push(ScalarValue::Binary(Some(
                        json_text(&document).into_bytes(),
                    )));
                }
                column(values)
            }
            StateReader::TopK => {
                let mut values = Vec::with_capacity(length);
                for row in 0..length {
                    let text = cell_text(state, row).unwrap_or_default();
                    let counts = parse_document(&text)
                        .map(|document| state_list(&document, "counts"))
                        .unwrap_or_default();
                    let mut pairs: Vec<(String, u64)> = counts
                        .iter()
                        .filter_map(|entry| {
                            let Value::Array(entry) = entry else { return None };
                            let value = entry.first()?.as_str()?.to_string();
                            let count = entry.get(1)?.as_u64()?;
                            Some((value, count))
                        })
                        .collect();
                    let k = match arrays.get(1) {
                        Some(argument) => cell_f64(argument, row)?.unwrap_or(1.0).max(1.0) as usize,
                        None => 1,
                    };
                    pairs.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
                    let top = Value::Array(
                        pairs
                            .into_iter()
                            .take(k)
                            .map(|(value, count)| {
                                Value::Array(vec![
                                    serde_json::from_str::<Value>(&value)
                                        .unwrap_or(Value::String(value)),
                                    Value::from(count),
                                ])
                            })
                            .collect(),
                    );
                    values.push(ScalarValue::Utf8(Some(json_text(&top))));
                }
                column(values)
            }
            StateReader::Percentile => {
                let mut values = Vec::with_capacity(length);
                for row in 0..length {
                    let text = cell_text(state, row).unwrap_or_default();
                    let mut numbers: Vec<f64> = parse_document(&text)
                        .map(|document| {
                            state_list(&document, "values")
                                .iter()
                                .filter_map(Value::as_f64)
                                .collect()
                        })
                        .unwrap_or_default();
                    numbers.sort_by(|left, right| left.total_cmp(right));
                    let percentile = match arrays.get(1) {
                        Some(argument) => {
                            cell_f64(argument, row)?.ok_or_else(|| {
                                DataFusionError::Plan(
                                    "APPROX_PERCENTILE_ESTIMATE requires a percentile"
                                        .to_string(),
                                )
                            })?
                        }
                        None => {
                            return Err(DataFusionError::Plan(
                                "APPROX_PERCENTILE_ESTIMATE requires a percentile".to_string(),
                            ));
                        }
                    };
                    values.push(ScalarValue::Float64(
                        (!numbers.is_empty()).then(|| interpolate(&numbers, percentile)),
                    ));
                }
                column(values)
            }
        }
    }
}

fn column(values: Vec<ScalarValue>) -> Result<ColumnarValue> {
    Ok(ColumnarValue::Array(ScalarValue::iter_to_array(values)?))
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

pub fn udfs() -> Vec<ScalarUDF> {
    let mut functions = Vec::new();
    for reader in [
        StateReader::Estimate { floating: false },
        StateReader::Estimate { floating: true },
        StateReader::Export,
        StateReader::Import,
        StateReader::TopK,
        StateReader::Percentile,
    ] {
        functions.push(ScalarUDF::new_from_impl(StateReaderUdf { reader }));
    }
    functions
}

pub fn udafs() -> Vec<AggregateUDF> {
    let mut functions: Vec<AggregateUDF> = Vec::new();
    for kind in ["hll", "datasketches_hll"] {
        // `HLL_EXPORT`/`HLL_IMPORT` are the only pair that converts a state
        // between BINARY and OBJECT, so only the `hll` family has them.
        let roles: &[(DistinctRole, bool)] = if kind == "hll" {
            &[
                (DistinctRole::Count, false),
                (DistinctRole::Accumulate, false),
                (DistinctRole::Combine, false),
                (DistinctRole::Estimate, false),
                (DistinctRole::Export, false),
                (DistinctRole::Import, false),
            ]
        } else {
            &[
                (DistinctRole::Count, true),
                (DistinctRole::Accumulate, false),
                (DistinctRole::Combine, false),
                (DistinctRole::Estimate, true),
            ]
        };
        for &(role, floating) in roles {
            functions.push(AggregateUDF::new_from_impl(DistinctUdaf {
                function: DistinctAgg {
                    kind,
                    role,
                    floating,
                },
            }));
        }
    }
    for role in [
        MinHashRole::MinHash,
        MinHashRole::Combine,
        MinHashRole::Similarity,
    ] {
        functions.push(AggregateUDF::new_from_impl(MinHashUdaf { role }));
    }
    for role in [
        TopKRole::TopK,
        TopKRole::Accumulate,
        TopKRole::Combine,
        TopKRole::Estimate,
    ] {
        functions.push(AggregateUDF::new_from_impl(TopKUdaf { role }));
    }
    for role in [
        PercentileRole::ApproxPercentile,
        PercentileRole::Accumulate,
        PercentileRole::Combine,
        PercentileRole::Estimate,
    ] {
        functions.push(AggregateUDF::new_from_impl(PercentileUdaf { role }));
    }
    functions
}

/// The Snowflake shape a sketch aggregate returns where Arrow's own type is not
/// already the shape the wire reports.
pub fn aggregate_type(name: &str) -> Option<SnowflakeType> {
    Some(match name.to_ascii_lowercase().as_str() {
        // The exported HLL state is an OBJECT; the plain state is BINARY, which
        // Arrow already reports.
        "sf_agg_hll_export" | "sf_agg_dsk_hll_export" | "sf_hll_export" => SnowflakeType::Object,
        "sf_agg_minhash" | "sf_agg_minhash_combine" => SnowflakeType::Object,
        "sf_agg_approx_top_k" | "sf_agg_approx_top_k_estimate" | "sf_approx_top_k_estimate" => {
            SnowflakeType::Array
        }
        "sf_agg_approx_top_k_accumulate" | "sf_agg_approx_top_k_combine" => SnowflakeType::Object,
        "sf_agg_approx_percentile_accumulate" | "sf_agg_approx_percentile_combine" => {
            SnowflakeType::Object
        }
        _ => return None,
    })
}
