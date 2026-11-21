//! `sf_sample` — deterministic per-row sampling for `SAMPLE` / `TABLESAMPLE`.
//!
//! Snowflake's `SAMPLE` picks rows with a probability that is stable for a given
//! `SEED`; the emulator reproduces that by hashing the seed together with the
//! row's own values and mapping the hash into `[0, 1)`:
//!
//! ```sql
//! SELECT * FROM t WHERE sf_sample(42, t.a, t.b) < 0.1
//! ```
//!
//! The value depends only on the seed and the row, so repeated queries with the
//! same seed sample the same rows, while a change to a row's data can move it in
//! or out of the sample — the same property Snowflake documents for its own
//! sampling (`sql-reference/constructs/sample`).

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// Name of the sampling function the rewrite injects.
pub const SAMPLE_FUNCTION: &str = "sf_sample";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SampleUdf;

impl ScalarUDFImpl for SampleUdf {
    fn name(&self) -> &str {
        SAMPLE_FUNCTION
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let columnar = ColumnarValue::values_to_arrays(&args.args)?;
        let seed = columnar
            .first()
            .map(|array| hash_seed(array))
            .unwrap_or_default();
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut hash = seed;
            for array in columnar.iter().skip(1) {
                let text = array_value_to_string(array, row).unwrap_or_default();
                hash = fnv1a(hash, text.as_bytes());
                // A separator keeps ("ab", "c") and ("a", "bc") distinct.
                hash = fnv1a(hash, &[0xff]);
            }
            // FNV-1a leaves neighbouring inputs correlated in the high bits, so
            // the hash is avalanched before taking the top 53 bits.
            out.push((avalanche(hash) >> 11) as f64 / (1u64 << 53) as f64);
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(out)) as ArrayRef))
    }
}

/// One seed value for the whole batch; the rewrite passes a literal.
fn hash_seed(array: &ArrayRef) -> u64 {
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>()
        && let Some(value) = values.iter().next().flatten()
    {
        return fnv1a(0xcbf2_9ce4_8422_2325, &value.to_le_bytes());
    }
    let text = array
        .is_empty()
        .then(String::new)
        .unwrap_or_else(|| array_value_to_string(array, 0).unwrap_or_default());
    fnv1a(0xcbf2_9ce4_8422_2325, text.as_bytes())
}

/// MurmurHash3's 64-bit finalizer: spreads differences across all bits so the
/// top 53 bits behave like a uniform sample of a row's hash.
fn avalanche(mut hash: u64) -> u64 {
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    hash ^= hash >> 33;
    hash
}

fn fnv1a(seed: u64, bytes: &[u8]) -> u64 {
    let mut hash = seed;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    hash
}

pub fn udfs() -> Vec<ScalarUDF> {
    vec![ScalarUDF::from(SampleUdf)]
}
