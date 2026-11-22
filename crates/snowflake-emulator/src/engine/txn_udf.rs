//! `SYSTEM$ABORT_TRANSACTION` (`sql-reference/functions/system_abort_transaction`).
//!
//! Aborting is a side effect of evaluating the function, so it is registered as
//! `Volatile`: the optimizer must not fold a call away or reuse its value. The
//! function answers with the same one-row TEXT message a live account does:
//! `Aborted transaction id: <id>` when it aborted something, and
//! `Could not abort txn: <id>` when there was nothing to abort — the id is
//! unknown, the transaction has ended, or it was aborted already.
//!
//! The emulator has no privilege model, so the one restriction it keeps is the
//! one every session can see: a transaction is only aborted by a session with
//! the same user that started it.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::catalog::TxnRegistry;

const NAME: &str = "system$abort_transaction";

pub(crate) fn abort_transaction_udf(registry: Arc<TxnRegistry>, user: &str) -> ScalarUDF {
    ScalarUDF::new_from_impl(AbortTransaction {
        registry,
        user: user.to_string(),
    })
}

#[derive(Debug)]
struct AbortTransaction {
    registry: Arc<TxnRegistry>,
    user: String,
}

/// Two sessions of the same user produce the same function: the registry is the
/// app state behind it, not part of its identity.
impl PartialEq for AbortTransaction {
    fn eq(&self, other: &Self) -> bool {
        self.user == other.user
    }
}

impl Eq for AbortTransaction {}

impl std::hash::Hash for AbortTransaction {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.user.hash(state);
    }
}

impl ScalarUDFImpl for AbortTransaction {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: LazyLock<Signature> =
            LazyLock::new(|| Signature::any(1, Volatility::Volatile));
        &SIGNATURE
    }

    fn return_type(&self, _argument_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let argument = args.args.first().ok_or_else(|| {
            DataFusionError::Plan("SYSTEM$ABORT_TRANSACTION expects one argument".to_string())
        })?;
        let id = transaction_id(argument)?;
        let message = self.abort(id);
        Ok(match argument {
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::Utf8(Some(message))),
            ColumnarValue::Array(array) => {
                let values = vec![Some(message); array.len()];
                ColumnarValue::Array(Arc::new(StringArray::from(values)) as ArrayRef)
            }
        })
    }
}

impl AbortTransaction {
    fn abort(&self, id: i64) -> String {
        let Some(record) = self.registry.by_id(id) else {
            return format!("Could not abort txn: {id}");
        };
        if record.user != self.user || !record.abort() {
            return format!("Could not abort txn: {id}");
        }
        format!("Aborted transaction id: {id}")
    }
}

/// The transaction id argument.
///
/// A live account accepts a numeric id; the emulator's number literals arrive as
/// `Int64` or `Decimal128` depending on the SQL text, so both are accepted, and
/// so is the id as a string (which is what `LAST_TRANSACTION()` returns, and what
/// a client pastes back in).
fn transaction_id(argument: &ColumnarValue) -> DfResult<i64> {
    let scalar = match argument {
        ColumnarValue::Scalar(scalar) => scalar,
        ColumnarValue::Array(_) => {
            return Err(DataFusionError::Plan(
                "SYSTEM$ABORT_TRANSACTION expects a constant transaction id".to_string(),
            ));
        }
    };
    let text = match scalar {
        ScalarValue::Int8(Some(value)) => value.to_string(),
        ScalarValue::Int16(Some(value)) => value.to_string(),
        ScalarValue::Int32(Some(value)) => value.to_string(),
        ScalarValue::Int64(Some(value)) => value.to_string(),
        ScalarValue::UInt8(Some(value)) => value.to_string(),
        ScalarValue::UInt16(Some(value)) => value.to_string(),
        ScalarValue::UInt32(Some(value)) => value.to_string(),
        ScalarValue::UInt64(Some(value)) => value.to_string(),
        ScalarValue::Decimal128(Some(value), _, 0) => value.to_string(),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value.clone(),
        _ => {
            return Err(DataFusionError::Plan(
                "SYSTEM$ABORT_TRANSACTION expects a transaction id".to_string(),
            ));
        }
    };
    text.trim()
        .parse::<i64>()
        .map_err(|_| DataFusionError::Plan(format!("'{text}' is not a transaction id")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_integer_or_text_id_is_accepted() {
        assert_eq!(
            transaction_id(&ColumnarValue::Scalar(ScalarValue::Int64(Some(7)))).unwrap(),
            7
        );
        assert_eq!(
            transaction_id(&ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                "1795327919291000000".to_string()
            ))))
            .unwrap(),
            1795327919291000000
        );
        assert!(
            transaction_id(&ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                "not an id".to_string()
            ))))
            .is_err()
        );
        assert!(
            transaction_id(&ColumnarValue::Scalar(ScalarValue::Int64(None))).is_err(),
            "a NULL id aborts nothing"
        );
    }
}
