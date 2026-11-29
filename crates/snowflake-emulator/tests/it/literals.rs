//! Which type a numeric literal has — the digits it was written with.
//!
//! `data-types-numeric` states the rule ("Numeric constants"): the type is a
//! `NUMBER` whose precision is the digits written and whose scale is the digits
//! after the point, and the docs' own `SYSTEM$TYPEOF` examples print it
//! (`functions/system_typeof`): `1` is `NUMBER(1,0)`, `10000` is `NUMBER(5,0)`,
//! `1e10` is `NUMBER(11,0)`. Every expectation here was also confirmed on a live
//! account, which is where the two details come from that the pages leave out:
//! a trailing zero in the fraction is padding (`1.0` is `NUMBER(1,0)`, `2.50` is
//! `NUMBER(2,1)`) and a literal that no `NUMBER` can hold is a `FLOAT`
//! (`1e40`, `0.000000000000000000000000000000000000001`).
//!
//! The type matters twice: `cursor.description` reports it, and it is the input
//! to every arithmetic and `CASE` rule, so `1.0 + 1` is `NUMBER(2,0)` rather
//! than a two-decimal result. The wire form is asserted in
//! `tests/connector/test_core_compat.py`; this module keeps the values, the
//! `SYSTEM$TYPEOF` string and the range error.

use crate::common::{Harness, rows};

#[tokio::test]
async fn a_literal_is_typed_by_the_digits_it_was_written_with() {
    let mut harness = Harness::new().await;
    for (literal, data_type, value) in [
        ("1", "NUMBER(1,0)[SB1]", "1"),
        ("10000", "NUMBER(5,0)[SB2]", "10000"),
        ("0", "NUMBER(1,0)[SB1]", "0"),
        (
            "9223372036854775807",
            "NUMBER(19,0)[SB8]",
            "9223372036854775807",
        ),
        // A trailing zero in the fraction is padding, not a digit.
        ("1.0", "NUMBER(1,0)[SB1]", "1"),
        ("2.50", "NUMBER(2,1)[SB1]", "2.5"),
        ("1000.00", "NUMBER(4,0)[SB2]", "1000"),
        ("0.0", "NUMBER(1,0)[SB1]", "0"),
        ("-2.50", "NUMBER(2,1)[SB1]", "-2.5"),
        // A leading zero before the point counts (`0.5` is `NUMBER(2,1)`).
        ("0.1", "NUMBER(2,1)[SB1]", "0.1"),
        ("0.01", "NUMBER(3,2)[SB1]", "0.01"),
        ("12.3", "NUMBER(3,1)[SB1]", "12.3"),
        ("0.0000000000001", "NUMBER(14,13)[SB1]", "0.0000000000001"),
        // An exponent is written positionally first.
        ("1e3", "NUMBER(4,0)[SB2]", "1000"),
        ("1e10", "NUMBER(11,0)[SB8]", "10000000000"),
        ("1.5e3", "NUMBER(4,0)[SB2]", "1500"),
        ("1.35e-10", "NUMBER(13,12)[SB2]", "0.000000000135"),
        // No `NUMBER` can hold these, so Snowflake types them `FLOAT`.
        ("1e40", "FLOAT[DOUBLE]", "1e40"),
        (
            "0.000000000000000000000000000000000000001",
            "FLOAT[DOUBLE]",
            "1e-39",
        ),
    ] {
        let result = harness.exec(&format!("SELECT {literal}")).await;
        assert_eq!(
            rows(&result),
            vec![vec![value.to_string()]],
            "SELECT {literal}"
        );
        let result = harness
            .exec(&format!("SELECT SYSTEM$TYPEOF({literal})"))
            .await;
        assert_eq!(
            rows(&result),
            vec![vec![data_type.to_string()]],
            "SYSTEM$TYPEOF({literal})"
        );
    }
}

#[tokio::test]
async fn the_literal_type_is_the_input_to_arithmetic() {
    let mut harness = Harness::new().await;
    for (expression, data_type, value) in [
        // `2.50` is `NUMBER(2,1)`, so `*` sees scale 1: `L1+L2` leading digits
        // and the larger scale.
        ("2.50 * 2", "NUMBER(3,1)[SB1]", "5.0"),
        // `1.0` is `NUMBER(1,0)`, not a one-digit value with a fraction.
        ("1.0 + 1", "NUMBER(2,0)[SB1]", "2"),
        // Integer division keeps the documented `NUMBER(7,6)` shape.
        ("1 / 2", "NUMBER(7,6)[SB1]", "0.500000"),
    ] {
        let result = harness
            .exec(&format!("SELECT SYSTEM$TYPEOF({expression})"))
            .await;
        assert_eq!(
            rows(&result),
            vec![vec![data_type.to_string()]],
            "SYSTEM$TYPEOF({expression})"
        );
        let result = harness.exec(&format!("SELECT {expression}")).await;
        assert_eq!(rows(&result), vec![vec![value.to_string()]], "{expression}");
    }
}

#[tokio::test]
async fn a_literal_too_large_for_a_number_is_rejected() {
    let mut harness = Harness::new().await;
    // `001067`, Snowflake's "integer literal is out of representable range".
    let error = match harness
        .try_exec("SELECT 999999999999999999999999999999999999999")
        .await
    {
        Ok(result) => panic!("accepted, returned {:?}", rows(&result)),
        Err(error) => error,
    };
    assert_eq!(error.code(), "001067", "{error}");
    let message = error.to_string();
    assert!(message.contains("out of representable range"), "{message}");
}
