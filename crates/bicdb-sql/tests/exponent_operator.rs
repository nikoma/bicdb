//! The `^` operator raises to a power, in queries and in PL/pgSQL, as
//! PostgreSQL's power() does.
use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

#[test]
fn exponent_operator_raises_to_a_power() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let row = session
        .execute("SELECT 2 ^ 3, 1 / 10 ^ 2, NULL::numeric ^ 2, 2 ^ 0.5 > 1.41, 2 ^ -1")
        .unwrap()
        .rows
        .remove(0);
    assert_eq!(
        row,
        vec![
            SqlValue::Float(8.0),
            SqlValue::Float(0.01),
            SqlValue::Null,
            SqlValue::Bool(true),
            SqlValue::Float(0.5),
        ]
    );
    assert!(session.execute("SELECT 0 ^ -1").is_err());
    session
        .execute(
            "CREATE FUNCTION smallest(p INT) RETURNS NUMERIC LANGUAGE plpgsql AS $$ \
             DECLARE v NUMERIC; BEGIN SELECT 1/10^p INTO v; RETURN v * 1000; END; $$",
        )
        .unwrap();
    let value = session.execute("SELECT smallest(2)").unwrap().rows[0][0].to_cell();
    assert_eq!(value.parse::<f64>().unwrap(), 10.0);
}

#[test]
fn postgres_float_power_handles_nonfinite_inputs_and_range() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);

    let result = session
        .execute(
            "SELECT power('-2'::float8, 'NaN'::float8), power('NaN'::float8, 0),
                    power(1::float8, 'NaN'::float8), power('NaN'::float8, 'NaN'::float8),
                    power('-1'::float8, 'Infinity'::float8),
                    power('-1'::float8, '-Infinity'::float8),
                    power('-0.1'::float8, 'Infinity'::float8),
                    power('-1.1'::float8, 'Infinity'::float8),
                    power('-0.1'::float8, '-Infinity'::float8),
                    power('-1.1'::float8, '-Infinity'::float8),
                    power('-Infinity'::float8, 'Infinity'::float8),
                    power('-Infinity'::float8, '-Infinity'::float8),
                    pg_catalog.power('-Infinity'::float8, 3),
                    '-Infinity'::float8 ^ '-3'::float8,
                    power(0.5::float8, 1074), power(NULL::float8, 2)",
        )
        .unwrap();
    let row = &result.rows[0];
    let expected = [
        f64::NAN,
        1.0,
        1.0,
        f64::NAN,
        1.0,
        1.0,
        0.0,
        f64::INFINITY,
        f64::INFINITY,
        0.0,
        f64::INFINITY,
        0.0,
        f64::NEG_INFINITY,
        -0.0,
        f64::from_bits(1),
    ];
    for (actual, expected) in row.iter().zip(expected) {
        let SqlValue::Float(value) = actual else {
            panic!("expected a float, got {actual:?}");
        };
        if expected.is_nan() {
            assert!(value.is_nan());
        } else {
            assert_eq!(value.to_bits(), expected.to_bits());
        }
    }
    assert_eq!(row[15], SqlValue::Null);

    for (query, state, message) in [
        (
            "SELECT power('-2'::float8, 0.5)",
            "2201F",
            "non-integer power",
        ),
        (
            "SELECT power(0::float8, '-Infinity'::float8)",
            "2201F",
            "negative power",
        ),
        ("SELECT power(2::float8, 1024)", "22003", "overflow"),
        ("SELECT power(0.5::float8, 1075)", "22003", "underflow"),
        (
            "SELECT x ^ '1e200' FROM (VALUES (2::float8)) AS t(x)",
            "22003",
            "overflow",
        ),
        (
            "SELECT x ^ '1e200' FROM (VALUES (0.5::float8)) AS t(x)",
            "22003",
            "underflow",
        ),
    ] {
        let error = session.execute(query).unwrap_err();
        assert_eq!(error.sqlstate(), state, "{query}");
        assert!(error.to_string().contains(message), "{query}: {error}");
    }
}
