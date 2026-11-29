use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

#[test]
fn postgres_money_integer_division_truncates_signed_cents() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute(
            "SELECT '878.08'::money / 11::bigint,
                    '878.08'::money / 11::int,
                    '878.08'::money / 11::smallint,
                    '-878.08'::money / -11::int,
                    '878.08'::money / -11::int,
                    '-0.01'::money / 2,
                    '878.08'::money / 11::float8,
                    '92233720368547758.07'::money / 2::bigint,
                    '-92233720368547758.08'::money / '-9223372036854775808'::bigint",
        )
        .unwrap();
    assert_eq!(result.column_types, vec![Some("money".into()); 9]);
    assert_eq!(
        result.rows,
        vec![[
            "79.82",
            "79.82",
            "79.82",
            "79.82",
            "-79.82",
            "0.00",
            "79.83",
            "46116860184273879.03",
            "0.01"
        ]
        .map(|value| SqlValue::String(value.into()))
        .to_vec()]
    );
    let nulls = session
        .execute("SELECT '1'::money / NULL::int8, NULL::money / 0::int8")
        .unwrap();
    assert_eq!(nulls.rows, vec![vec![SqlValue::Null, SqlValue::Null]]);
    for integer_type in ["int2", "int4", "int8"] {
        let zero = session
            .execute(&format!("SELECT '1'::money / 0::{integer_type}"))
            .unwrap_err();
        assert_eq!(zero.sqlstate(), "22012");
        let overflow = session
            .execute(&format!(
                "SELECT '-92233720368547758.08'::money / -1::{integer_type}"
            ))
            .unwrap_err();
        assert_eq!(overflow.sqlstate(), "22P01");
    }
}
