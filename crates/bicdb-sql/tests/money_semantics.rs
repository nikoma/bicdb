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

#[test]
fn money_comparisons_adopt_unknown_literals_and_keep_explicit_types() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE money_comparison (id int PRIMARY KEY, m money, ma money[])")
        .unwrap();
    session.execute("INSERT INTO money_comparison VALUES (1, '$123.00', '{123.00,NULL,-1.00}'), (2,'$124.00','{124.00}'), (3,NULL,NULL)").unwrap();
    let truth = |values: &[bool]| {
        values
            .iter()
            .copied()
            .map(SqlValue::Bool)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        session
            .execute(
                "SELECT m='$123.00', '$123.00'=m, m<>'$124.00', m<='$123.00', m>='$123.00',
                m<'$124.00', '$122.00'<m FROM money_comparison ORDER BY id"
            )
            .unwrap()
            .rows,
        vec![
            truth(&[true, true, true, true, true, true, true]),
            truth(&[false, false, false, false, true, false, true]),
            vec![SqlValue::Null; 7]
        ]
    );

    for indexed in [false, true] {
        if indexed {
            session
                .execute("CREATE INDEX money_comparison_m ON money_comparison(m)")
                .unwrap();
        }
        for sql in [
            "SELECT id FROM money_comparison WHERE m = '$123.00'",
            "SELECT id FROM money_comparison WHERE ('$123.00') = m",
        ] {
            assert_eq!(
                session.execute(sql).unwrap().rows,
                vec![vec![SqlValue::Int(1)]],
                "{sql}"
            );
        }
    }
    assert_eq!(
        session
            .execute("SELECT m=NULL, NULL=m FROM money_comparison ORDER BY id")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Null; 2]; 3]
    );
    assert_eq!(session.execute(
        "SELECT ma='{123.00,NULL,-1.00}', '{123.00,NULL,-1.00}'=ma FROM money_comparison ORDER BY id"
    ).unwrap().rows, vec![truth(&[true,true]),truth(&[false,false]),vec![SqlValue::Null;2]]);
    assert_eq!(
        session
            .execute(
                "SELECT 123::money = E'$123.00', '$123.00' = 123::money, 123::money > '$12.00'"
            )
            .unwrap()
            .rows,
        vec![truth(&[true, true, true])]
    );

    for (sql, state) in [
        (
            "SELECT m = 'bad' FROM money_comparison WHERE false",
            "22P02",
        ),
        (
            "SELECT 'bad' = m FROM money_comparison WHERE false",
            "22P02",
        ),
        (
            "SELECT m = '$123.00'::text FROM money_comparison WHERE false",
            "42883",
        ),
        (
            "SELECT '$123.00'::text = m FROM money_comparison WHERE false",
            "42883",
        ),
        ("SELECT m = 123 FROM money_comparison WHERE false", "42883"),
        (
            "SELECT ma = '{123.00}'::text[] FROM money_comparison WHERE false",
            "42883",
        ),
    ] {
        assert_eq!(session.execute(sql).unwrap_err().sqlstate(), state, "{sql}");
    }
}
