use bicdb_core::{BicDb, DbConfig};
use bicdb_sql::{infer_query_result_columns_for_describe, SqlSession, SqlValue};

#[test]
fn postgres_ntile_starts_at_the_first_nonnull_bucket_and_keeps_partition_size() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    let sql = "SELECT ntile(v) OVER w, ntile(v) OVER (w ROWS BETWEEN CURRENT ROW AND CURRENT ROW)
               FROM (VALUES (1,NULL::int),(2,NULL),(3,2),(4,0),(5,3),(6,1),(7,-1),(8,NULL)) t(i,v)
               WINDOW w AS (ORDER BY i) ORDER BY i";
    let result = session.execute(sql).unwrap();
    assert_eq!(
        result.rows,
        [
            None,
            None,
            Some(1),
            Some(1),
            Some(1),
            Some(1),
            Some(2),
            Some(2)
        ]
        .map(|value| vec![value.map_or(SqlValue::Null, SqlValue::Int); 2])
    );
    assert_eq!(
        result.column_types,
        [Some("int4".into()), Some("int4".into())]
    );

    let result = session
        .execute(
            "SELECT ntile(CASE WHEN i=1 THEN 2 ELSE 1/(i-i) END) OVER (ORDER BY i)
                  FROM (VALUES (1),(2),(3),(4),(5)) t(i) ORDER BY i",
        )
        .unwrap();
    assert_eq!(
        result.rows,
        [1, 1, 1, 2, 2].map(|value| vec![SqlValue::Int(value)])
    );
    let result = session
        .execute(
            "SELECT ntile(v) OVER (PARTITION BY g ORDER BY i)
                  FROM (VALUES (1,1,NULL::int),(1,2,9),(1,3,0),(2,1,1),(2,2,2),(3,1,NULL)) t(g,i,v)
                  ORDER BY g,i",
        )
        .unwrap();
    assert_eq!(
        result.rows,
        [None, Some(1), Some(2), Some(1), Some(1), None]
            .map(|value| vec![value.map_or(SqlValue::Null, SqlValue::Int)])
    );
}

#[test]
fn postgres_ntile_binds_integer_and_reports_stock_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    let valid =
        "SELECT pg_catalog.ntile('0x2') OVER (), ntile(2::smallint) OVER (), ntile(NULL) OVER ()";
    let result = session.execute(valid).unwrap();
    assert_eq!(
        result.rows,
        [vec![SqlValue::Int(1), SqlValue::Int(1), SqlValue::Null]]
    );
    assert!(session
        .execute("SELECT ntile(0) OVER () WHERE false")
        .unwrap()
        .rows
        .is_empty());
    let empty = session
        .execute("SELECT ntile(0) OVER () WHERE NULL::boolean")
        .unwrap();
    assert!(empty.rows.is_empty());
    assert_eq!(empty.column_types, [Some("int4".into())]);
    session
        .execute("CREATE DOMAIN bucket_count AS integer")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT ntile(2::bucket_count) OVER ()")
            .unwrap()
            .rows,
        [vec![SqlValue::Int(1)]]
    );

    for (sql, code) in [
        ("SELECT ntile(0) OVER ()", "22014"),
        ("SELECT ntile(0) OVER () WHERE true", "22014"),
        ("SELECT ntile(-1) OVER ()", "22014"),
        ("SELECT ntile(2::bigint) OVER ()", "42883"),
        ("SELECT ntile(2147483648) OVER ()", "42883"),
        ("SELECT ntile(NULL::bigint) OVER () WHERE false", "42883"),
        ("SELECT ntile(2.0) OVER ()", "42883"),
        ("SELECT ntile(2::float8) OVER ()", "42883"),
        ("SELECT ntile(2::oid) OVER ()", "42883"),
        ("SELECT ntile('2'::text) OVER ()", "42883"),
        ("SELECT ntile(true) OVER ()", "42883"),
        ("SELECT ntile() OVER ()", "42883"),
        ("SELECT ntile(1,2) OVER ()", "42883"),
        ("SELECT ntile('2147483648') OVER ()", "22003"),
        ("SELECT ntile('x') OVER () WHERE false", "22P02"),
        ("SELECT ntile(1)", "42809"),
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), code, "{sql}: {error}");
    }
    drop(session);
    let description = infer_query_result_columns_for_describe(&db, valid)
        .unwrap()
        .expect("NTILE descriptions are static");
    assert!(description
        .iter()
        .all(|(_, kind)| kind.as_deref() == Some("int4")));
}
