use bicdb_core::{BicDb, DbConfig};
use bicdb_sql::{SqlSession, SqlValue};

#[test]
fn postgres_temp_schema_oid_tracks_allocation_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    let mut run = |sql: &str| {
        session
            .execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let own_sql = "SELECT pg_my_temp_schema()";
    assert_eq!(run(own_sql).rows, [vec![SqlValue::Int(0)]]);
    run("BEGIN");
    run("SAVEPOINT initial_temp");
    run("CREATE TEMP TABLE rolled_back (v integer)");
    assert_ne!(run(own_sql).rows, [vec![SqlValue::Int(0)]]);
    run("ROLLBACK TO initial_temp");
    assert_eq!(run(own_sql).rows, [vec![SqlValue::Int(0)]]);
    run("ROLLBACK");

    run("CREATE TEMP TABLE first_use AS SELECT pg_my_temp_schema() AS captured");
    let oid = run(own_sql);
    assert_eq!(oid.column_types, [Some("oid".to_string())]);
    assert_ne!(oid.rows, [vec![SqlValue::Int(0)]]);
    assert_eq!(run("SELECT captured FROM first_use").rows, oid.rows);
    assert_eq!(
        run("SELECT oid FROM pg_catalog.pg_namespace WHERE oid=pg_my_temp_schema()").rows,
        oid.rows,
    );
    run("DROP TABLE first_use");
    assert_eq!(run(own_sql).rows, oid.rows);

    run("CREATE TEMP TABLE retained (v integer) ON COMMIT DELETE ROWS");
    run("BEGIN");
    run("SAVEPOINT before_discard");
    run("DISCARD TEMP");
    assert_eq!(run(own_sql).rows, oid.rows);
    assert!(run("SELECT relname FROM pg_class WHERE relname='retained'")
        .rows
        .is_empty());
    run("ROLLBACK TO before_discard");
    run("INSERT INTO retained VALUES (1)");
    run("COMMIT");
    assert!(run("SELECT * FROM retained").rows.is_empty());

    run("DISCARD ALL");
    assert_eq!(run(own_sql).rows, oid.rows);
    assert!(run("SELECT relname FROM pg_class WHERE relname='retained'")
        .rows
        .is_empty());
}
