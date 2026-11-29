use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

fn int(value: i64) -> SqlValue {
    SqlValue::Int(value)
}

fn rows(session: &mut SqlSession<'_>, sql: &str) -> Vec<Vec<SqlValue>> {
    session.execute(sql).unwrap().rows
}

#[test]
fn materialized_view_keeps_its_snapshot_until_refresh() {
    let root = tempfile::tempdir().unwrap();
    {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE TABLE src(a int); INSERT INTO src VALUES (1), (2); \
                 CREATE MATERIALIZED VIEW totals AS SELECT count(*) AS n, sum(a) AS s FROM src",
            )
            .unwrap();
        session.execute("INSERT INTO src VALUES (3)").unwrap();
        assert_eq!(
            rows(&mut session, "SELECT n, s FROM totals"),
            vec![vec![int(2), int(3)]]
        );
        let refreshed = session.execute("REFRESH MATERIALIZED VIEW totals").unwrap();
        assert_eq!(
            refreshed.command_tag.as_deref(),
            Some("REFRESH MATERIALIZED VIEW")
        );
        assert_eq!(
            rows(&mut session, "SELECT n, s FROM totals"),
            vec![vec![int(3), int(6)]]
        );
        session.execute("INSERT INTO src VALUES (4)").unwrap();
    }
    // The snapshot is durable.
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        rows(&mut session, "SELECT n FROM totals"),
        vec![vec![int(3)]]
    );
}

#[test]
fn unpopulated_materialized_view_cannot_be_read_or_changed() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE src(a int); INSERT INTO src VALUES (1); \
             CREATE MATERIALIZED VIEW later AS SELECT a FROM src WITH NO DATA",
        )
        .unwrap();
    let error = session.execute("SELECT * FROM later").unwrap_err();
    assert_eq!(error.sqlstate(), "55000");
    session
        .execute("REFRESH MATERIALIZED VIEW later WITH DATA")
        .unwrap();
    assert_eq!(
        rows(&mut session, "SELECT a FROM later"),
        vec![vec![int(1)]]
    );
    session
        .execute("REFRESH MATERIALIZED VIEW later WITH NO DATA")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT * FROM later")
            .unwrap_err()
            .sqlstate(),
        "55000"
    );
    for sql in [
        "INSERT INTO later VALUES (2)",
        "UPDATE later SET a = 2",
        "DELETE FROM later",
    ] {
        assert_eq!(
            session.execute(sql).unwrap_err().sqlstate(),
            "42809",
            "{sql}"
        );
    }
    let error = session
        .execute("REFRESH MATERIALIZED VIEW CONCURRENTLY later")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "0A000");
    let error = session
        .execute("REFRESH MATERIALIZED VIEW src")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "42809");
}

#[test]
fn refresh_requires_ownership_and_rolls_back() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE ROLE reader; CREATE TABLE src(a int); INSERT INTO src VALUES (1); \
             CREATE MATERIALIZED VIEW mv AS SELECT a FROM src; GRANT SELECT ON mv TO reader",
        )
        .unwrap();
    session.execute("INSERT INTO src VALUES (2)").unwrap();
    session.execute("BEGIN").unwrap();
    session.execute("REFRESH MATERIALIZED VIEW mv").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT count(*) FROM mv"),
        vec![vec![int(2)]]
    );
    session.execute("ROLLBACK").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT count(*) FROM mv"),
        vec![vec![int(1)]]
    );
    session.execute("SET ROLE reader").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT count(*) FROM mv"),
        vec![vec![int(1)]]
    );
    let error = session.execute("REFRESH MATERIALIZED VIEW mv").unwrap_err();
    assert_eq!(error.sqlstate(), "42501");
}

#[test]
fn drop_materialized_view_matches_kind_dependencies_and_rollback() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE src(a int);
             INSERT INTO src VALUES (42);
             CREATE MATERIALIZED VIEW stored_rows AS SELECT a FROM src;
             CREATE VIEW projected AS SELECT a FROM stored_rows",
        )
        .unwrap();
    for statement in [
        "DROP VIEW stored_rows",
        "DROP MATERIALIZED VIEW projected",
        "DROP MATERIALIZED VIEW src",
    ] {
        assert_eq!(
            session.execute(statement).unwrap_err().sqlstate(),
            "42809",
            "{statement}"
        );
    }
    assert_eq!(
        session
            .execute("DROP MATERIALIZED VIEW stored_rows")
            .unwrap_err()
            .sqlstate(),
        "2BP01"
    );
    assert_eq!(
        session.execute("DROP TABLE src").unwrap_err().sqlstate(),
        "2BP01"
    );

    session.execute("BEGIN").unwrap();
    assert_eq!(
        session
            .execute("DROP MATERIALIZED VIEW stored_rows CASCADE")
            .unwrap()
            .command_tag
            .as_deref(),
        Some("DROP MATERIALIZED VIEW")
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT to_regclass('stored_rows') IS NULL, to_regclass('projected') IS NULL"
        ),
        [[SqlValue::Bool(true), SqlValue::Bool(true)]]
    );
    session.execute("ROLLBACK").unwrap();
    assert_eq!(rows(&mut session, "SELECT a FROM projected"), [[int(42)]]);

    session.execute("DROP TABLE src CASCADE").unwrap();
    let skipped = session
        .execute("DROP MATERIALIZED VIEW IF EXISTS stored_rows")
        .unwrap();
    assert_eq!(
        skipped.command_tag.as_deref(),
        Some("DROP MATERIALIZED VIEW")
    );
    assert!(skipped.notices.iter().any(|notice| notice
        .message
        .contains("materialized view \"stored_rows\" does not exist")));
}

#[test]
fn schema_cascade_reports_materialized_view_kind() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE SCHEMA mat_scope; CREATE MATERIALIZED VIEW mat_scope.m AS SELECT 1 AS n")
        .unwrap();

    let result = session.execute("DROP SCHEMA mat_scope CASCADE").unwrap();
    assert!(result
        .notices
        .iter()
        .any(|notice| { notice.message == "drop cascades to materialized view mat_scope.m" }));
}
