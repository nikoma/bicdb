use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

#[test]
fn to_json_encodes_timestamps_with_postgres_json_syntax() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("SET DateStyle = 'German, DMY'; SET TIME ZONE 'Australia/Adelaide'")
        .unwrap();
    let result = session
        .execute(
            "SELECT to_jsonb(timestamp '2014-05-28 12:22:35.614298'),
                    to_json(timestamptz '2014-05-28 12:22:35.614298-04'),
                    pg_catalog.to_jsonb(timestamptz '2014-05-28 12:22:35.614298 America/New_York')",
        )
        .unwrap();
    assert_eq!(
        result
            .column_types
            .iter()
            .map(Option::as_deref)
            .collect::<Vec<_>>(),
        [Some("jsonb"), Some("json"), Some("jsonb")],
    );
    assert_eq!(
        result.rows[0]
            .iter()
            .map(SqlValue::to_cell)
            .collect::<Vec<_>>(),
        [
            r#""2014-05-28T12:22:35.614298""#,
            r#""2014-05-29T01:52:35.614298+09:30""#,
            r#""2014-05-29T01:52:35.614298+09:30""#,
        ],
    );
    session.execute("SET TIME ZONE -8").unwrap();
    let result = session
        .execute(
            "SELECT to_jsonb(timestamptz '2014-05-28 12:22:35.614298-04'),
                    to_json(timestamp '2000-01-01 00:00 BC'),
                    to_jsonb(timestamptz 'infinity'), to_json(timestamp '-infinity')",
        )
        .unwrap();
    assert_eq!(
        result.rows[0]
            .iter()
            .map(SqlValue::to_cell)
            .collect::<Vec<_>>(),
        [
            r#""2014-05-28T08:22:35.614298-08:00""#,
            r#""2000-01-01T00:00:00 BC""#,
            r#""infinity""#,
            r#""-infinity""#,
        ],
    );
}

#[test]
fn to_json_encodes_typed_columns_and_keeps_text_and_json_input() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "SET DateStyle = 'Postgres, MDY';
             SET TIME ZONE 'Australia/Adelaide';
             CREATE TABLE rendered_dates(ts timestamp, z timestamptz, t text, j json)",
        )
        .unwrap();
    session
        .execute(
            r#"INSERT INTO rendered_dates VALUES (
                timestamp '2020-01-02 03:04:05.100',
                timestamptz '2000-01-01 09:30:00+09:30',
                '2020-01-02 03:04:05',
                '{"b":1,   "a":2, "b":3}'
            )"#,
        )
        .unwrap();
    session.execute("SET TIME ZONE 'UTC'").unwrap();
    let result = session
        .execute(
            "SELECT to_json(ts), to_jsonb(z), to_jsonb(t), to_json(j), to_json(NULL::timestamp)
             FROM rendered_dates",
        )
        .unwrap();
    assert_eq!(
        result.rows[0]
            .iter()
            .map(SqlValue::to_cell)
            .collect::<Vec<_>>(),
        [
            r#""2020-01-02T03:04:05.1""#,
            r#""2000-01-01T00:00:00+00:00""#,
            r#""2020-01-02 03:04:05""#,
            r#"{"b":1,   "a":2, "b":3}"#,
            "",
        ],
    );
    assert_eq!(result.rows[0][4], SqlValue::Null);
}
