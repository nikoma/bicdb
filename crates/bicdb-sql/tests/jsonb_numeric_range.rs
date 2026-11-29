use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

fn session_db() -> (tempfile::TempDir, BicDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = BicDb::open(dir.path()).unwrap();
    (dir, db)
}

fn assert_numeric_overflow(session: &mut SqlSession<'_>, json: &str) {
    let query = format!("SELECT '{json}'::jsonb");
    let error = session.execute(&query).unwrap_err();
    assert_eq!(error.sqlstate(), "22003", "query: {query}");
    assert!(
        error.to_string().contains("value overflows numeric format"),
        "query: {query}; error: {error}"
    );
}

#[test]
fn json_introspection_binds_unknown_string_literals() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute(
            r#"SELECT jsonb_typeof('{}'), pg_catalog.jsonb_typeof(('[]')),
                      jsonb_typeof('1'), jsonb_typeof('null'), jsonb_typeof(NULL),
                      jsonb_typeof('true'), jsonb_typeof('"s"'),
                      jsonb_array_length('[1,2,3,{"f1":1,"f2":[5,6]},4]'),
                      jsonb_array_length('[]'), jsonb_array_length(NULL),
                      json_array_length('[]'), json_typeof('1e131072'),
                      jsonb_typeof('{"x":"\\u0000"}'::jsonb),
                      json_typeof('{"x":"\u0000"}'::json)"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::String("object".into()),
            SqlValue::String("array".into()),
            SqlValue::String("number".into()),
            SqlValue::String("null".into()),
            SqlValue::Null,
            SqlValue::String("boolean".into()),
            SqlValue::String("string".into()),
            SqlValue::Int(5),
            SqlValue::Int(0),
            SqlValue::Null,
            SqlValue::Int(0),
            SqlValue::String("number".into()),
            SqlValue::String("object".into()),
            SqlValue::String("object".into()),
        ]]
    );

    let with_from = session
        .execute("SELECT val, jsonb_typeof('[1]'), jsonb_array_length('[1,2]') FROM (VALUES (1),(2)) AS s(val) ORDER BY val")
        .unwrap();
    assert_eq!(
        with_from.rows,
        [1, 2].map(|value| vec![
            SqlValue::Int(value),
            SqlValue::String("array".into()),
            SqlValue::Int(2),
        ])
    );

    for (sql, state, message) in [
        (
            r#"SELECT jsonb_array_length('{"f1":1,"f2":[5,6]}')"#,
            "22023",
            "cannot get array length of a non-array",
        ),
        (
            "SELECT jsonb_array_length('4')",
            "22023",
            "cannot get array length of a scalar",
        ),
        (
            "SELECT json_array_length('4')",
            "22023",
            "cannot get array length of a scalar",
        ),
        (
            "SELECT jsonb_array_length('x')",
            "22P02",
            "invalid input syntax for type json",
        ),
        (
            r#"SELECT jsonb_typeof('{"x":"\u0000"}')"#,
            "22P05",
            "unsupported Unicode escape sequence",
        ),
        (
            r#"SELECT (json '{"\u0000":"value"}')::jsonb"#,
            "22P05",
            "unsupported Unicode escape sequence",
        ),
        (
            "SELECT jsonb_typeof('1e131072')",
            "22003",
            "value overflows numeric format",
        ),
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), state, "{sql}");
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
}

#[test]
fn jsonb_numeric_exponent_boundaries_match_postgres_18() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);

    let valid = session
        .execute(
            r#"SELECT
                   jsonb_typeof('1e131071'::jsonb),
                   jsonb_typeof('1e-16383'::jsonb),
                   jsonb_typeof('0e1073741823'::jsonb),
                   '0e1073741823'::jsonb = '0'::jsonb,
                   '1e131071'::jsonb = '10e131070'::jsonb"#,
        )
        .unwrap();
    assert_eq!(
        valid.rows,
        vec![vec![
            SqlValue::String("number".to_string()),
            SqlValue::String("number".to_string()),
            SqlValue::String("number".to_string()),
            SqlValue::Bool(true),
            SqlValue::Bool(true),
        ]]
    );

    for value in [
        "1e131072",
        "1e-16384",
        "0e1073741824",
        "1e999999999999999999999999",
        "0e999999999999999999999999",
    ] {
        assert_numeric_overflow(&mut session, value);
    }
}

#[test]
fn jsonb_numeric_digit_and_scale_boundaries_are_checked_without_expansion() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);

    let max_integer = "9".repeat(131_072);
    let max_fraction = format!("0.{}1", "0".repeat(16_382));
    for value in [&max_integer, &max_fraction] {
        let result = session
            .execute(&format!("SELECT jsonb_typeof('{value}'::jsonb)"))
            .unwrap();
        assert_eq!(
            result.rows,
            vec![vec![SqlValue::String("number".to_string())]]
        );
    }

    let oversized_integer = format!("1{}", "0".repeat(131_072));
    let oversized_fraction = format!("0.{}1", "0".repeat(16_383));
    let oversized_zero_scale = format!("1.{}", "0".repeat(16_384));
    for value in [
        &oversized_integer,
        &oversized_fraction,
        &oversized_zero_scale,
    ] {
        assert_numeric_overflow(&mut session, value);
    }
}

#[test]
fn jsonb_numeric_validation_is_recursive_and_json_remains_distinct() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let huge = "1e999999999999999999999999";

    let json = session
        .execute(&format!(
            "SELECT json_typeof('{huge}'::json), json_typeof('{{\"nested\":[{huge}]}}'::json)"
        ))
        .unwrap();
    assert_eq!(
        json.rows,
        vec![vec![
            SqlValue::String("number".to_string()),
            SqlValue::String("object".to_string()),
        ]]
    );

    assert_numeric_overflow(&mut session, r#"{"outer":[1,{"nested":1e131072}]}"#);

    let cast_from_json = session
        .execute(&format!("SELECT ('{huge}'::json)::jsonb"))
        .unwrap_err();
    assert_eq!(cast_from_json.sqlstate(), "22003");

    session
        .execute("CREATE TABLE jsonb_documents (id bigint PRIMARY KEY, document jsonb)")
        .unwrap();
    let insert = session
        .execute(&format!(
            "INSERT INTO jsonb_documents (id, document) VALUES (1, '{{\"n\":{huge}}}')"
        ))
        .unwrap_err();
    assert_eq!(insert.sqlstate(), "22003", "{insert:?}");
}
