//! Small behaviors clients depend on: wildcard result types through table
//! aliases, and missing relations reported as missing.
use bicdb_core::{BicDb, BicDbError, DbConfig};
use bicdb_sql::{SqlError, SqlSession, SqlValue};

fn session_db() -> (tempfile::TempDir, BicDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    (dir, db)
}

#[test]
fn postgres_timeout_settings_use_integral_milliseconds_and_canonical_display() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    for (input, expected) in [
        ("2000", "2s"),
        ("120000", "2min"),
        ("0010", "8ms"),
        ("0x10", "16ms"),
        ("0x1.8p1ms", "3ms"),
        (".5ms", "0"),
        ("2.5ms", "2ms"),
        ("1500us", "2ms"),
        ("500us", "0"),
        ("-0.4ms", "0"),
        ("1e2ms", "100ms"),
        ("1.500500s", "1500ms"),
        (" 2 s ", "2s"),
    ] {
        let assigned = session
            .execute(&format!(
                "SELECT set_config('statement_timeout', '{input}', false)"
            ))
            .unwrap();
        let expected = vec![vec![SqlValue::String(expected.into())]];
        assert_eq!(assigned.rows, expected, "{input}");
        assert_eq!(
            session.execute("SHOW statement_timeout").unwrap().rows,
            expected
        );
    }
    for input in [
        "-1",
        "+.5ms",
        "  .5ms",
        "2S",
        "2 µs",
        "Infinity",
        "1e-320ms",
        "2147483648",
    ] {
        let error = session
            .execute(&format!("SET statement_timeout = '{input}'"))
            .unwrap_err();
        assert_eq!(error.sqlstate(), "22023", "{input}: {error}");
    }
    let catalog = session
        .execute("SELECT setting, unit FROM pg_settings WHERE name = 'statement_timeout'")
        .unwrap();
    assert_eq!(
        catalog.rows,
        vec![vec![
            SqlValue::String("2000".into()),
            SqlValue::String("ms".into())
        ]]
    );
    session.execute("RESET statement_timeout").unwrap();
    assert_eq!(
        session
            .execute("SELECT current_setting('statement_timeout')")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("0".into())]],
    );

    session
        .execute("CREATE ROLE timeout_settings_role")
        .unwrap();
    session
        .execute("ALTER ROLE timeout_settings_role SET statement_timeout TO '90000'")
        .unwrap();
    assert_eq!(
        session
            .execute("ALTER ROLE timeout_settings_role SET statement_timeout TO '2S'")
            .unwrap_err()
            .sqlstate(),
        "22023"
    );
    drop(session);
    assert_eq!(
        bicdb_sql::role_session_settings(&db, "timeout_settings_role").unwrap(),
        vec![("statement_timeout".into(), "90s".into())]
    );
}

#[test]
fn postgres_length_resolves_typed_signatures() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    for (sql, signature) in [
        ("SELECT length(42)", "length(integer)"),
        (
            "SELECT pg_catalog.length(NULL::int)",
            "pg_catalog.length(integer)",
        ),
        ("SELECT length(ARRAY[42])", "length(integer[])"),
        (
            "SELECT length(n) FROM (VALUES (NULL::integer)) AS v(n)",
            "length(integer)",
        ),
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), "42883", "{sql}");
        assert!(
            error
                .to_string()
                .contains(&format!("function {signature} does not exist")),
            "{sql}: {error}"
        );
    }

    for (sql, expected) in [
        ("SELECT length('é文'::text)", SqlValue::Int(2)),
        ("SELECT length('é '::varchar)", SqlValue::Int(2)),
        ("SELECT length('é  '::char(5))", SqlValue::Int(1)),
        ("SELECT length('é文'::name)", SqlValue::Int(2)),
        ("SELECT length(decode('c3a9', 'hex'))", SqlValue::Int(2)),
        ("SELECT length(B'101')", SqlValue::Int(3)),
        ("SELECT length(B'101'::varbit)", SqlValue::Int(3)),
        ("SELECT length(NULL)", SqlValue::Null),
        ("SELECT length(NULL::text)", SqlValue::Null),
        ("SELECT length(NULL::bytea)", SqlValue::Null),
        ("SELECT length(NULL::bit)", SqlValue::Null),
        ("SELECT length('a b'::tsvector)", SqlValue::Int(2)),
        ("SELECT length('[(0,0),(3,4)]'::lseg)", SqlValue::Float(5.0)),
        ("SELECT pg_catalog.length(NULL::tsvector)", SqlValue::Null),
        ("SELECT length(NULL::lseg)", SqlValue::Null),
    ] {
        assert_eq!(
            session.execute(sql).unwrap().rows,
            vec![vec![expected]],
            "{sql}"
        );
    }

    session
        .execute(
            "CREATE TABLE length_inputs (doc tsvector, line lseg, route path);
             INSERT INTO length_inputs VALUES ($$'a b':1,2 'a b':3 q$$,
                 '[(0,0),(3,4)]', '[(0,0),(3,4),(6,0)]')",
        )
        .unwrap();
    let sql = "SELECT length(doc), pg_catalog.length(line), length(route) FROM length_inputs";
    let result = session.execute(sql).unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::Int(2),
            SqlValue::Float(5.0),
            SqlValue::Float(10.0)
        ]]
    );
    let expected_types = ["int4", "float8", "float8"].map(|ty| Some(ty.to_string()));
    assert_eq!(result.column_types, expected_types);

    session
        .execute(
            "CREATE FUNCTION length(n integer) RETURNS integer LANGUAGE SQL AS $$ SELECT n + 1 $$",
        )
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT length(42), length('abc')")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(43), SqlValue::Int(3)]],
    );
    drop(session);
    let described = bicdb_sql::infer_query_result_columns(&db, sql)
        .unwrap()
        .expect("length projection can be described");
    assert_eq!(
        described.into_iter().map(|(_, ty)| ty).collect::<Vec<_>>(),
        expected_types
    );
}

#[test]
fn alias_wildcards_carry_column_types_and_origins() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, amount NUMERIC(10,2), ok BOOLEAN)")
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1, 'a', 1.5, true)")
        .unwrap();
    let expected = ["int4", "text", "numeric", "bool"].map(|ty| Some(ty.to_string()));
    for sql in [
        "SELECT * FROM t",
        "SELECT t.* FROM t",
        "SELECT a.* FROM t a",
    ] {
        let result = session.execute(sql).unwrap();
        assert_eq!(result.column_types, expected, "{sql}");
        assert_eq!(result.column_metadata.len(), 4, "{sql}");
        assert!(
            result
                .column_metadata
                .iter()
                .all(|meta| meta.table_oid != 0),
            "{sql}"
        );
    }
    let joined = session
        .execute("SELECT a.*, b.id AS other FROM t a JOIN t b ON a.id = b.id")
        .unwrap();
    assert_eq!(
        joined.column_types,
        ["int4", "text", "numeric", "bool", "int4"].map(|ty| Some(ty.to_string()))
    );
    drop(session);
    // Describe (before execution) agrees.
    for sql in [
        "SELECT a.* FROM t a",
        "SELECT a.*, b.id AS other FROM t a JOIN t b ON a.id = b.id",
    ] {
        let described = bicdb_sql::infer_query_result_columns(&db, sql)
            .unwrap()
            .unwrap_or_else(|| panic!("no columns described for {sql}"));
        assert_eq!(
            described[..4]
                .iter()
                .map(|(_, ty)| ty.clone())
                .collect::<Vec<_>>(),
            expected.to_vec(),
            "{sql}"
        );
        assert_eq!(
            described.len(),
            if sql.contains("JOIN") { 5 } else { 4 },
            "{sql}"
        );
    }
}

#[test]
fn queries_on_missing_tables_report_the_table_missing() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    for sql in [
        "SELECT count(*) FROM nope",
        "SELECT id FROM nope WHERE id = 1",
        "SELECT * FROM nope",
    ] {
        let error = session.execute(sql).unwrap_err();
        assert!(
            matches!(
                &error,
                SqlError::BicDb(BicDbError::CollectionNotFound(_)) | SqlError::InvalidCollection(_)
            ),
            "{sql}: {error:?}"
        );
        assert_eq!(error.sqlstate(), "42P01", "{sql}");
    }
}

/// `top` is not a reserved word: a column, parameter or loop bound named
/// `top` must not be read as a `TOP n` row-limit clause.
#[test]
fn identifier_named_top_is_not_a_select_top_clause() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE ranking (id INT PRIMARY KEY, top INT, score INT)")
        .unwrap();
    session
        .execute("INSERT INTO ranking VALUES (1, 5, 10), (2, 5, 20), (3, 7, 30)")
        .unwrap();
    let int = |value: i64| bicdb_sql::SqlValue::Int(value);
    for (sql, expected) in [
        (
            "SELECT top FROM ranking ORDER BY id",
            vec![vec![int(5)], vec![int(5)], vec![int(7)]],
        ),
        (
            "SELECT top, score FROM ranking WHERE id = 3",
            vec![vec![int(7), int(30)]],
        ),
        (
            "SELECT DISTINCT top FROM ranking ORDER BY top",
            vec![vec![int(5)], vec![int(7)]],
        ),
        (
            "SELECT ALL top FROM ranking WHERE id = 1",
            vec![vec![int(5)]],
        ),
        (
            "SELECT DISTINCT ON (top) top FROM ranking ORDER BY top",
            vec![vec![int(5)], vec![int(7)]],
        ),
        ("select Top from ranking where id = 2", vec![vec![int(5)]]),
        (
            "SELECT top + 1 FROM ranking WHERE id = 1",
            vec![vec![int(6)]],
        ),
        (
            "SELECT r.top FROM ranking r WHERE r.id = 1",
            vec![vec![int(5)]],
        ),
    ] {
        assert_eq!(session.execute(sql).unwrap().rows, expected, "{sql}");
    }
    // The result column keeps the identifier's folded name.
    assert_eq!(
        session
            .execute("SELECT top FROM ranking WHERE id = 1")
            .unwrap()
            .columns,
        vec!["top".to_string()]
    );
    // Literals and comments that merely contain the word are untouched.
    assert_eq!(
        session
            .execute("SELECT /* top */ 'select top' FROM ranking WHERE id = 1")
            .unwrap()
            .rows,
        vec![vec![bicdb_sql::SqlValue::String("select top".into())]]
    );

    session
        .execute(
            "CREATE FUNCTION top_sum(top int) RETURNS int LANGUAGE plpgsql AS $$
             DECLARE total int := 0;
             BEGIN
                 FOR j IN 1 .. top LOOP total := total + j; END LOOP;
                 RETURN total + top;
             END $$",
        )
        .unwrap();
    assert_eq!(
        session.execute("SELECT top_sum(4)").unwrap().rows,
        vec![vec![int(14)]]
    );
    // TOP is not row-limit syntax in this profile.
    assert!(session.execute("SELECT TOP 1 id FROM ranking").is_err());
}

#[test]
fn postgres_concat_operator_rejects_two_declared_numeric_operands() {
    let (_dir, mut db) = session_db();
    let error = bicdb_sql::SqlEngine::new(&db)
        .execute("SELECT 3 || 4.0")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "42883");

    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE concat_operands (i integer, n numeric)")
        .unwrap();
    for sql in [
        "SELECT 3 || 4.0",
        "SELECT NULL::integer || 4.0",
        "SELECT 3 || NULL::numeric WHERE false",
        "SELECT i || n FROM concat_operands",
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), "42883", "{sql}");
        assert!(
            error
                .to_string()
                .contains("operator does not exist: integer || numeric"),
            "{sql}: {error}"
        );
    }

    for (sql, expected) in [
        ("SELECT 'a' || 'b'", "ab"),
        ("SELECT 3 || 'b'", "3b"),
        ("SELECT 'a'::text || 4", "a4"),
        ("SELECT B'101' || B'01'", "10101"),
        (
            "SELECT encode(decode('aa', 'hex') || decode('bb', 'hex'), 'hex')",
            "aabb",
        ),
        (
            "SELECT array_to_string(ARRAY[1,2] || ARRAY[3], ',')",
            "1,2,3",
        ),
        ("SELECT ('a'::tsvector || 'b'::tsvector)::text", "'a' 'b'"),
    ] {
        assert_eq!(
            session.execute(sql).unwrap().rows[0][0].to_cell(),
            expected,
            "{sql}"
        );
    }
    assert_eq!(
        session.execute("SELECT 'a' || NULL").unwrap().rows,
        vec![vec![bicdb_sql::SqlValue::Null]],
    );

    session
        .execute("CREATE FUNCTION public.join_numeric(a integer, b numeric) RETURNS text LANGUAGE SQL AS $$ SELECT 'custom'::text $$")
        .unwrap();
    session
        .execute("CREATE OPERATOR public.|| (LEFTARG = integer, RIGHTARG = numeric, FUNCTION = public.join_numeric)")
        .unwrap();
    assert_eq!(
        session.execute("SELECT 3 || 4.0").unwrap().rows[0][0].to_cell(),
        "custom"
    );
}
