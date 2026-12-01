//! PostgreSQL parity for multi-dimensional array subscripts, planner/resource
//! settings, relation comments, catalog privileges, ts_headline overloads,
//! SQL regular expressions (SIMILAR TO), pg_notify and function call forms
//! (named arguments, OUT parameters, VARIADIC). Expected values are the ones
//! PostgreSQL 18 returns; `fixtures/postgres-compat/pgsql-parity/
//! functions-misc.cases` diffs the same statements against a live server.
use bicdb_core::{BicDb, DbConfig};
use bicdb_sql::{SqlSession, SqlValue};

fn session_db() -> (tempfile::TempDir, BicDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    (dir, db)
}

fn cells(session: &mut SqlSession<'_>, sql: &str) -> Vec<String> {
    let result = session
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    result.rows[0].iter().map(SqlValue::to_cell).collect()
}

fn error_state(session: &mut SqlSession<'_>, sql: &str) -> String {
    match session.execute(sql) {
        Ok(_) => panic!("{sql} succeeded"),
        Err(error) => error.sqlstate().to_string(),
    }
}

#[test]
fn postgres_encoding_catalog_uses_names_aliases_and_strict_nulls() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let sql = "SELECT pg_encoding_to_char(0), pg_catalog.pg_encoding_to_char(16),
                      pg_encoding_to_char(39), pg_encoding_to_char(-1),
                      pg_encoding_to_char(42), pg_char_to_encoding('ISO-8859-15'),
                      pg_char_to_encoding('U T-F_8'), pg_char_to_encoding('windows-932'),
                      pg_char_to_encoding('no_such_encoding'),
                      pg_char_to_encoding(NULL), pg_encoding_to_char(NULL)";
    let result = session.execute(sql).unwrap();
    let values = &result.rows[0];
    let expected = [
        SqlValue::String("SQL_ASCII".into()),
        SqlValue::String("LATIN9".into()),
        SqlValue::String("GB18030".into()),
        SqlValue::String(String::new()),
        SqlValue::String(String::new()),
        SqlValue::Int(16),
        SqlValue::Int(6),
        SqlValue::Int(35),
        SqlValue::Int(-1),
        SqlValue::Null,
        SqlValue::Null,
    ];
    assert_eq!(values, &expected);
    assert_eq!(
        result.column_types,
        ["name", "name", "name", "name", "name", "int4", "int4", "int4", "int4", "int4", "name"]
            .map(|ty| Some(ty.to_string())),
    );
}

#[test]
fn size_pretty_matches_postgres_numeric_overloads_and_units() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_size_pretty(1024::bigint), pg_size_pretty(10239::bigint), \
             pg_size_pretty(10240::bigint), pg_size_pretty(10751::bigint), \
             pg_size_pretty(-10752::bigint), pg_size_pretty(10485247::bigint), \
             pg_size_pretty(10485248::bigint), pg_size_pretty(1125899906842624::bigint), \
             pg_size_pretty('-9223372036854775808'::bigint)"
        ),
        [
            "1024 bytes",
            "10239 bytes",
            "10 kB",
            "10 kB",
            "-11 kB",
            "10239 kB",
            "10 MB",
            "1024 TB",
            "-8192 PB",
        ]
    );
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_size_pretty(1024.00::numeric), pg_size_pretty(-0.10::numeric), \
             pg_size_pretty('NaN'::numeric), pg_size_pretty('Infinity'::numeric), \
             pg_size_pretty('-Infinity'::numeric), \
             pg_size_pretty(123456789012345678901234567890.25::numeric), \
             pg_catalog.pg_size_pretty(NULL::numeric) IS NULL, \
             pg_size_pretty(NULL::bigint) IS NULL, pg_typeof(pg_size_pretty(1024::bigint))"
        ),
        [
            "1024.00 bytes",
            "-0.10 bytes",
            "NaN PB",
            "Infinity PB",
            "-Infinity PB",
            "109651655766237 PB",
            "true",
            "true",
            "text",
        ]
    );
    let result = session
        .execute(
            "SELECT pg_size_pretty(size), pg_size_pretty(-1 * size) \
             FROM (VALUES (1000000000000000::bigint)) AS sizes(size)",
        )
        .unwrap();
    assert_eq!(
        result.rows[0]
            .iter()
            .map(SqlValue::to_cell)
            .collect::<Vec<_>>(),
        ["909 TB", "-909 TB"]
    );
    session
        .execute("CREATE DOMAIN pgsize_big AS bigint; CREATE DOMAIN pgsize_numeric AS numeric(8,2)")
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_size_pretty(1024::pgsize_big), pg_size_pretty(1024.0::pgsize_numeric), \
             pg_size_pretty(NULL::pgsize_big) IS NULL"
        ),
        ["1024 bytes", "1024.00 bytes", "true"]
    );
    session
        .execute(
            r#"CREATE DOMAIN public."size.reading" AS bigint;
               CREATE SCHEMA "size";
               CREATE DOMAIN "size".reading AS numeric(8,2);
               CREATE SCHEMA "size.units";
               CREATE DOMAIN "size.units"."reading""net" AS numeric(8,2);
               CREATE TABLE quoted_size_samples (amount public."size.reading");
               INSERT INTO quoted_size_samples VALUES (1024), (NULL)"#,
        )
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            r#"SELECT pg_size_pretty(1024::public."size.reading"),
                      pg_size_pretty(1024::"size".reading),
                      pg_size_pretty(1024::"size.units"."reading""net")"#,
        ),
        ["1024 bytes", "1024.00 bytes", "1024.00 bytes"]
    );
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_size_pretty(amount) FROM quoted_size_samples WHERE amount IS NOT NULL",
        ),
        ["1024 bytes"]
    );
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_size_pretty(amount) IS NULL FROM quoted_size_samples WHERE amount IS NULL",
        ),
        ["true"]
    );
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_typeof(pg_database_size(current_database())), \
             pg_size_pretty(pg_database_size(current_database())) IS NOT NULL"
        ),
        ["bigint", "true"]
    );
    for query in [
        "SELECT pg_size_pretty(1024)",
        "SELECT pg_size_pretty(1024::smallint)",
        "SELECT pg_size_pretty(NULL)",
        "SELECT pg_size_pretty('1024')",
    ] {
        assert_eq!(error_state(&mut session, query), "42725", "{query}");
    }
    for query in [
        "SELECT pg_size_pretty()",
        "SELECT pg_size_pretty('1024'::text)",
        "SELECT pg_size_pretty(1024::double precision)",
    ] {
        assert_eq!(error_state(&mut session, query), "42883", "{query}");
    }
}

#[test]
fn multi_dimensional_subscripts_yield_elements_and_slices_arrays() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute("SELECT (ARRAY[[1,2],[3,4]])[2][1], (ARRAY[1,2,3,4])[2:3]")
        .unwrap();
    assert_eq!(result.rows[0][0], SqlValue::Int(3));
    assert_eq!(result.column_types[0].as_deref(), Some("int4"));
    assert_eq!(result.column_types[1].as_deref(), Some("int4[]"));
    assert_eq!(
        cells(
            &mut session,
            "SELECT pg_typeof((ARRAY[[1,2],[3,4]])[2][1]), pg_typeof((ARRAY[1,2,3])[1:2])"
        ),
        ["integer", "integer[]"]
    );
    session.execute("CREATE TABLE md(m int[])").unwrap();
    session
        .execute("INSERT INTO md VALUES ('{{1,2},{3,4}}')")
        .unwrap();
    let result = session.execute("SELECT m[2][1], m[1][2] FROM md").unwrap();
    assert_eq!(result.rows[0], [SqlValue::Int(3), SqlValue::Int(2)]);
    assert_eq!(result.column_types[0].as_deref(), Some("int4"));
}

#[test]
fn planner_and_resource_settings_behave_like_postgres() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(cells(&mut session, "SHOW work_mem"), ["4MB"]);
    session.execute("SET work_mem = '64MB'").unwrap();
    assert_eq!(cells(&mut session, "SHOW work_mem"), ["64MB"]);
    session.execute("SET work_mem = 65536").unwrap();
    assert_eq!(
        cells(&mut session, "SELECT current_setting('work_mem')"),
        ["64MB"]
    );
    assert_eq!(
        cells(&mut session, "SELECT set_config('work_mem', '2048', false)"),
        ["2MB"]
    );
    session.execute("RESET work_mem").unwrap();
    assert_eq!(cells(&mut session, "SHOW work_mem"), ["4MB"]);
    session.execute("SET enable_seqscan = off").unwrap();
    assert_eq!(cells(&mut session, "SHOW enable_seqscan"), ["off"]);
    session.execute("SET random_page_cost = 1.1").unwrap();
    assert_eq!(cells(&mut session, "SHOW random_page_cost"), ["1.1"]);
    session.execute("BEGIN").unwrap();
    session.execute("SET LOCAL work_mem = '32MB'").unwrap();
    assert_eq!(cells(&mut session, "SHOW work_mem"), ["32MB"]);
    session.execute("COMMIT").unwrap();
    assert_eq!(cells(&mut session, "SHOW work_mem"), ["4MB"]);
    for sql in [
        "SET work_mem = '64XB'",
        "SET work_mem = '10kB'",
        "SET enable_seqscan = 'maybe'",
        "SET random_page_cost = -1",
        "SET plan_cache_mode = 'bogus'",
    ] {
        assert_eq!(error_state(&mut session, sql), "22023", "{sql}");
    }
    // Durability is not a planner knob: accepting it without honouring it
    // would be wrong, so it stays refused.
    assert!(session.execute("SET synchronous_commit = off").is_err());
}

#[test]
fn comments_on_tables_and_columns_are_described() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE TABLE cmt(a int, b text)").unwrap();
    session
        .execute("COMMENT ON TABLE cmt IS 'the table'")
        .unwrap();
    session
        .execute("COMMENT ON COLUMN cmt.b IS 'column b'")
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            "SELECT obj_description('cmt'::regclass, 'pg_class'), col_description('cmt'::regclass, 2)"
        ),
        ["the table", "column b"]
    );
    session.execute("COMMENT ON TABLE cmt IS ''").unwrap();
    let result = session
        .execute("SELECT obj_description('cmt'::regclass, 'pg_class')")
        .unwrap();
    assert_eq!(result.rows[0][0], SqlValue::Null);
    assert_eq!(
        error_state(&mut session, "COMMENT ON COLUMN cmt.nope IS 'x'"),
        "42703"
    );
    assert_eq!(
        error_state(&mut session, "COMMENT ON TABLE missing_table IS 'x'"),
        "42P01"
    );
}

#[test]
fn catalog_privileges_and_ts_headline_overloads() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        cells(
            &mut session,
            "SELECT has_table_privilege('pg_class','SELECT'), has_table_privilege('pg_catalog.pg_class','INSERT')"
        ),
        ["true", "true"]
    );
    assert_eq!(
        cells(
            &mut session,
            "SELECT ts_headline('english'::regconfig, 'quick fox'::text, to_tsquery('english','fox'))"
        ),
        ["quick <b>fox</b>"]
    );
}

#[test]
fn similar_to_matches_like_postgres() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        cells(
            &mut session,
            "SELECT 'abc' SIMILAR TO 'a%', 'abc' SIMILAR TO 'b%', 'abc' NOT SIMILAR TO 'a_c', \
             'abc' SIMILAR TO '(a|x)(b|y)c', 'a%c' SIMILAR TO 'a#%c' ESCAPE '#'"
        ),
        ["true", "false", "false", "true", "true"]
    );
    assert_eq!(
        cells(
            &mut session,
            "SELECT substring('foobar' SIMILAR '%#\"o_b#\"%' ESCAPE '#'), similar_to_escape('a%')"
        ),
        ["oob", "^(?:a.*)$"]
    );
    assert_eq!(
        error_state(&mut session, "SELECT 'a' SIMILAR TO 'a' ESCAPE 'xy'"),
        "22025"
    );
}

#[test]
fn pg_notify_queues_like_notify() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("SELECT pg_notify('ch', 'payload')")
        .unwrap();
    assert_eq!(
        session.take_pending_notifications(),
        [("ch".to_string(), "payload".to_string())]
    );
    assert_eq!(
        error_state(&mut session, "SELECT pg_notify('', 'x')"),
        "22023"
    );
}

#[test]
fn named_and_mixed_arguments_with_defaults() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE FUNCTION fna(a int, b int DEFAULT 1) RETURNS int LANGUAGE sql AS 'SELECT a*10+b'")
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            "SELECT fna(b => 2, a => 1), fna(a => 3), fna(4, b => 5), fna(6), fna(a := 7, b := 8)"
        ),
        ["12", "31", "45", "61", "78"]
    );
    session
        .execute(
            "CREATE FUNCTION fnp(x text, y text DEFAULT 'd', z text DEFAULT 'z') RETURNS text \
             LANGUAGE plpgsql AS $$BEGIN RETURN x || y || z; END$$",
        )
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            "SELECT fnp('a', z => 'Z'), fnp(y => 'Y', x => 'X')"
        ),
        ["adZ", "XYz"]
    );
    for sql in [
        "SELECT fna(a => 1, c => 2)",
        "SELECT fna(1, a => 2)",
        "SELECT fna(b => 2)",
    ] {
        assert_eq!(error_state(&mut session, sql), "42883", "{sql}");
    }
}

#[test]
fn out_parameters_return_a_record() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE FUNCTION op(a int, OUT b int, OUT c int) LANGUAGE sql AS 'SELECT a, a*2'")
        .unwrap();
    assert_eq!(
        cells(&mut session, "SELECT (op(1)).c, (op(2)).b"),
        ["2", "2"]
    );
    assert_eq!(cells(&mut session, "SELECT * FROM op(5)"), ["5", "10"]);
    session
        .execute("CREATE FUNCTION op4(a int, OUT b int) LANGUAGE sql AS 'SELECT a * 3'")
        .unwrap();
    assert_eq!(
        cells(&mut session, "SELECT op4(2), pg_typeof(op4(2))"),
        ["6", "integer"]
    );
    session
        .execute(
            "CREATE FUNCTION op5(a int, OUT s int, OUT p int) LANGUAGE plpgsql AS \
             $$BEGIN s := a + a; p := a * a; END$$",
        )
        .unwrap();
    assert_eq!(
        cells(&mut session, "SELECT (op5(3)).p, (op5(3)).s"),
        ["9", "6"]
    );
}

#[test]
fn variadic_parameters_collect_their_arguments() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE FUNCTION va(VARIADIC xs int[]) RETURNS int LANGUAGE sql \
             AS 'SELECT sum(x)::int FROM unnest(xs) x'",
        )
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            "SELECT va(1,2,3), va(5), va(VARIADIC ARRAY[4,5])"
        ),
        ["6", "5", "9"]
    );
    session
        .execute(
            "CREATE FUNCTION vb(sep text, VARIADIC parts text[]) RETURNS text LANGUAGE sql \
             AS 'SELECT array_to_string(parts, sep)'",
        )
        .unwrap();
    assert_eq!(
        cells(
            &mut session,
            "SELECT vb('-', 'a', 'b', 'c'), vb(',', VARIADIC ARRAY['x','y'])"
        ),
        ["a-b-c", "x,y"]
    );
}

#[test]
fn postgres_builtin_variadic_calls_require_an_array() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    for sql in [
        "SELECT concat_ws(',', VARIADIC 10)",
        "SELECT concat(VARIADIC jsonb_build_array(1, 2))",
        "SELECT format('%s', VARIADIC 10)",
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), "42804", "{sql}: {error}");
        assert_eq!(error.to_string(), "VARIADIC argument must be an array");
    }
    assert_eq!(
        cells(&mut session, "SELECT concat_ws(',', VARIADIC ARRAY[1, 2])"),
        ["1,2"]
    );
}

#[test]
fn postgres_encoded_length_counts_characters_for_each_encoding_family() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    for (encoding, hex, count) in [
        ("SQL_ASCII", "80ff", 2),
        ("WIN1252", "80ff", 2),
        ("unicode", "c3a9e69687f09f9880", 3),
        ("EUC_JP", "8ea18fa1a1a1a141", 4),
        ("EUC_JIS_2004", "8ea18fa1a1a1a141", 4),
        ("EUC_CN", "a1a141", 2),
        ("EUC_KR", "a1a141", 2),
        ("EUC_TW", "8ea1a1a180a141", 3),
        ("JOHAB", "8fa1a1a0a141", 3),
        ("MULE_INTERNAL", "81809080809c808080ff41", 5),
        ("SJIS", "a1814041", 3),
        ("SHIFT_JIS_2004", "a1814041", 3),
        ("BIG5", "804141", 2),
        ("GBK", "804141", 2),
        ("UHC", "804141", 2),
        ("GB18030", "81308130814041", 3),
    ] {
        let query = format!("SELECT length(decode('{hex}', 'hex'), '{encoding}')");
        let result = session.execute(&query).unwrap();
        assert_eq!(result.rows, [[SqlValue::Int(count)]], "{query}");
        assert_eq!(result.column_types, [Some("int4".to_string())], "{query}");
    }

    assert_eq!(
        cells(
            &mut session,
            "SELECT length('hello', 'UTF8'), length(''::bytea, 'UTF8'),
                    pg_catalog.length(decode('c3a9', 'hex'), 'UTF8'::text),
                    length(decode('c3a9', 'hex'), 'UTF8'::char(10)),
                    length(decode('c3a9', 'hex')), length(B'101'),
                    length(NULL::bytea, 'not-a-real-encoding') IS NULL,
                    length(decode('00', 'hex'), NULL::name) IS NULL",
        ),
        ["5", "0", "1", "1", "2", "3", "true", "true"],
    );
}

#[test]
fn postgres_encoded_length_reports_invalid_frames_and_typed_signatures() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    for (source, canonical, hex, expected) in [
        ("UTF8", "UTF8", "00", "0x00"),
        ("LATIN1", "LATIN1", "410042", "0x00"),
        ("SQL_ASCII", "SQL_ASCII", "00", "0x00"),
        ("WIN1252", "WIN1252", "00", "0x00"),
        ("unicode", "UTF8", "c328", "0xc3 0x28"),
        ("UTF8", "UTF8", "80", "0x80"),
        ("EUC_CN", "EUC_CN", "8ea1a141", "0x8e 0xa1 0xa1"),
        ("EUC_KR", "EUC_KR", "8fa1a141", "0x8f 0xa1 0xa1"),
        ("EUC_TW", "EUC_TW", "8ea8a1a141", "0x8e 0xa8 0xa1 0xa1"),
        ("JOHAB", "JOHAB", "8f0041", "0x8f 0x00 0x41"),
        (
            "MULE_INTERNAL",
            "MULE_INTERNAL",
            "9c808041",
            "0x9c 0x80 0x80 0x41",
        ),
        ("SJIS", "SJIS", "817f41", "0x81 0x7f"),
        ("BIG5", "BIG5", "8d2041", "0x8d 0x20"),
        ("GBK", "GBK", "810041", "0x81 0x00"),
        ("GB18030", "GB18030", "81308141", "0x81 0x30 0x81 0x41"),
        ("GB18030", "GB18030", "81", "0x81"),
    ] {
        let query = format!("SELECT length(decode('{hex}', 'hex'), '{source}')");
        let error = session.execute(&query).unwrap_err();
        assert_eq!(error.sqlstate(), "22021", "{query}: {error}");
        assert!(
            error.to_string().contains(&format!(
                "invalid byte sequence for encoding \"{canonical}\": {expected}"
            )),
            "{query}: {error}"
        );
    }

    let error = session
        .execute("SELECT length(''::bytea, 'not-a-real-encoding')")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "22023");
    assert!(error
        .to_string()
        .contains("invalid encoding name \"not-a-real-encoding\""));

    let error = session
        .execute("SELECT pg_catalog.length(NULL::bytea, 42)")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "42883");
    assert!(error
        .to_string()
        .contains("function pg_catalog.length(bytea, integer) does not exist"));
    assert_eq!(
        error.fields(),
        [bicdb_sql::SqlErrorField::Hint(
            "No function matches the given name and argument types. You might need to add explicit type casts.".into()
        )],
    );
}
