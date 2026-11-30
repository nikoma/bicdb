use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};
use serde_json::json;

fn session_db() -> (tempfile::TempDir, BicDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = BicDb::open(dir.path()).unwrap();
    (dir, db)
}

#[test]
fn jsonpath_scalar_functions_support_modes_filters_variables_and_methods() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);

    let result = session
        .execute(
            r#"SELECT
                jsonb_path_exists('{"a":[1,2,3]}'::jsonb, '$.a[*] ? (@ >= 2)'::jsonpath),
                jsonb_path_match('{"a":1}'::jsonb, '$.a == 1'::jsonpath),
                jsonb_path_query_array(
                    '{"a":[1,2,3]}'::jsonb,
                    '$.a[*] ? (@ >= $min)'::jsonpath,
                    '{"min":2}'::jsonb
                ),
                jsonb_path_query_first('{"a":[10,20]}'::jsonb, '$.a[last]'::jsonpath),
                jsonb_path_query_array('{"a":[1,2]}'::jsonb, '$.a.size()'::jsonpath),
                jsonb_path_query_array('{}'::jsonb, 'strict $.missing'::jsonpath, '{}'::jsonb, true)"#,
        )
        .unwrap();

    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::json(json!([2, 3])),
            SqlValue::json(json!(20)),
            SqlValue::json(json!([2])),
            SqlValue::json(json!([])),
        ]]
    );
    assert_eq!(
        result.column_types,
        vec![
            Some("bool".to_string()),
            Some("bool".to_string()),
            Some("jsonb".to_string()),
            Some("jsonb".to_string()),
            Some("jsonb".to_string()),
            Some("jsonb".to_string()),
        ]
    );
}

#[test]
fn jsonpath_operators_work_for_constants_and_stored_rows_without_breaking_fts_dispatch() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE documents (id int PRIMARY KEY, payload jsonb)")
        .unwrap();
    session
        .execute(
            r#"INSERT INTO documents VALUES
               (1, '{"tags":["urgent","records"],"score":9}'::jsonb),
               (2, '{"tags":["other"],"score":2}'::jsonb)"#,
        )
        .unwrap();

    let constants = session
        .execute(
            r#"SELECT
                '{"a":[1,2]}'::jsonb @? '$.a[*] ? (@ == 2)'::jsonpath,
                '{"a":1}'::jsonb @@ '$.a == 1'::jsonpath"#,
        )
        .unwrap();
    assert_eq!(
        constants.rows,
        vec![vec![SqlValue::Bool(true), SqlValue::Bool(true)]]
    );

    let stored = session
        .execute(
            r#"SELECT id FROM documents
               WHERE payload @? '$.tags[*] ? (@ == "urgent")'::jsonpath
                 AND payload @@ '$.score >= 5'::jsonpath
               ORDER BY id"#,
        )
        .unwrap();
    assert_eq!(stored.rows, vec![vec![SqlValue::Int(1)]]);

    let matched = session
        .execute(
            r#"SELECT count(*) FROM documents d
               WHERE d.payload @@ '$.score >= 5'
                 AND d.payload @? '$.tags[*] ? (@ == "urgent")'"#,
        )
        .unwrap();
    assert_eq!(matched.rows, [vec![SqlValue::Int(1)]]);

    let nulls = session
        .execute("SELECT NULL::jsonb @@ '$.a == 1', '{}'::jsonb @@ NULL")
        .unwrap();
    assert_eq!(nulls.rows, [vec![SqlValue::Null, SqlValue::Null]]);

    for operator in ["@@", "@?"] {
        let error = session
            .execute(&format!(
                "SELECT payload {operator} '$.score >= 5'::text FROM documents"
            ))
            .unwrap_err();
        assert_eq!(error.sqlstate(), "42883");
    }
}

#[test]
fn jsonb_path_query_is_set_returning_in_projection_and_from() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);

    let projection = session
        .execute(
            r#"SELECT jsonb_path_query(
                   '{"a":[1,2,3]}'::jsonb,
                   '$.a[*] ? (@ > $min)'::jsonpath,
                   '{"min":1}'::jsonb
               ) AS value"#,
        )
        .unwrap();
    assert_eq!(
        projection.rows,
        vec![
            vec![SqlValue::json(json!(2))],
            vec![SqlValue::json(json!(3))]
        ]
    );

    let from = session
        .execute(
            r#"SELECT value, ordinality
               FROM jsonb_path_query(
                   '{"a":[10,20]}'::jsonb,
                   '$.a[*]'::jsonpath
               ) WITH ORDINALITY AS q(value, ordinality)"#,
        )
        .unwrap();
    assert_eq!(
        from.rows,
        vec![
            vec![SqlValue::json(json!(10)), SqlValue::Int(1)],
            vec![SqlValue::json(json!(20)), SqlValue::Int(2)],
        ]
    );
}

#[test]
fn jsonpath_recursive_descent_last_selects_only_scalar_descendants_in_jsonb_order() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);

    let original = session
        .execute(r#"SELECT jsonb_path_query('{"a": {"b": 1}}', 'lax $.**{last}')"#)
        .unwrap();
    assert_eq!(original.rows, vec![vec![SqlValue::json(json!(1))]]);

    let leaves = [
        json!(1),
        json!(3),
        json!(2),
        json!(9),
        json!(4),
        json!(null),
        json!("tail"),
        json!(false),
    ];
    let expected: Vec<_> = leaves
        .into_iter()
        .zip(1_i64..)
        .map(|(value, ordinality)| vec![SqlValue::json(value), SqlValue::Int(ordinality)])
        .collect();
    for mode in ["lax", "strict"] {
        let result = session
            .execute(&format!(
                r#"SELECT value, ordinality FROM jsonb_path_query(
                       '{{"aa":false,"a":[1,{{"ba":9,"z":2,"y":3,"empty":[]}},[4,null]],"z":"tail","e":{{}},"f":[]}}',
                       '{mode} $.**{{last}}'
                   ) WITH ORDINALITY AS q(value, ordinality) ORDER BY ordinality"#,
            ))
            .unwrap();
        assert_eq!(result.rows, expected, "{mode}");
    }

    let controls = session
        .execute(
            r#"SELECT '$.**{LAST to last}'::jsonpath,
                      '$.**{last to 2}'::jsonpath,
                      '$.**{0 to last}'::jsonpath,
                      jsonb_path_query_array('{"a": [1, {"b": 2}]}', '$.**{last to last}'),
                      jsonb_path_query_array('{"a": [1, {"b": 2}]}', '$.**{last to 2}'),
                      jsonb_path_query_array('{"a": [1, {"b": 2}]}', '$.**{1 to 2}'),
                      jsonb_path_query_array('1', '$.**{last}'),
                      jsonb_path_query_array('[]', '$.**{last}'),
                      jsonb_path_query_array('{}', '$.**{last}'),
                      jsonb_path_query_array('{"a":1}', '$.a.**{last}')"#,
        )
        .unwrap();
    assert_eq!(
        controls.rows,
        vec![vec![
            SqlValue::String("$.**{last}".to_owned()),
            SqlValue::String("$.**{last to 2}".to_owned()),
            SqlValue::String("$.**".to_owned()),
            SqlValue::json(json!([1, 2])),
            SqlValue::json(json!([])),
            SqlValue::json(json!([[1, {"b": 2}], 1, {"b": 2}])),
            SqlValue::json(json!([])),
            SqlValue::json(json!([])),
            SqlValue::json(json!([])),
            SqlValue::json(json!([])),
        ]],
    );
}

#[test]
fn jsonpath_recursive_descent_reversed_finite_bounds_are_empty() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);

    let result = session
        .execute(
            r#"SELECT '$.**{2 to 1}'::jsonpath, 'strict $.**{3 to 0}'::jsonpath,
                      jsonb_path_query_array('{"a":[1,{"b":2}],"x":3}', '$.**{2 to 1}'),
                      jsonb_path_query_array('{"a":[1,{"b":2}],"x":3}', 'strict $.**{3 to 0}')"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::String("$.**{2 to 1}".into()),
            SqlValue::String("strict $.**{3 to 0}".into()),
            SqlValue::json(json!([])),
            SqlValue::json(json!([])),
        ]],
    );

    let error = session
        .execute("SELECT jsonb_path_query_array('{}', 'strict $.missing.**{2 to 1}')")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "2203A");
}

#[test]
fn jsonpath_input_is_validated() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let error = session.execute("SELECT '$.a['::jsonpath").unwrap_err();
    // PostgreSQL reports jsonpath grammar errors as syntax errors.
    assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn jsonpath_extended_predicates_conversions_subscripts_and_canonical_text_match_postgres() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute(
            r#"SELECT
                'strict $.a[*] ? (@ > $min)'::jsonpath,
                jsonb_path_query_array(
                    '{"s":["Abc","other"]}'::jsonb,
                    '$.s[*] ? (@ starts with "Ab")'::jsonpath
                ),
                jsonb_path_query_array(
                    '{"s":["Abc","other"]}'::jsonb,
                    '$.s[*] ? (@ like_regex "^a" flag "i")'::jsonpath
                ),
                jsonb_path_query_array(
                    '{"n":"12.345"}'::jsonb,
                    '$.n.decimal(5,2)'::jsonpath
                ),
                jsonb_path_query_array(
                    '{"a":[10,20,30]}'::jsonb,
                    '$.a[last - $offset]'::jsonpath,
                    '{"offset":1}'::jsonb
                ),
                jsonb_path_exists_tz(
                    '{"d":"2024-01-02 12:00:00+02"}'::jsonb,
                    '$.d.datetime() < "2024-01-02 11:00:00+00".datetime()'::jsonpath
                )"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::String(r#"strict $."a"[*]?(@ > $"min")"#.to_string()),
            SqlValue::json(json!(["Abc"])),
            SqlValue::json(json!(["Abc"])),
            SqlValue::json(json!([12.35])),
            SqlValue::json(json!([20])),
            SqlValue::Bool(true),
        ]]
    );
}

#[test]
fn jsonpath_predicates_use_jsonb_gin_candidates_with_mandatory_recheck() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            r#"CREATE TABLE path_documents (id bigint PRIMARY KEY, payload jsonb NOT NULL);
               INSERT INTO path_documents VALUES
                 (1, '{"patient":{"status":"active"}}'),
                 (2, '{"patient":{"status":"inactive"}}'),
                 (3, '{"status":"active"}');
               CREATE INDEX idx_path_documents_payload
                 ON path_documents USING GIN (payload)"#,
        )
        .unwrap();

    let explain = session
        .execute(
            r#"EXPLAIN SELECT id FROM path_documents
               WHERE payload @? '$.patient.status ? (@ == "active")'::jsonpath"#,
        )
        .unwrap();
    assert!(explain.rows.iter().any(|row| row[0]
        .to_cell()
        .contains("JsonbIndexScan idx_path_documents_payload")));

    let rows = session
        .execute(
            r#"SELECT id FROM path_documents
               WHERE payload @? '$.patient.status ? (@ == "active")'::jsonpath
               ORDER BY id"#,
        )
        .unwrap();
    assert_eq!(rows.rows, vec![vec![SqlValue::Int(1)]]);
}

#[test]
fn jsonpath_storage_copy_arrays_and_restart_preserve_canonical_values() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut db = BicDb::open(dir.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE TABLE stored_paths (
                    id text PRIMARY KEY,
                    path jsonpath NOT NULL,
                    paths jsonpath[]
                )",
            )
            .unwrap();
        session
            .execute(
                r#"INSERT INTO stored_paths VALUES (
                    'inserted',
                    'strict $.a[*] ? (@ > $minimum)',
                    ARRAY['$.a'::jsonpath, '$.b[last]'::jsonpath]
                )"#,
            )
            .unwrap();
        assert_eq!(
            session
                .copy_insert_rows(
                    "stored_paths",
                    &["id".into(), "path".into()],
                    vec![vec![Some("copied".into()), Some("$.payload.value".into())]],
                )
                .unwrap(),
            1
        );
        let invalid = session.copy_insert_rows(
            "stored_paths",
            &["id".into(), "path".into()],
            vec![vec![Some("invalid".into()), Some("$.broken[".into())]],
        );
        assert_eq!(invalid.unwrap_err().sqlstate(), "42601");
    }

    let mut reopened = BicDb::open(dir.path()).unwrap();
    let result = SqlSession::new(&mut reopened)
        .execute("SELECT id, path, paths FROM stored_paths ORDER BY id")
        .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![
                SqlValue::String("copied".into()),
                SqlValue::String(r#"$."payload"."value""#.into()),
                SqlValue::Null,
            ],
            vec![
                SqlValue::String("inserted".into()),
                SqlValue::String(r#"strict $."a"[*]?(@ > $"minimum")"#.into()),
                SqlValue::json(json!([r#"$."a""#, r#"$."b"[last]"#])),
            ],
        ]
    );
    assert_eq!(result.column_types[1], Some("jsonpath".to_string()));
    assert_eq!(result.column_types[2], Some("jsonpath[]".to_string()));
}

#[test]
fn jsonpath_datetime_methods_convert_compare_and_print_as_postgres() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    session.execute("SET timezone = 'PST8PDT'").unwrap();
    let result = session
        .execute(
            r#"SELECT
                jsonb_path_query_first('"10-03-2017 12:34 +05:20"', '$.datetime("dd-mm-yyyy HH24:MI TZH:TZM")'),
                jsonb_path_query_first('"10-03-2017 12:34"', '$.datetime("dd-mm-yyyy HH24:MI").type()'),
                jsonb_path_query_first('"12:34:56.789"', '$.time(2)'),
                jsonb_path_query_first_tz('"2023-08-15"', '$.timestamp_tz()'),
                jsonb_path_query_first('"2023-08-15 12:34:56 +5:30"', '$.timestamp_tz().string()'),
                jsonb_path_query_array(
                    '["2017-03-10", "2017-03-11", "12:34:56", "2017-03-10 00:00:00"]',
                    '$[*].datetime() ? (@ == "10.03.2017".datetime("dd.mm.yyyy"))'
                ),
                jsonb_path_query_array('[]', '$.datetime()')"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::json(json!("2017-03-10T12:34:00+05:20")),
            SqlValue::json(json!("timestamp without time zone")),
            SqlValue::json(json!("12:34:56.79")),
            SqlValue::json(json!("2023-08-15T00:00:00-07:00")),
            SqlValue::json(json!("2023-08-15T12:34:56+05:30")),
            SqlValue::json(json!(["2017-03-10", "2017-03-10T00:00:00"])),
            SqlValue::json(json!([])),
        ]]
    );

    // A cast that needs the session time zone is refused outside the _tz
    // functions, even in silent mode.
    for sql in [
        r#"SELECT jsonb_path_query('"12:34:56 +05:30"', '$.time()')"#,
        r#"SELECT jsonb_path_query('"2023-08-15"', '$.timestamp_tz()', silent => true)"#,
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), "0A000", "{sql}");
        assert!(
            error.to_string().contains("without time zone usage"),
            "{sql}: {error}"
        );
    }
    for (sql, sqlstate, message) in [
        (
            r#"SELECT jsonb_path_query('"bogus"', '$.datetime()')"#,
            "22031",
            "datetime format is not recognized",
        ),
        (
            r#"SELECT jsonb_path_query('"10-03-2017 12:34"', '$.datetime("dd-mm-yyyy")')"#,
            "22007",
            "trailing characters remain in input string after datetime format",
        ),
        (
            r#"SELECT jsonb_path_query('1', '$.date()')"#,
            "22031",
            "jsonpath item method .date() can only be applied to a string",
        ),
        (
            r#"SELECT jsonb_path_query('"12:34:56"', '$.time(-1)')"#,
            "42601",
            "syntax error at or near \"-\" of jsonpath input",
        ),
    ] {
        let error = session.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate(), sqlstate, "{sql}");
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
    // Silent mode suppresses the jsonpath errors.
    let result = session
        .execute(r#"SELECT count(*) FROM jsonb_path_query('"bogus"', '$.date()', silent => true)"#)
        .unwrap();
    assert_eq!(result.rows, vec![vec![SqlValue::Int(0)]]);
}

#[test]
fn jsonpath_array_subscripts_clip_lax_ranges_and_validate_strict_bounds() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute(
            r#"SELECT
                jsonb_path_query_array('[0,1,2]', 'lax $[-3 to 10]'),
                jsonb_path_query_array('[0,1,2]', 'lax $[2 to 1]'),
                jsonb_path_query_array('[0,1,2]', '$[$v]', '{"v":1.9}'),
                jsonb_path_query_array('[0,1,2]', '$[last - $v]', '{"v":1.9}'),
                jsonb_path_query_array('[0,1,2]', 'lax $[2147483647.999999999999999999]'),
                jsonb_path_exists('[0,1,2]', 'strict $[10]', silent => true),
                '[0,1,2]'::jsonb @? 'strict $[10]',
                '[0,1,2]'::jsonb @? 'lax $[10]'"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        [[
            SqlValue::json(json!([0, 1, 2])),
            SqlValue::json(json!([])),
            SqlValue::json(json!([1])),
            SqlValue::json(json!([0])),
            SqlValue::json(json!([])),
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Bool(false),
        ]]
    );
    for (path, state, message) in [
        (
            "strict $[2 to 1]",
            "22033",
            "jsonpath array subscript is out of bounds",
        ),
        (
            "strict $[-1 to 3]",
            "22033",
            "jsonpath array subscript is out of bounds",
        ),
        (
            "lax $[2147483648]",
            "22033",
            "jsonpath array subscript is out of integer range",
        ),
        (
            "lax $[last + 9223372036854775807]",
            "22033",
            "jsonpath array subscript is out of integer range",
        ),
        (
            "lax $[$missing]",
            "42704",
            "could not find jsonpath variable \"missing\"",
        ),
    ] {
        let statement = format!("SELECT jsonb_path_query_array('[0,1,2]', '{path}')");
        let error = session.execute(&statement).unwrap_err();
        assert_eq!(error.sqlstate(), state, "{statement}");
        assert_eq!(error.to_string(), message, "{statement}");
    }
}

#[test]
fn jsonpath_predicates_preserve_sql_json_unknown_in_strict_and_lax_modes() {
    let (_dir, mut db) = session_db();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute(
            r#"SELECT
                jsonb_path_match('{"a":[4,1],"b":[3,"s"]}', 'strict $.a[*] >= $.b[*]'),
                jsonb_path_match('{"a":[4,1],"b":[3,"s"]}', 'lax $.a[*] >= $.b[*]'),
                jsonb_path_match('["abc",42]', 'strict $[*] starts with "a"'),
                jsonb_path_match('["abc",42]', 'lax $ starts with "a"'),
                jsonb_path_match('["abc",42]', 'strict $[*] like_regex "^a"'),
                jsonb_path_match('["abc",42]', 'lax $ like_regex "^a"'),
                jsonb_path_match('{}', 'strict $.missing == 5'),
                jsonb_path_match('{}', 'strict exists ($.missing)'),
                jsonb_path_match('[]', 'lax $ starts with "a"'),
                jsonb_path_match('[]', 'lax $ like_regex "^a"')"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        [[
            SqlValue::Null,
            SqlValue::Bool(true),
            SqlValue::Null,
            SqlValue::Bool(true),
            SqlValue::Null,
            SqlValue::Bool(true),
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Bool(false),
            SqlValue::Bool(false),
        ]]
    );
    let result = session
        .execute("SELECT jsonb_path_match('{}','strict $.a == $missing',silent => true)")
        .unwrap();
    assert_eq!(result.rows, [[SqlValue::Null]]);
    let err = session
        .execute("SELECT jsonb_path_match('{}','strict $missing == $.a',silent => true)")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "42704");
}
