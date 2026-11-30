use bicdb_core::BicDb;
use bicdb_sql::{render_oid_alias_array_value, render_oid_alias_value, SqlSession, SqlValue};

#[test]
fn catalog_reference_aliases_resolve_store_and_render_as_oids() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE oid_alias_values (
                id text PRIMARY KEY,
                procedure regproc,
                procedure_signature regprocedure,
                relation regclass,
                type_name regtype,
                namespace regnamespace,
                collation_name regcollation,
                role_name regrole,
                configuration regconfig,
                dictionary regdictionary,
                operator_signature regoperator
            );
            INSERT INTO oid_alias_values VALUES (
                'one',
                'now'::regproc,
                'now()'::regprocedure,
                'pg_catalog.pg_type'::regclass,
                'integer'::regtype,
                'pg_catalog'::regnamespace,
                '\"C\"'::regcollation,
                'bicdb'::regrole,
                'english'::regconfig,
                'english_stem'::regdictionary,
                '+(integer,integer)'::regoperator
            )",
        )
        .unwrap();

    let result = session
        .execute(
            "SELECT procedure, procedure_signature, relation, type_name, namespace,
                    collation_name, role_name, configuration, dictionary,
                    operator_signature
             FROM oid_alias_values WHERE id = 'one'",
        )
        .unwrap();
    assert!(result.rows[0]
        .iter()
        .all(|value| matches!(value, SqlValue::Int(_))));

    let values = result.rows[0].clone();
    drop(session);
    for (index, (pg_type, expected)) in [
        ("regproc", "now"),
        ("regprocedure", "now()"),
        ("regclass", "pg_type"),
        ("regtype", "integer"),
        ("regnamespace", "pg_catalog"),
        ("regcollation", "\"C\""),
        ("regrole", "bicdb"),
        ("regconfig", "english"),
        ("regdictionary", "english_stem"),
        ("regoperator", "+(integer,integer)"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            render_oid_alias_value(&db, pg_type, &values[index]).unwrap(),
            expected
        );
    }
}

#[test]
fn catalog_reference_aliases_fail_closed_for_missing_objects() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);

    for (sql, state) in [
        ("SELECT 'missing_relation'::regclass", "42P01"),
        ("SELECT 'missing_type'::regtype", "42704"),
        ("SELECT 'missing_schema'::regnamespace", "3F000"),
        ("SELECT 'missing_role'::regrole", "42704"),
        ("SELECT 'missing_function'::regproc", "42883"),
        ("SELECT 'missing(integer)'::regprocedure", "42883"),
        ("SELECT 'missing(integer,integer)'::regoperator", "42883"),
        ("SELECT 'missing'::regcollation", "42704"),
        ("SELECT 'missing'::regconfig", "42704"),
        ("SELECT 'missing'::regdictionary", "42704"),
        ("SELECT 'C'::regcollation", "42704"),
        ("SELECT 'uuidv7'::regproc", "42883"),
    ] {
        assert_eq!(session.execute(sql).unwrap_err().sqlstate(), state, "{sql}");
    }
}

#[test]
fn signature_aliases_disambiguate_supported_overloads() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let rows = session
        .execute(
            "SELECT 'uuidv7()'::regprocedure,
                    'uuidv7(interval)'::regprocedure,
                    '+(integer,integer)'::regoperator",
        )
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    assert!(rows[0]
        .iter()
        .all(|value| matches!(value, SqlValue::Int(_))));
    drop(session);
    assert_eq!(
        render_oid_alias_value(&db, "regprocedure", &rows[0][0]).unwrap(),
        "uuidv7()"
    );
    assert_eq!(
        render_oid_alias_value(&db, "regprocedure", &rows[0][1]).unwrap(),
        "uuidv7(interval)"
    );
    assert_eq!(
        render_oid_alias_value(&db, "regoperator", &rows[0][2]).unwrap(),
        "+(integer,integer)"
    );
}

#[test]
fn catalog_reference_aliases_honor_qualification() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE SCHEMA alias_scope;
             CREATE TABLE alias_scope.qualified_target (id int4 PRIMARY KEY)",
        )
        .unwrap();
    let values = session
        .execute(
            "SELECT 'alias_scope.qualified_target'::regclass,
                    'alias_scope.qualified_target'::regtype,
                    'pg_catalog.now()'::regprocedure,
                    'pg_catalog.?(jsonb,text)'::regoperator",
        )
        .unwrap()
        .rows[0]
        .clone();
    drop(session);
    for (index, (pg_type, expected)) in [
        ("regclass", "alias_scope.qualified_target"),
        ("regtype", "alias_scope.qualified_target"),
        ("regprocedure", "now()"),
        ("regoperator", "?(jsonb,text)"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            render_oid_alias_value(&db, pg_type, &values[index]).unwrap(),
            expected
        );
    }

    let mut session = SqlSession::new(&mut db);
    for sql in [
        "SELECT 'public.qualified_target'::regclass",
        "SELECT 'missing.qualified_target'::regclass",
        "SELECT 'missing.now()'::regprocedure",
        "SELECT 'public.?(jsonb,text)'::regoperator",
    ] {
        assert!(session.execute(sql).is_err(), "{sql}");
    }
}

#[test]
fn catalog_reference_arrays_store_oids_and_render_names() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE alias_array_target (id int4 PRIMARY KEY);
             CREATE TABLE alias_array_values (id int4 PRIMARY KEY, targets regclass[]);
             INSERT INTO alias_array_values VALUES (
                 1,
                 '{alias_array_target,pg_catalog.pg_type,NULL}'::regclass[]
             )",
        )
        .unwrap();
    let value = session
        .execute("SELECT targets FROM alias_array_values WHERE id = 1")
        .unwrap()
        .rows[0][0]
        .clone();
    let SqlValue::Json(values) = &value else {
        panic!("regclass[] should use array storage");
    };
    let values = values.as_array().unwrap();
    assert!(values[0].is_number());
    assert!(values[1].is_number());
    assert!(values[2].is_null());
    drop(session);
    assert_eq!(
        render_oid_alias_array_value(&db, "regclass", &value).unwrap(),
        SqlValue::json(serde_json::json!(["alias_array_target", "pg_type", null]))
    );
}

#[test]
fn regclass_identity_survives_catalog_growth_rename_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let original_oid;
    {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE TABLE stable_target (id int4 PRIMARY KEY);
                 CREATE TABLE stable_reference (id int4 PRIMARY KEY, target regclass NOT NULL);
                 INSERT INTO stable_reference VALUES (1, 'stable_target');",
            )
            .unwrap();
        original_oid = match session
            .execute("SELECT target FROM stable_reference WHERE id = 1")
            .unwrap()
            .rows[0][0]
        {
            SqlValue::Int(oid) => oid,
            ref value => panic!("expected numeric regclass storage, got {value:?}"),
        };
        session
            .execute(
                "CREATE TABLE a_table_that_sorts_first (id int4 PRIMARY KEY);
                 ALTER TABLE stable_target RENAME TO renamed_target",
            )
            .unwrap();
        assert_eq!(
            session
                .execute("SELECT target FROM stable_reference WHERE id = 1")
                .unwrap()
                .rows,
            vec![vec![SqlValue::Int(original_oid)]]
        );
        drop(session);
        assert_eq!(
            render_oid_alias_value(&db, "regclass", &SqlValue::Int(original_oid)).unwrap(),
            "renamed_target"
        );
    }

    let db = BicDb::open(root.path()).unwrap();
    assert_eq!(
        render_oid_alias_value(&db, "regclass", &SqlValue::Int(original_oid)).unwrap(),
        "renamed_target"
    );
}

#[test]
fn regclass_view_identity_survives_catalog_growth_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let view_oid;
    {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE TABLE view_source (id int4 PRIMARY KEY);
                 CREATE VIEW stable_alias_view AS SELECT id FROM view_source;
                 CREATE TABLE view_alias_reference (
                     id int4 PRIMARY KEY,
                     target regclass NOT NULL
                 );
                 INSERT INTO view_alias_reference VALUES (1, 'stable_alias_view')",
            )
            .unwrap();
        view_oid = match session
            .execute("SELECT target FROM view_alias_reference WHERE id = 1")
            .unwrap()
            .rows[0][0]
        {
            SqlValue::Int(oid) => oid,
            ref value => panic!("expected numeric regclass storage, got {value:?}"),
        };
        session
            .execute("CREATE TABLE view_catalog_growth (id int4 PRIMARY KEY)")
            .unwrap();
        drop(session);
        assert_eq!(
            render_oid_alias_value(&db, "regclass", &SqlValue::Int(view_oid)).unwrap(),
            "stable_alias_view"
        );
    }

    let db = BicDb::open(root.path()).unwrap();
    assert_eq!(
        render_oid_alias_value(&db, "regclass", &SqlValue::Int(view_oid)).unwrap(),
        "stable_alias_view"
    );
}

#[test]
fn regclass_defaults_track_renames_and_enforce_drop_dependencies() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE default_target (id int4 PRIMARY KEY)")
        .unwrap();
    session
        .execute(
            "CREATE TABLE default_reference (
                 id int4 PRIMARY KEY,
                 target regclass DEFAULT 'default_target'::regclass,
                 targets regclass[] DEFAULT '{default_target}'::regclass[]
             )",
        )
        .unwrap();
    session
        .execute("INSERT INTO default_reference (id) VALUES (1)")
        .unwrap();
    session
        .execute("ALTER TABLE default_target RENAME TO renamed_default_target")
        .unwrap();
    session
        .execute("INSERT INTO default_reference (id) VALUES (2)")
        .unwrap();

    let rows = session
        .execute("SELECT target FROM default_reference ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], rows[1]);
    assert!(matches!(rows[0][0], SqlValue::Int(_)));
    let arrays = session
        .execute("SELECT targets FROM default_reference ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(arrays[0], arrays[1]);
    assert_eq!(
        session
            .execute("DROP TABLE renamed_default_target")
            .unwrap_err()
            .sqlstate(),
        "2BP01"
    );

    session
        .execute("DROP TABLE renamed_default_target CASCADE")
        .unwrap();
    session
        .execute("INSERT INTO default_reference (id) VALUES (3)")
        .unwrap();
    let after_drop = session
        .execute("SELECT target, targets FROM default_reference WHERE id = 3")
        .unwrap()
        .rows;
    assert_eq!(after_drop[0][0], SqlValue::Null);
    assert_eq!(after_drop[0][1], arrays[0][0]);
}

#[test]
fn operator_references_use_catalog_oids_and_postgres_output() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let statement = "SELECT '||/'::regoper AS unary, 'pg_catalog.+(integer,integer)'::regoperator AS binary,
                            to_regoper('pg_catalog.||/') AS soft_unary,
                            to_regoperator('pg_catalog.||/(NONE,double precision)') AS soft_signature,
                            '0'::regoper, '4294967295'::regoperator, '551'::regoper";
    let result = session.execute(statement).unwrap();
    assert_eq!(
        result.rows[0],
        vec![
            SqlValue::Int(597),
            SqlValue::Int(551),
            SqlValue::Int(597),
            SqlValue::Int(597),
            SqlValue::Int(0),
            SqlValue::Int(4_294_967_295),
            SqlValue::Int(551),
        ]
    );
    let types = [
        "regoper",
        "regoperator",
        "regoper",
        "regoperator",
        "regoper",
        "regoperator",
        "regoper",
    ];
    assert_eq!(
        result.column_types,
        types
            .iter()
            .map(|kind| Some(kind.to_string()))
            .collect::<Vec<_>>(),
    );
    drop(session);
    for (index, expected) in [
        "||/",
        "+(integer,integer)",
        "||/",
        "||/(NONE,double precision)",
        "0",
        "4294967295",
        "pg_catalog.+",
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            render_oid_alias_value(&db, types[index], &result.rows[0][index]).unwrap(),
            expected
        );
    }
}

#[test]
fn operator_reference_errors_and_soft_lookup_match_postgres_categories() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    for (input, target, expected) in [
        ("+", "regoper", "42725"),
        ("pg_catalog.+", "regoper", "42725"),
        ("public.||/", "regoper", "42883"),
        ("missing_schema.||/", "regoper", "42883"),
        ("||/", "regoperator", "22P02"),
        ("||/(float8)", "regoperator", "42P02"),
        ("||/(NONE,float8,float8)", "regoperator", "54023"),
        ("||/(NONE,no_such_type)", "regoperator", "42704"),
        ("||/(float8,NONE)", "regoperator", "42883"),
        ("4294967296", "regoper", "22003"),
        (" 597 ", "regoper", "42883"),
    ] {
        let sql = format!("SELECT '{input}'::{target}");
        assert_eq!(
            session.execute(&sql).unwrap_err().sqlstate(),
            expected,
            "{sql}"
        );
        let sql = format!("SELECT to_{target}('{input}')");
        assert_eq!(
            session.execute(&sql).unwrap().rows[0][0],
            SqlValue::Null,
            "{sql}"
        );
    }
    for sql in ["SELECT 'a.b.||/'::regoper", "SELECT to_regoper('a.b.||/')"] {
        assert_eq!(
            session.execute(sql).unwrap_err().sqlstate(),
            "0A000",
            "{sql}"
        );
    }
    let result = session.execute(
        "SELECT '\"pg_catalog\" . \"||/\"'::regoper::oid, 'pg_catalog.+(numeric(6,2),numeric)'::regoperator::oid"
    ).unwrap();
    assert_eq!(
        result.rows,
        vec![vec![SqlValue::Int(597), SqlValue::Int(1758)]]
    );
}

#[test]
fn operator_references_follow_explicit_catalog_search_order() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE SCHEMA operator_scope;
         CREATE OPERATOR operator_scope.||/ (RIGHTARG = float8, FUNCTION = pg_catalog.dcbrt);
         SET search_path TO operator_scope, pg_catalog",
        )
        .unwrap();
    let rows = session
        .execute(
            "SELECT '||/'::regoper::oid = 'operator_scope.||/'::regoper::oid,
                'pg_catalog.||/(NONE,float8)'::regoperator::text,
                '597'::regoper::text",
        )
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            SqlValue::Bool(true),
            SqlValue::String("pg_catalog.||/(NONE,double precision)".into()),
            SqlValue::String("pg_catalog.||/".into()),
        ]]
    );
    let result = session.execute("SELECT ||/ (8::float8)").unwrap();
    assert_eq!(result.rows, vec![vec![SqlValue::Float(2.0)]]);
    assert_eq!(result.column_types, [Some("float8".into())]);

    let catalog = session
        .execute(
            "SELECT oprcode::oid, oprresult::oid FROM pg_operator
         WHERE oid = 'operator_scope.||/'::regoper::oid",
        )
        .unwrap();
    assert_eq!(
        catalog.rows,
        vec![vec![SqlValue::Int(231), SqlValue::Int(701)]]
    );
    assert_eq!(
        session
            .execute("SELECT 'pg_catalog.dcbrt(double precision)'::regprocedure::oid")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(231)]]
    );
    session
        .execute("SET search_path TO pg_catalog, operator_scope")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT '||/'::regoper::oid, '597'::regoper::text")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(597), SqlValue::String("||/".into())]]
    );
}

#[test]
fn operator_reference_function_notation_is_a_typed_cast() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let statement = r#"SELECT regoper('||/'), "pg_catalog"."regoperator"('+(integer,integer)'::text),
                              regoper(NULL), regoper(597::oid), regoper(597::regoperator),
                              regoper(-1), regoperator(597::regoper)"#;
    let result = session.execute(statement).unwrap();
    let columns = [
        "regoper",
        "regoperator",
        "regoper",
        "regoper",
        "regoper",
        "regoper",
        "regoperator",
    ];
    assert_eq!(result.columns, columns);
    assert_eq!(
        result.column_types,
        columns
            .iter()
            .map(|kind| Some(kind.to_string()))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::Int(597),
            SqlValue::Int(551),
            SqlValue::Null,
            SqlValue::Int(597),
            SqlValue::Int(597),
            SqlValue::Int(4_294_967_295),
            SqlValue::Int(597),
        ]]
    );

    let from = "SELECT regoper(v), pg_catalog.regoper(v)::oid FROM (VALUES ('||/'::text)) t(v)";
    let result = session.execute(from).unwrap();
    assert_eq!(result.columns, ["regoper", "regoper"]);
    assert_eq!(
        result.rows,
        vec![vec![SqlValue::Int(597), SqlValue::Int(597)]]
    );
    for (sql, state) in [
        ("SELECT regoper(597::bigint)", "42883"),
        ("SELECT regoper(597::smallint)", "42883"),
        ("SELECT regoper(true) WHERE false", "42883"),
        ("SELECT regoper('not an operator')", "42602"),
        ("SELECT regoper('+')", "42725"),
    ] {
        assert_eq!(session.execute(sql).unwrap_err().sqlstate(), state, "{sql}");
    }
    drop(session);
    let describe = |query| bicdb_sql::infer_query_result_columns_for_describe(&db, query);
    assert_eq!(
        describe(statement).unwrap().unwrap(),
        columns
            .into_iter()
            .map(|kind| (kind.to_string(), Some(kind.to_string())))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        describe(from).unwrap().unwrap(),
        vec![
            ("regoper".into(), Some("regoper".into())),
            ("regoper".into(), Some("oid".into()))
        ]
    );
    assert_eq!(
        describe("SELECT regoper('missing')")
            .unwrap_err()
            .sqlstate(),
        "42883"
    );
    assert_eq!(
        describe("SELECT regoper(true) WHERE false")
            .unwrap_err()
            .sqlstate(),
        "42883"
    );
    assert_eq!(
        describe("SELECT regoper('missing'::text)")
            .unwrap()
            .unwrap(),
        vec![("regoper".into(), Some("regoper".into()))]
    );
    assert_eq!(bicdb_sql::pg_type_oid_by_name("regoper"), Some(2203));
    assert_eq!(bicdb_sql::pg_type_oid_by_name("regoperator"), Some(2204));
}

#[test]
fn operator_reference_notation_prefers_exact_visible_routines() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute(
        "CREATE SCHEMA operator_cast_scope;
         CREATE FUNCTION operator_cast_scope.regoper(text) RETURNS bigint LANGUAGE SQL AS 'SELECT 73::bigint';
         CREATE FUNCTION operator_cast_scope.regoper(bigint) RETURNS int LANGUAGE SQL AS 'SELECT 94';
         SET search_path TO operator_cast_scope, pg_catalog"
    ).unwrap();
    let sql = "SELECT regoper('||/')::oid, regoper('||/'::text), regoper(597::bigint),
                      pg_catalog.regoper('||/'::text)";
    let result = session.execute(sql).unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::Int(597),
            SqlValue::Int(73),
            SqlValue::Int(94),
            SqlValue::Int(597)
        ]]
    );
    let visible_gucs = session.session_gucs().clone();
    session
        .execute(
            "CREATE FUNCTION operator_cast_scope.regoper(text, integer DEFAULT 0)
             RETURNS integer LANGUAGE SQL AS 'SELECT 42'",
        )
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT regoper('||/'::text)")
            .unwrap_err()
            .sqlstate(),
        "42725"
    );
    assert_eq!(
        session.execute("SELECT regoper('||/')").unwrap().rows,
        vec![vec![SqlValue::Int(597)]]
    );
    session
        .execute(
            "DROP FUNCTION operator_cast_scope.regoper(text, integer);
                  SET search_path TO pg_catalog, public",
        )
        .unwrap();
    assert_eq!(
        session.execute("SELECT regoper('||/'::text)").unwrap().rows,
        vec![vec![SqlValue::Int(597)]]
    );
    drop(session);
    let described = bicdb_sql::infer_query_result_columns_for_describe_with_session(
        &db,
        "SELECT regoper('||/'::text), pg_catalog.regoper('||/'::text)",
        &visible_gucs,
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        described,
        vec![
            ("regoper".into(), Some("int8".into())),
            ("regoper".into(), Some("regoper".into()))
        ]
    );
}

#[test]
fn dcbrt_calls_use_the_catalog_float8_signature() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let result = session
        .execute(
            "SELECT dcbrt(8), pg_catalog.dcbrt('-8'::numeric), dcbrt(NULL::float8),
                dcbrt('-Infinity'::float8), dcbrt('NaN'::float8)",
        )
        .unwrap();
    assert_eq!(result.column_types, vec![Some("float8".into()); 5]);
    assert_eq!(
        result.rows[0][..3],
        [SqlValue::Float(2.0), SqlValue::Float(-2.0), SqlValue::Null]
    );
    assert_eq!(result.rows[0][3], SqlValue::Float(f64::NEG_INFINITY));
    assert!(matches!(result.rows[0][4], SqlValue::Float(value) if value.is_nan()));
    for sql in ["SELECT dcbrt(true)", "SELECT pg_catalog.dcbrt('8'::text)"] {
        assert_eq!(
            session.execute(sql).unwrap_err().sqlstate(),
            "42883",
            "{sql}"
        );
    }
}

#[test]
fn pg_catalog_int8_shift_procedures_bind_exact_signature_and_keep_bigint() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let sql = "SELECT (pg_catalog.int8shl((-1)::bigint, '63') + 1) AS shifted,
                      int8shr('-9223372036854775808'::bigint, 63) AS signed,
                      int8shl(1::smallint, 64::smallint) AS wrapped,
                      int8shr(NULL::bigint, 1) AS absent";
    let mut session = SqlSession::new(&mut db);
    let result = session.execute(sql).unwrap();
    assert_eq!(result.column_types, vec![Some("int8".into()); 4]);
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::Int(i64::MIN + 1),
            SqlValue::Int(-1),
            SqlValue::Int(1),
            SqlValue::Null,
        ]]
    );
    for (sql, state) in [
        ("SELECT int8shl(1::bigint, 63::bigint)", "42883"),
        ("SELECT pg_catalog.int8shr(1, '1'::text)", "42883"),
        ("SELECT int8shl(NULL, 'no')", "22P02"),
        ("SELECT int8shl(1, '2147483648')", "22003"),
    ] {
        assert_eq!(session.execute(sql).unwrap_err().sqlstate(), state, "{sql}");
    }
    let procedures = session
        .execute(
            "SELECT oid, prorettype, proargtypes::text, proisstrict, provolatile, proparallel
         FROM pg_catalog.pg_proc WHERE oid IN (1908, 1909) ORDER BY oid",
        )
        .unwrap();
    assert_eq!(
        procedures.rows,
        [1908, 1909].map(|oid| vec![
            SqlValue::Int(oid),
            SqlValue::Int(20),
            SqlValue::String("20 23".into()),
            SqlValue::Bool(true),
            SqlValue::String("i".into()),
            SqlValue::String("s".into()),
        ])
    );
    let aliases = session
        .execute(
            "SELECT 'pg_catalog.int8shl(bigint,integer)'::regprocedure::oid,
                'pg_catalog.int8shr(bigint,integer)'::regprocedure::oid",
        )
        .unwrap();
    assert_eq!(
        aliases.rows,
        vec![vec![SqlValue::Int(1908), SqlValue::Int(1909)]]
    );

    let gucs = session.session_gucs().clone();
    drop(session);
    let described =
        bicdb_sql::infer_query_result_columns_for_describe_with_session(&db, sql, &gucs, None)
            .unwrap()
            .unwrap();
    assert_eq!(
        described,
        ["shifted", "signed", "wrapped", "absent"].map(|name| (name.into(), Some("int8".into())))
    );
}

#[test]
fn pg_catalog_int8_shift_procedure_keeps_bigint_in_a_reopened_check() {
    let root = tempfile::tempdir().unwrap();
    {
        let mut db = BicDb::open(root.path()).unwrap();
        SqlSession::new(&mut db)
            .execute(
                "CREATE TABLE shift_check(n bigint
                 CHECK ((pg_catalog.int8shl(n, 63) + 1) < 0));
             INSERT INTO shift_check VALUES (1)",
            )
            .unwrap();
    }
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("INSERT INTO shift_check VALUES (-1)")
        .unwrap();
    assert_eq!(
        session
            .execute("INSERT INTO shift_check VALUES (2)")
            .unwrap_err()
            .sqlstate(),
        "23514"
    );
}
