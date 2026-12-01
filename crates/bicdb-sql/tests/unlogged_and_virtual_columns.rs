//! UNLOGGED tables and VIRTUAL generated columns.
use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

fn text(value: &str) -> SqlValue {
    SqlValue::String(value.into())
}

#[test]
fn unlogged_tables_report_their_persistence_and_keep_their_rows() {
    let root = tempfile::tempdir().unwrap();
    {
        let mut db = BicDb::open(root.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        sql.execute("CREATE UNLOGGED TABLE cache_rows(id INT PRIMARY KEY, v TEXT); INSERT INTO cache_rows VALUES (1,'a')")
            .unwrap();
        assert_eq!(
            sql.execute("SELECT relpersistence FROM pg_class WHERE relname='cache_rows'")
                .unwrap()
                .rows,
            vec![vec![text("u")]]
        );
        sql.execute("ALTER TABLE cache_rows SET LOGGED").unwrap();
        assert_eq!(
            sql.execute("SELECT relpersistence FROM pg_class WHERE relname='cache_rows'")
                .unwrap()
                .rows,
            vec![vec![text("p")]]
        );
        sql.execute("ALTER TABLE cache_rows SET UNLOGGED").unwrap();
    }
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    assert_eq!(
        sql.execute("SELECT v, (SELECT relpersistence FROM pg_class WHERE relname='cache_rows') FROM cache_rows")
            .unwrap()
            .rows,
        vec![vec![text("a"), text("u")]]
    );
}

#[test]
fn virtual_generated_columns_compute_and_report_v() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TABLE gen(a INT, b INT GENERATED ALWAYS AS (a * 2) VIRTUAL, c INT GENERATED ALWAYS AS (a + 1), d INT GENERATED ALWAYS AS (a - 1) STORED, note TEXT DEFAULT 'GENERATED ALWAYS AS (0) VIRTUAL')")
        .unwrap();
    sql.execute("INSERT INTO gen(a) VALUES (3); UPDATE gen SET a = 5")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT a, b, c, d, note FROM gen")
            .unwrap()
            .rows,
        vec![vec![
            SqlValue::Int(5),
            SqlValue::Int(10),
            SqlValue::Int(6),
            SqlValue::Int(4),
            text("GENERATED ALWAYS AS (0) VIRTUAL")
        ]]
    );
    assert_eq!(
        sql.execute("SELECT attname, attgenerated FROM pg_attribute WHERE attrelid='gen'::regclass AND attnum > 0 ORDER BY attnum")
            .unwrap()
            .rows,
        vec![
            vec![text("a"), text("")],
            vec![text("b"), text("v")],
            vec![text("c"), text("v")],
            vec![text("d"), text("s")],
            vec![text("note"), text("")],
        ]
    );
    assert_eq!(
        sql.execute("CREATE INDEX gen_b ON gen (b)")
            .unwrap_err()
            .sqlstate(),
        "0A000"
    );
    sql.execute("ALTER TABLE gen ADD COLUMN e INT GENERATED ALWAYS AS (a * 10) VIRTUAL")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT e FROM gen").unwrap().rows,
        vec![vec![SqlValue::Int(50)]]
    );
}

#[test]
fn raw_inherit_resolves_each_relation_on_the_session_search_path() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    for statement in [
        r#"CREATE SCHEMA "ddl.bind""#,
        "CREATE TABLE public.path_parent(id int, value int)",
        "CREATE TABLE public.path_child(id int, value int)",
        "INSERT INTO public.path_child VALUES (90, 9)",
        r#"SET search_path = "ddl.bind", public"#,
        "CREATE TABLE path_parent(id int, value int GENERATED ALWAYS AS (id * 2) VIRTUAL)",
        r#"CREATE TABLE "Other.Parent"(id int, value int GENERATED ALWAYS AS (id * 3) VIRTUAL)"#,
        r#"CREATE TABLE "Path.Child"(id int, value int GENERATED ALWAYS AS (id * 4) VIRTUAL)"#,
        r#"INSERT INTO "Path.Child"(id) VALUES (7)"#,
        "CREATE TABLE plain_child(id int, value int)",
    ] {
        sql.execute(statement).unwrap();
    }

    for statement in [
        "ALTER TABLE plain_child INHERIT path_parent",
        r#"ALTER TABLE "Path.Child" INHERIT public.path_parent"#,
    ] {
        assert_eq!(sql.execute(statement).unwrap_err().sqlstate(), "42804");
    }

    sql.execute(r#"ALTER TABLE "Path.Child" INHERIT path_parent, INHERIT "Other.Parent""#)
        .unwrap();
    sql.execute("ALTER TABLE public.path_child INHERIT public.path_parent")
        .unwrap();
    for (query, id) in [
        ("SELECT id FROM path_parent", 7),
        (r#"SELECT id FROM "Other.Parent""#, 7),
        ("SELECT id FROM public.path_parent", 90),
    ] {
        assert_eq!(
            sql.execute(query).unwrap().rows,
            vec![vec![SqlValue::Int(id)]]
        );
    }

    sql.execute("BEGIN").unwrap();
    sql.execute(r#"ALTER TABLE "Path.Child" NO INHERIT "Other.Parent", NO INHERIT path_parent"#)
        .unwrap();
    assert!(sql
        .execute("SELECT id FROM path_parent")
        .unwrap()
        .rows
        .is_empty());
    sql.execute("ROLLBACK").unwrap();
    assert_eq!(
        sql.execute("SELECT id FROM path_parent").unwrap().rows,
        vec![vec![SqlValue::Int(7)]]
    );

    sql.execute("ALTER TABLE public.path_child NO INHERIT public.path_parent")
        .unwrap();
    assert!(sql
        .execute("SELECT id FROM public.path_parent")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn positional_insert_accepts_default_generated_slots_and_preserves_order() {
    for kind in ["STORED", "VIRTUAL"] {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        sql.execute(&format!(
            "CREATE TABLE gen_position(
                id int PRIMARY KEY,
                doubled int GENERATED ALWAYS AS (id * 2) {kind},
                note text DEFAULT 'tail'
             )"
        ))
        .unwrap();

        for statement in [
            "INSERT INTO gen_position VALUES (1)",
            "INSERT INTO gen_position VALUES (2, DEFAULT), (3, DEFAULT)",
            "INSERT INTO gen_position VALUES (4, DEFAULT, 'positional')",
            "INSERT INTO gen_position (id, note) VALUES (5, 'explicit')",
            "INSERT INTO gen_position (id, doubled) VALUES (6, DEFAULT)",
        ] {
            sql.execute(statement).unwrap();
        }
        for (statement, expected_state) in [
            ("INSERT INTO gen_position VALUES (7, 9)", "428C9"),
            (
                "INSERT INTO gen_position VALUES (7, DEFAULT), (8, 9)",
                "428C9",
            ),
            (
                "INSERT INTO gen_position (id, doubled) VALUES (7, 9)",
                "428C9",
            ),
            (
                "INSERT INTO gen_position VALUES (7, DEFAULT, DEFAULT, 8)",
                "42601",
            ),
            ("INSERT INTO gen_position (id, note) VALUES (7)", "42601"),
            ("INSERT INTO gen_position VALUES (7), (8, DEFAULT)", "42601"),
        ] {
            assert_eq!(
                sql.execute(statement).unwrap_err().sqlstate(),
                expected_state,
                "{kind}: {statement}"
            );
        }

        let rows = sql
            .execute("SELECT id, doubled, note FROM gen_position ORDER BY id")
            .unwrap()
            .rows;
        let expected = ["tail", "tail", "tail", "positional", "explicit", "tail"]
            .into_iter()
            .enumerate()
            .map(|(index, note)| {
                let id = index as i64 + 1;
                vec![SqlValue::Int(id), SqlValue::Int(id * 2), text(note)]
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, expected, "{kind}");
    }
}

#[test]
fn overriding_user_value_preserves_the_generated_column_position() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute(
        "CREATE TABLE gen_identity(
            id int PRIMARY KEY,
            doubled int GENERATED ALWAYS AS (id * 2) STORED,
            identity_id int GENERATED ALWAYS AS IDENTITY
         )",
    )
    .unwrap();
    sql.execute("INSERT INTO gen_identity OVERRIDING USER VALUE VALUES (7, DEFAULT, 999)")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT id, doubled, identity_id FROM gen_identity")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Int(7), SqlValue::Int(14), SqlValue::Int(1)]]
    );
}

#[test]
fn invalid_generated_declarations_are_rejected_before_publication() {
    for kind in ["STORED", "VIRTUAL"] {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        for (definition, expected_state, message) in [
            (
                format!("a int, b int GENERATED ALWAYS AS (a*2) {kind} GENERATED ALWAYS AS (a*3) {kind}"),
                "42601",
                "multiple generation clauses",
            ),
            (
                format!("a int, b int DEFAULT 5 GENERATED ALWAYS AS (a*2) {kind}"),
                "42601",
                "both default and generation expression",
            ),
            (
                format!("a int, b int GENERATED ALWAYS AS IDENTITY GENERATED ALWAYS AS (a*2) {kind}"),
                "42601",
                "both identity and generation expression",
            ),
            (
                format!("a int, b int GENERATED ALWAYS AS (b*2) {kind}"),
                "42P17",
                "cannot use generated column \"b\"",
            ),
            (
                format!("a int, b int GENERATED ALWAYS AS (c*2) {kind}, c int GENERATED ALWAYS AS (a*3) {kind}"),
                "42P17",
                "cannot use generated column \"c\"",
            ),
            (
                format!("a int, b int GENERATED ALWAYS AS (missing*2) {kind}"),
                "42703",
                "column \"missing\" does not exist",
            ),
            (
                format!("a int, b int GENERATED ALWAYS AS (num_nulls(bad_generated)) {kind}"),
                "42P17",
                "cannot use whole-row variable",
            ),
            (
                format!("a int, b bool GENERATED ALWAYS AS (xmin <> 37) {kind}"),
                "42P10",
                "cannot use system column \"xmin\"",
            ),
            (
                format!("a int, b int GENERATED ALWAYS AS ((SELECT a)) {kind}"),
                "0A000",
                "cannot use subquery in column generation expression",
            ),
        ] {
            let statement = format!("CREATE TABLE bad_generated({definition})");
            let error = sql.execute(&statement).unwrap_err();
            assert_eq!(error.sqlstate(), expected_state, "{statement}");
            assert!(error.postgres_message().contains(message), "{statement}: {error}");
        }
        assert_eq!(
            sql.execute("SELECT COUNT(*) FROM pg_class WHERE relname LIKE 'bad_generated%'")
                .unwrap()
                .rows,
            vec![vec![SqlValue::Int(0)]]
        );
    }
}

#[test]
fn generated_declarations_bind_base_columns_on_either_side() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    for statement in [
        "CREATE TABLE before_after(
            left_value int,
            total int GENERATED ALWAYS AS (left_value + right_value) STORED,
            right_value int
         )",
        "INSERT INTO before_after (left_value, right_value) VALUES (2, 3)",
        "CREATE TABLE generated_system_column(
            id int,
            origin oid GENERATED ALWAYS AS (tableoid) STORED
         )",
    ] {
        sql.execute(statement).unwrap();
    }
    assert_eq!(
        sql.execute("SELECT total FROM before_after").unwrap().rows,
        vec![vec![SqlValue::Int(5)]]
    );
}

#[test]
fn generated_column_usage_keeps_distinct_quoted_dependencies_for_enabled_owners() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    for statement in [
        r#"CREATE SCHEMA "dep.scope""#,
        r#"CREATE TABLE "dep.scope"."Same.Table" (
            "Base.Col" int,
            b int,
            g int GENERATED ALWAYS AS ("Base.Col" + "Base.Col" + b) STORED,
            v int GENERATED ALWAYS AS (b * 2) VIRTUAL,
            constant_number int GENERATED ALWAYS AS (1) STORED,
            note text DEFAULT 'Base.Col',
            origin oid GENERATED ALWAYS AS (tableoid) STORED
        )"#,
        r#"CREATE TABLE public."Same.Table" (
            b int,
            public_copy int GENERATED ALWAYS AS (b) STORED
        )"#,
        "CREATE ROLE dependency_owner",
        "CREATE ROLE dependency_member",
        "CREATE ROLE dependency_reader",
        r#"ALTER TABLE "dep.scope"."Same.Table" OWNER TO dependency_owner"#,
        "GRANT dependency_owner TO dependency_member",
        r#"GRANT USAGE ON SCHEMA "dep.scope" TO dependency_reader"#,
        r#"GRANT SELECT ON "dep.scope"."Same.Table" TO dependency_reader"#,
    ] {
        sql.execute(statement).unwrap();
    }

    let query = "SELECT table_name, column_name, dependent_column
                 FROM information_schema.column_column_usage
                 WHERE table_schema = 'dep.scope'
                 ORDER BY column_name, dependent_column";
    let expected = [
        ("Base.Col", "g"),
        ("b", "g"),
        ("b", "v"),
        ("tableoid", "origin"),
    ]
    .into_iter()
    .map(|(column, dependent)| vec![text("Same.Table"), text(column), text(dependent)])
    .collect::<Vec<_>>();
    assert_eq!(sql.execute(query).unwrap().rows, expected);
    for role in ["dependency_owner", "dependency_member", "dependency_reader"] {
        sql.execute(&format!("SET ROLE {role}")).unwrap();
        let rows = sql.execute(query).unwrap().rows;
        if role == "dependency_reader" {
            assert!(rows.is_empty());
        } else {
            assert_eq!(rows, expected, "{role}");
        }
        sql.execute("RESET ROLE").unwrap();
    }
    assert_eq!(
        sql.execute(
            "SELECT column_name, dependent_column
                     FROM information_schema.column_column_usage
                     WHERE table_schema = 'public' AND table_name = 'Same.Table'"
        )
        .unwrap()
        .rows,
        vec![vec![text("b"), text("public_copy")]]
    );
}
