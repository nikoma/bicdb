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
