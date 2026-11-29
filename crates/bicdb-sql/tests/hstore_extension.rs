//! The hstore extension: its type and operators exist only while the
//! extension is installed.
use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

fn text(value: &str) -> SqlValue {
    SqlValue::String(value.into())
}

#[test]
fn hstore_type_operators_and_lifecycle() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    assert!(sql.execute("SELECT 'a=>1'::hstore").is_err());
    sql.execute("CREATE EXTENSION hstore; CREATE TABLE attrs(id INT, h hstore)")
        .unwrap();
    sql.execute("INSERT INTO attrs VALUES (1, 'b=>2, a=>1'), (2, 'c=>NULL')")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT h, h -> 'a', h ? 'c', h @> 'a=>1' FROM attrs ORDER BY id")
            .unwrap()
            .rows,
        vec![
            vec![
                text("\"a\"=>\"1\", \"b\"=>\"2\""),
                text("1"),
                SqlValue::Bool(false),
                SqlValue::Bool(true)
            ],
            vec![
                text("\"c\"=>NULL"),
                SqlValue::Null,
                SqlValue::Bool(true),
                SqlValue::Bool(false)
            ],
        ]
    );
    assert_eq!(
        sql.execute("DROP EXTENSION hstore").unwrap_err().sqlstate(),
        "2BP01"
    );
    assert_eq!(
        sql.execute("SELECT exist(h, 'a'), defined(h, 'c'), delete(h, 'a'), slice(h, ARRAY['b']) FROM attrs WHERE id = 1")
            .unwrap()
            .rows,
        vec![vec![
            SqlValue::Bool(true),
            SqlValue::Bool(false),
            text("\"b\"=>\"2\""),
            text("\"b\"=>\"2\"")
        ]]
    );
    // DROP EXTENSION also runs inside a statement batch.
    sql.execute("DROP TABLE attrs; DROP EXTENSION hstore")
        .unwrap();
    assert!(sql.execute("SELECT 'a=>1'::hstore").is_err());
}

#[test]
fn available_extensions_reports_native_defaults_and_installation() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    let query = "SELECT name, default_version, installed_version
                 FROM pg_catalog.pg_available_extensions
                 WHERE name IN ('hstore','plpgsql') ORDER BY name";
    let initial = sql.execute(query).unwrap();
    assert_eq!(
        initial.column_types,
        [
            Some("name".into()),
            Some("text".into()),
            Some("text".into())
        ]
    );
    assert_eq!(
        initial.rows,
        [
            [
                SqlValue::String("hstore".into()),
                SqlValue::String("1.8".into()),
                SqlValue::Null
            ],
            [
                SqlValue::String("plpgsql".into()),
                SqlValue::String("1.0".into()),
                SqlValue::String("1.0".into())
            ],
        ]
    );
    sql.execute("CREATE EXTENSION hstore").unwrap();
    let installed = sql.execute(query).unwrap();
    assert_eq!(installed.rows[0][2], SqlValue::String("1.8".into()));
    assert_eq!(
        sql.execute("SELECT extversion FROM pg_extension WHERE extname='hstore'")
            .unwrap()
            .rows,
        [[SqlValue::String("1.8".into())]]
    );
    sql.execute("DROP EXTENSION hstore").unwrap();
    assert_eq!(sql.execute(query).unwrap().rows, initial.rows);
}
