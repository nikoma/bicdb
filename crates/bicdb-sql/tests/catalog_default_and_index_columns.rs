use bicdb_core::{BicDb, DbConfig};
use bicdb_sql::{SqlSession, SqlValue};

#[test]
fn catalog_default_expressions_preserve_literal_values_and_array_bounds() {
    let root = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(root.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE TABLE default_samples(id INT PRIMARY KEY, label VARCHAR DEFAULT 'it''s ready', n INT DEFAULT 7, enabled BOOLEAN DEFAULT true, data JSONB DEFAULT '{}'::jsonb, tags TEXT[] DEFAULT '{}', bounded INT[] DEFAULT '[0:1]={8,9}'::int[])").unwrap();
    let rows = session.execute("SELECT a.attname,pg_get_expr(d.adbin,d.adrelid) FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid='default_samples'::regclass ORDER BY a.attnum").unwrap().rows;
    assert_eq!(rows.len(), 6);
    assert_eq!(
        rows[0][1],
        SqlValue::String("'it''s ready'::varchar".into())
    );
    assert_eq!(rows[1][1], SqlValue::String("7".into()));
    assert_eq!(rows[2][1], SqlValue::String("true".into()));
    assert_eq!(rows[3][1], SqlValue::String("'{}'::jsonb".into()));
    assert_eq!(rows[4][1], SqlValue::String("'{}'::text[]".into()));
    assert_eq!(rows[5][1], SqlValue::String("'[0:1]={8,9}'::int4[]".into()));
    // Reusing each catalog expression must preserve the original value.
    let expressions = rows
        .iter()
        .map(|r| r[1].to_cell())
        .collect::<Vec<_>>()
        .join(",");
    let projected = session
        .execute(&format!("SELECT {expressions}"))
        .unwrap()
        .rows;
    session
        .execute("INSERT INTO default_samples(id) VALUES(1)")
        .unwrap();
    let stored = session
        .execute("SELECT label,n,enabled,data,tags,bounded FROM default_samples")
        .unwrap()
        .rows;
    assert_eq!(projected, stored);
}

#[test]
fn catalog_bit_defaults_distinguish_bit_literals_from_strings() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE bit_defaults (
                 b1 bit(4) DEFAULT '1001',
                 b2 bit(4) DEFAULT B'0101',
                 b3 bit varying(5) DEFAULT '1001',
                 b4 bit varying(5) DEFAULT B'0101',
                 b5 varbit DEFAULT (X'9')
             )",
        )
        .unwrap();
    let rows = session
        .execute(
            "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef
             WHERE adrelid='bit_defaults'::regclass ORDER BY adnum",
        )
        .unwrap()
        .rows;
    let definitions: Vec<_> = rows.iter().map(|row| row[0].to_cell()).collect();
    assert_eq!(
        definitions,
        [
            "'1001'::\"bit\"",
            "'0101'::\"bit\"",
            "'1001'::bit varying",
            "'0101'::\"bit\"",
            "'1001'::\"bit\"",
        ],
    );
    let stored = session
        .execute("INSERT INTO bit_defaults DEFAULT VALUES RETURNING *")
        .unwrap()
        .rows;
    assert_eq!(
        stored[0].iter().map(SqlValue::to_cell).collect::<Vec<_>>(),
        ["1001", "0101", "1001", "0101", "1001"],
    );
}

#[test]
fn index_definition_column_overload_returns_expressions_instead_of_whole_ddl() {
    let root = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(root.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE TABLE index_samples(id INT PRIMARY KEY,a INT,b TEXT); CREATE INDEX sample_parts ON index_samples(a DESC,lower(b))").unwrap();
    let rows=session.execute("SELECT pg_get_indexdef('sample_parts'::regclass,1,true),pg_get_indexdef('sample_parts'::regclass,2,true),pg_get_indexdef('sample_parts'::regclass,99,true),pg_get_indexdef('sample_parts'::regclass,-1,true),pg_get_indexdef('sample_parts'::regclass,1,NULL)").unwrap().rows;
    assert_eq!(
        rows,
        vec![vec![
            SqlValue::String("a".into()),
            SqlValue::String("lower(b)".into()),
            SqlValue::String("".into()),
            SqlValue::String("".into()),
            SqlValue::Null
        ]]
    );
}

#[test]
fn catalog_introspection_uses_all_predicates_and_preserves_alias_independence() {
    let root = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(root.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE TABLE catalog_samples(id BIGSERIAL PRIMARY KEY,role VARCHAR DEFAULT 'member',n INT DEFAULT 4)").unwrap();
    let prefix = "SELECT a.attname, format_type(a.atttypid,a.atttypmod),pg_get_expr(d.adbin,d.adrelid),a.attnotnull,a.atttypid,a.atttypmod,c.collname,col_description(a.attrelid,a.attnum) AS comment,attidentity AS identity,attgenerated AS attgenerated FROM pg_attribute a LEFT JOIN pg_attrdef d ON a.attrelid=d.adrelid AND a.attnum=d.adnum LEFT JOIN pg_type t ON a.atttypid=t.oid LEFT JOIN pg_collation c ON a.attcollation=c.oid AND a.attcollation<>t.typcollation WHERE a.attrelid='catalog_samples'::regclass AND a.attnum>0 AND NOT a.attisdropped";
    let rows = session
        .execute(&format!("{prefix} ORDER BY a.attnum"))
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1][2], SqlValue::String("'member'::varchar".into()));
    assert_eq!(rows[2][2], SqlValue::String("4".into()));
    assert!(session
        .execute(&format!("{prefix} AND false ORDER BY a.attnum"))
        .unwrap()
        .rows
        .is_empty());
    let renamed = prefix
        .replace("a.", "attribute_row.")
        .replace("pg_attribute a ", "pg_attribute attribute_row ");
    assert_eq!(
        session
            .execute(&format!("{renamed} ORDER BY attribute_row.attnum"))
            .unwrap()
            .rows,
        rows
    );
    let prefix="SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) WHERE i.indrelid = 'catalog_samples'::regclass AND i.indisprimary";
    assert_eq!(
        session
            .execute(&format!(
                "{prefix} ORDER BY array_position(i.indkey,a.attnum)"
            ))
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("id".into())]]
    );
    assert!(session
        .execute(&format!(
            "{prefix} AND false ORDER BY array_position(i.indkey,a.attnum)"
        ))
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn vector_quantifiers_use_resolved_types_and_do_not_accept_plain_text() {
    let root = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(root.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE TABLE vector_samples(id INT PRIMARY KEY,v INT2VECTOR,o OIDVECTOR,txt TEXT); INSERT INTO vector_samples VALUES(1,'1 2','3 4','1 2')").unwrap();
    assert_eq!(
        session
            .execute("SELECT 2=ANY(v),3<ALL(o) FROM vector_samples")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Bool(true), SqlValue::Bool(false)]]
    );
    assert_eq!(
        session
            .execute("SELECT 2=ANY('1 2'::int2vector)")
            .unwrap()
            .rows,
        vec![vec![SqlValue::Bool(true)]]
    );
    assert!(session
        .execute("SELECT 2=ANY(txt) FROM vector_samples")
        .is_err());
    assert!(session.execute("SELECT 2=ANY('1 2')").is_err());
}

fn catalog_session_db() -> (tempfile::TempDir, BicDb) {
    let root = tempfile::tempdir().unwrap();
    let db = BicDb::open_with_config(root.path(), DbConfig::default().with_fsync(false)).unwrap();
    (root, db)
}

fn text(value: &str) -> SqlValue {
    SqlValue::String(value.to_string())
}

/// information_schema.columns reports the SQL-standard type names and the
/// size, precision and scale metadata PostgreSQL 16 reports for the same
/// declarations.
#[test]
fn information_schema_columns_reports_type_precision_metadata() {
    let (_root, mut db) = catalog_session_db();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE DOMAIN amount AS NUMERIC(7,3)")
        .unwrap();
    session
        .execute(
            "CREATE TABLE typed_columns (
                n10 NUMERIC(10), n102 NUMERIC(10,2), n NUMERIC, v60 VARCHAR(60),
                c1 CHAR(1), ts TIMESTAMP, tstz TIMESTAMP WITH TIME ZONE, b BYTEA,
                t TEXT, i2 SMALLINT, i4 INTEGER, i8 BIGINT, ts3 TIMESTAMP(3),
                d DATE, f8 DOUBLE PRECISION, f4 REAL, tm TIME, tmtz TIME WITH TIME ZONE,
                iv INTERVAL, ivds INTERVAL DAY TO SECOND(3), dom amount)",
        )
        .unwrap();
    let rows = session
        .execute(
            "SELECT column_name, data_type, character_maximum_length, character_octet_length,
                    numeric_precision, numeric_precision_radix, numeric_scale,
                    datetime_precision, interval_type, udt_name
             FROM information_schema.columns
             WHERE table_name = 'typed_columns' ORDER BY ordinal_position",
        )
        .unwrap()
        .rows;
    let null = SqlValue::Null;
    let int = SqlValue::Int;
    #[rustfmt::skip]
    let expected = vec![
        vec![text("n10"), text("numeric"), null.clone(), null.clone(), int(10), int(10), int(0), null.clone(), null.clone(), text("numeric")],
        vec![text("n102"), text("numeric"), null.clone(), null.clone(), int(10), int(10), int(2), null.clone(), null.clone(), text("numeric")],
        vec![text("n"), text("numeric"), null.clone(), null.clone(), null.clone(), int(10), null.clone(), null.clone(), null.clone(), text("numeric")],
        vec![text("v60"), text("character varying"), int(60), int(240), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), text("varchar")],
        vec![text("c1"), text("character"), int(1), int(4), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), text("bpchar")],
        vec![text("ts"), text("timestamp without time zone"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(6), null.clone(), text("timestamp")],
        vec![text("tstz"), text("timestamp with time zone"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(6), null.clone(), text("timestamptz")],
        vec![text("b"), text("bytea"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), text("bytea")],
        vec![text("t"), text("text"), null.clone(), int(1_073_741_824), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), text("text")],
        vec![text("i2"), text("smallint"), null.clone(), null.clone(), int(16), int(2), int(0), null.clone(), null.clone(), text("int2")],
        vec![text("i4"), text("integer"), null.clone(), null.clone(), int(32), int(2), int(0), null.clone(), null.clone(), text("int4")],
        vec![text("i8"), text("bigint"), null.clone(), null.clone(), int(64), int(2), int(0), null.clone(), null.clone(), text("int8")],
        vec![text("ts3"), text("timestamp without time zone"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(3), null.clone(), text("timestamp")],
        vec![text("d"), text("date"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(0), null.clone(), text("date")],
        vec![text("f8"), text("double precision"), null.clone(), null.clone(), int(53), int(2), null.clone(), null.clone(), null.clone(), text("float8")],
        vec![text("f4"), text("real"), null.clone(), null.clone(), int(24), int(2), null.clone(), null.clone(), null.clone(), text("float4")],
        vec![text("tm"), text("time without time zone"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(6), null.clone(), text("time")],
        vec![text("tmtz"), text("time with time zone"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(6), null.clone(), text("timetz")],
        vec![text("iv"), text("interval"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(6), null.clone(), text("interval")],
        vec![text("ivds"), text("interval"), null.clone(), null.clone(), null.clone(), null.clone(), null.clone(), int(3), text("DAY TO SECOND(3)"), text("interval")],
        vec![text("dom"), text("numeric"), null.clone(), null.clone(), int(7), int(10), int(3), null.clone(), null.clone(), text("numeric")],
    ];
    for (row, expected) in rows.iter().zip(&expected) {
        assert_eq!(row, expected);
    }
    assert_eq!(rows.len(), expected.len());
}

/// information_schema.views and information_schema.triggers exist, with
/// one trigger row per event and PostgreSQL's action ordering.
#[test]
fn information_schema_views_and_triggers_list_catalog_objects() {
    let (_root, mut db) = catalog_session_db();
    let mut session = SqlSession::new(&mut db);
    for sql in [
        "CREATE SCHEMA s1",
        "CREATE TABLE s1.tt (a INT, b INT)",
        "CREATE FUNCTION trgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE TRIGGER z_trg BEFORE INSERT OR UPDATE ON s1.tt FOR EACH ROW EXECUTE FUNCTION trgf()",
        "CREATE TRIGGER a_trg BEFORE INSERT ON s1.tt FOR EACH ROW WHEN (NEW.a > 0) EXECUTE FUNCTION trgf()",
        "CREATE TRIGGER st_trg AFTER DELETE ON s1.tt FOR EACH STATEMENT EXECUTE FUNCTION trgf()",
        "CREATE VIEW s1.v1 AS SELECT a, b FROM s1.tt WHERE a > 1",
    ] {
        session.execute(sql).unwrap();
    }
    let triggers = session
        .execute(
            "SELECT trigger_schema, trigger_name, event_manipulation, event_object_schema,
                    event_object_table, action_order, action_condition, action_statement,
                    action_orientation, action_timing
             FROM information_schema.triggers
             WHERE event_object_schema = 's1'
             ORDER BY trigger_name, event_manipulation",
        )
        .unwrap()
        .rows;
    let row = |name: &str,
               event: &str,
               order: i64,
               condition: SqlValue,
               orientation: &str,
               timing: &str| {
        vec![
            text("s1"),
            text(name),
            text(event),
            text("s1"),
            text("tt"),
            SqlValue::Int(order),
            condition,
            text("EXECUTE FUNCTION trgf()"),
            text(orientation),
            text(timing),
        ]
    };
    assert_eq!(
        triggers,
        vec![
            row("a_trg", "INSERT", 1, text("(new.a > 0)"), "ROW", "BEFORE"),
            row("st_trg", "DELETE", 1, SqlValue::Null, "STATEMENT", "AFTER"),
            row("z_trg", "INSERT", 2, SqlValue::Null, "ROW", "BEFORE"),
            row("z_trg", "UPDATE", 1, SqlValue::Null, "ROW", "BEFORE"),
        ]
    );
    let views = session
        .execute(
            "SELECT table_schema, table_name, check_option, is_updatable, is_insertable_into,
                    view_definition IS NOT NULL
             FROM information_schema.views WHERE table_schema = 's1'",
        )
        .unwrap()
        .rows;
    assert_eq!(
        views,
        vec![vec![
            text("s1"),
            text("v1"),
            text("NONE"),
            // An automatically updatable view, as PostgreSQL reports it.
            text("YES"),
            text("YES"),
            SqlValue::Bool(true),
        ]]
    );
}

/// Like PostgreSQL, a role sees only the views and trigger tables it has
/// privileges on, and a view's definition only when it owns the view.
#[test]
fn information_schema_views_and_triggers_respect_role_privileges() {
    let (_root, mut db) = catalog_session_db();
    {
        let mut owner = SqlSession::new(&mut db);
        for sql in [
            "CREATE ROLE reader LOGIN NOSUPERUSER",
            "CREATE TABLE hidden_t (a INT)",
            "CREATE TABLE shared_t (a INT)",
            "CREATE FUNCTION audit_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE TRIGGER hidden_trg AFTER INSERT ON hidden_t FOR EACH ROW EXECUTE FUNCTION audit_f()",
            "CREATE TRIGGER shared_trg AFTER INSERT ON shared_t FOR EACH ROW EXECUTE FUNCTION audit_f()",
            "CREATE VIEW hidden_v AS SELECT a FROM hidden_t",
            "CREATE VIEW shared_v AS SELECT a FROM shared_t",
            "GRANT SELECT ON shared_v TO reader",
            "GRANT SELECT ON shared_t TO reader",
            "GRANT INSERT ON shared_t TO reader",
        ] {
            owner.execute(sql).unwrap();
        }
    }
    let mut reader = SqlSession::new_unprivileged(&mut db, "reader");
    assert_eq!(
        reader
            .execute("SELECT table_name, view_definition FROM information_schema.views")
            .unwrap()
            .rows,
        vec![vec![text("shared_v"), SqlValue::Null]]
    );
    assert_eq!(
        reader
            .execute("SELECT trigger_name FROM information_schema.triggers")
            .unwrap()
            .rows,
        vec![vec![text("shared_trg")]]
    );
}
