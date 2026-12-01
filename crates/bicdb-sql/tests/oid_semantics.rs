use bicdb_core::{
    BicDb, BicDbError, DbConfig, IndexDefinition, IndexField, IndexKind, StorageMode,
    DEFAULT_SEGMENTS_DIR,
};
use bicdb_sql::{SqlSession, SqlValue};

fn checkpoint_embedded_segments(db: &mut BicDb) {
    let plan = db.checkpoint_begin().unwrap();
    db.checkpoint_write_segments(&plan).unwrap();
    db.checkpoint_truncate_wal(plan.keep_from()).unwrap();
}

fn embedded_segment_path(db: &BicDb, relation: &str) -> std::path::PathBuf {
    let collection = db
        .collections()
        .into_iter()
        .find(|collection| collection.name == relation)
        .unwrap();
    db.data_path()
        .join(DEFAULT_SEGMENTS_DIR)
        .join(format!("{}.seg", collection.storage()))
}

#[test]
fn oid_and_regclass_compare_by_relation_oid() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE oid_comparison (a int);
             INSERT INTO oid_comparison VALUES (1)",
        )
        .unwrap();
    assert_eq!(
        session
            .execute(
                "SELECT ctid IS NOT NULL, tableoid = 'oid_comparison'::regclass,
                        'oid_comparison'::regclass = tableoid,
                        to_regclass('oid_comparison') = tableoid
                 FROM oid_comparison WHERE tableoid = 'oid_comparison'::regclass",
            )
            .unwrap()
            .rows,
        vec![vec![SqlValue::Bool(true); 4]]
    );
    assert_eq!(
        session
            .execute(
                "SELECT NULL::oid = 'oid_comparison'::regclass,
                        'pg_class'::regclass < 1259::oid",
            )
            .unwrap()
            .rows,
        vec![vec![SqlValue::Null, SqlValue::Bool(false)]]
    );
}

#[test]
fn pg_relation_size_measures_the_embedded_table_and_respects_catalog_visibility() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(
        root.path(),
        DbConfig::default()
            .with_storage_mode(StorageMode::EmbeddedMemory)
            .with_auto_checkpoint_wal_bytes(0),
    )
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE relation_size_rows (id integer)")
        .unwrap();
    assert_eq!(
        session
            .execute(
                "SELECT pg_typeof(pg_relation_size('relation_size_rows')) = 'bigint'::regtype,
                        pg_relation_size('relation_size_rows'),
                        pg_relation_size('relation_size_rows', NULL),
                        pg_relation_size(4294967294::oid)",
            )
            .unwrap()
            .rows,
        [[
            SqlValue::Bool(true),
            SqlValue::Int(0),
            SqlValue::Null,
            SqlValue::Null,
        ]]
    );
    session
        .execute("INSERT INTO relation_size_rows VALUES (1)")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT id, pg_relation_size(tableoid) FROM relation_size_rows")
            .unwrap()
            .rows,
        [[SqlValue::Int(1), SqlValue::Int(0)]]
    );
    drop(session);
    checkpoint_embedded_segments(&mut db);
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        session
            .execute("SELECT pg_relation_size('relation_size_rows'::regclass) > 0")
            .unwrap()
            .rows,
        [[SqlValue::Bool(true)]]
    );
    assert_eq!(
        session
            .execute(
                "SELECT pg_relation_size(tableoid) > 0,
                        pg_relation_size(tableoid) = pg_catalog.pg_relation_size('relation_size_rows', 'main'),
                        pg_relation_size(tableoid, 'fsm'), pg_relation_size(tableoid, 'vm'),
                        pg_relation_size(tableoid, 'init')
                 FROM relation_size_rows",
            )
            .unwrap()
            .rows,
        [[
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::Int(0),
            SqlValue::Int(0),
            SqlValue::Int(0),
        ]]
    );
    for (query, state) in [
        (
            "SELECT pg_relation_size('relation_size_rows', 'MAIN')",
            "22023",
        ),
        ("SELECT pg_relation_size('no_such_relation')", "42P01"),
    ] {
        assert_eq!(session.execute(query).unwrap_err().sqlstate(), state);
    }
    session
        .execute("CREATE ROLE relation_size_reader; SET ROLE relation_size_reader")
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT pg_relation_size('relation_size_rows')")
            .unwrap()
            .rows,
        [[SqlValue::Null]]
    );
    session
        .execute(
            "RESET ROLE;
             GRANT SELECT ON relation_size_rows TO relation_size_reader;
             SET ROLE relation_size_reader",
        )
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT pg_relation_size('relation_size_rows') > 0")
            .unwrap()
            .rows,
        [[SqlValue::Bool(true)]]
    );
    session
        .execute("RESET ROLE; DELETE FROM relation_size_rows")
        .unwrap();
    drop(session);
    let segment = embedded_segment_path(&db, "relation_size_rows");
    std::fs::remove_file(segment).unwrap();
    assert!(matches!(
        db.embedded_collection_size_bytes("relation_size_rows"),
        Err(BicDbError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
    ));
}

#[test]
fn pg_relation_size_can_prove_absence_of_paged_relation_storage() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(
        root.path(),
        DbConfig::default().with_storage_mode(StorageMode::ServerPaged),
    )
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE sz2 (a integer);
             CREATE TABLE other_heap (a integer);
             INSERT INTO other_heap VALUES (9);",
        )
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT pg_relation_size('sz2')")
            .unwrap()
            .rows,
        [[SqlValue::Int(0)]],
    );
    session.execute("INSERT INTO sz2 VALUES (31)").unwrap();
    assert_eq!(
        session
            .execute("SELECT pg_relation_size('sz2')")
            .unwrap_err()
            .sqlstate(),
        "0A000",
    );
    session.execute("DELETE FROM sz2 WHERE a = 31").unwrap();
    assert_eq!(
        session.execute("SELECT count(*) FROM sz2").unwrap().rows,
        [[SqlValue::Int(0)]],
    );
    assert_eq!(
        session
            .execute("SELECT pg_relation_size('sz2')")
            .unwrap_err()
            .sqlstate(),
        "0A000",
        "the retained row head still represents allocated shared storage",
    );
}

#[test]
fn pg_relation_sizes_are_zero_for_storage_less_catalog_objects() {
    for storage in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open_with_config(
            root.path(),
            DbConfig::default()
                .with_storage_mode(storage.clone())
                .with_auto_checkpoint_wal_bytes(0),
        )
        .unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE TABLE size_parent (k int) PARTITION BY RANGE (k);
                 CREATE TABLE size_leaf PARTITION OF size_parent FOR VALUES FROM (0) TO (10);
                 CREATE INDEX size_parent_idx ON ONLY size_parent (k);
                 CREATE VIEW size_view AS SELECT k FROM size_parent;
                 INSERT INTO size_parent VALUES (3)",
            )
            .unwrap();
        for object in ["size_parent", "size_parent_idx", "size_view"] {
            assert_eq!(
                session
                    .execute(&format!(
                        "SELECT pg_relation_size('{object}'::regclass),
                                pg_relation_size('{object}'::regclass, 'init'),
                        pg_indexes_size('{object}'::regclass),
                                pg_table_size('{object}'::regclass),
                                pg_total_relation_size('{object}'::regclass)"
                    ))
                    .unwrap()
                    .rows,
                [vec![SqlValue::Int(0); 5]],
                "{storage:?}: {object}"
            );
            assert_eq!(
                session
                    .execute(&format!("SELECT pg_relation_size('{object}', 'invalid')"))
                    .unwrap_err()
                    .sqlstate(),
                "22023"
            );
        }
        if storage == StorageMode::EmbeddedMemory {
            drop(session);
            checkpoint_embedded_segments(&mut db);
            let mut session = SqlSession::new(&mut db);
            assert_eq!(
                session
                    .execute("SELECT pg_relation_size('size_leaf') > 0")
                    .unwrap()
                    .rows,
                [[SqlValue::Bool(true)]]
            );
        }
    }
}

#[test]
fn pg_database_size_resolves_oids_through_the_database_catalog() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        session
            .execute(
                "SELECT pg_database_size(oid) > 0,
                        pg_database_size(oid) = pg_database_size(datname),
                        pg_database_size(NULL::oid) IS NULL
                 FROM pg_database WHERE datname = current_database()",
            )
            .unwrap()
            .rows,
        [vec![SqlValue::Bool(true); 3]]
    );
    for (sql, sqlstate) in [
        ("SELECT pg_database_size(4294967294::oid)", "42704"),
        ("SELECT pg_database_size(true)", "42883"),
        ("SELECT pg_database_size('missing_database')", "3D000"),
    ] {
        assert_eq!(session.execute(sql).unwrap_err().sqlstate(), sqlstate);
    }
}

#[test]
fn pg_table_size_excludes_indexes_from_the_measured_embedded_heap() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(
        root.path(),
        DbConfig::default()
            .with_storage_mode(StorageMode::EmbeddedMemory)
            .with_auto_checkpoint_wal_bytes(0),
    )
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE size_indexed_heap (k integer);
             INSERT INTO size_indexed_heap VALUES (1);
             CREATE INDEX size_indexed_heap_idx ON size_indexed_heap (k)",
        )
        .unwrap();
    drop(session);
    checkpoint_embedded_segments(&mut db);
    let mut session = SqlSession::new(&mut db);
    let statement = "SELECT pg_typeof(pg_table_size('size_indexed_heap')) = 'bigint'::regtype,
                            pg_table_size('size_indexed_heap') > 0,
                            pg_catalog.pg_table_size('size_indexed_heap') = pg_relation_size('size_indexed_heap'),
                            pg_table_size(NULL), pg_table_size(4294967294::oid)";
    assert_eq!(
        session.execute(statement).unwrap().rows,
        [[
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::Null,
            SqlValue::Null,
        ]]
    );
    assert_eq!(
        session
            .execute("SELECT pg_table_size(tableoid) = pg_relation_size(tableoid) FROM size_indexed_heap")
            .unwrap()
            .rows,
        [[SqlValue::Bool(true)]]
    );
}

#[test]
fn pg_total_relation_size_measures_index_free_embedded_storage() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(
        root.path(),
        DbConfig::default()
            .with_storage_mode(StorageMode::EmbeddedMemory)
            .with_auto_checkpoint_wal_bytes(0),
    )
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    let size_functions = session
        .execute(
            "CREATE TABLE sz(a int);
             SELECT pg_total_relation_size('sz'), pg_database_size(current_database()),
                    pg_size_pretty(1024::bigint)",
        )
        .unwrap();
    assert!(matches!(
        size_functions.rows.as_slice(),
        [row] if matches!(row.as_slice(), [SqlValue::Int(0), SqlValue::Int(db_size), SqlValue::String(pretty)]
            if *db_size > 0 && pretty == "1024 bytes")
    ));
    session
        .execute("CREATE TABLE measured_rows (value integer)")
        .unwrap();
    assert_eq!(
        session
            .execute(
                "SELECT pg_total_relation_size('measured_rows'),
                        pg_indexes_size('measured_rows'),
                        pg_total_relation_size(NULL),
                        pg_total_relation_size(4294967294::oid)",
            )
            .unwrap()
            .rows,
        [[
            SqlValue::Int(0),
            SqlValue::Int(0),
            SqlValue::Null,
            SqlValue::Null
        ]]
    );
    session
        .execute(
            r#"INSERT INTO measured_rows VALUES (21), (42);
               CREATE SCHEMA "Size Scope";
               CREATE TABLE "Size Scope".measured_rows (value integer);
               INSERT INTO "Size Scope".measured_rows VALUES (17)"#,
        )
        .unwrap();
    assert_eq!(
        session
            .execute(
                "SELECT pg_relation_size('measured_rows'), pg_table_size('measured_rows'),
                        pg_total_relation_size('measured_rows')",
            )
            .unwrap()
            .rows,
        [[SqlValue::Int(0), SqlValue::Int(0), SqlValue::Int(0)]]
    );
    drop(session);
    let segment = embedded_segment_path(&db, "measured_rows");
    assert_eq!(
        std::fs::metadata(&segment).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    checkpoint_embedded_segments(&mut db);
    let mut session = SqlSession::new(&mut db);
    let actual_length = i64::try_from(std::fs::metadata(segment).unwrap().len()).unwrap();
    assert!(actual_length > 0);
    assert_eq!(
        session
            .execute(
                "SELECT pg_relation_size('measured_rows'::regclass),
                        pg_table_size('measured_rows'::regclass),
                        pg_total_relation_size('measured_rows'::regclass)",
            )
            .unwrap()
            .rows,
        [vec![SqlValue::Int(actual_length); 3]]
    );
    assert_eq!(
        session
            .execute(
                r#"SELECT pg_total_relation_size(tableoid) > 0,
                          pg_total_relation_size(tableoid)
                            = pg_catalog.pg_total_relation_size('"Size Scope".measured_rows'::regclass),
                          pg_total_relation_size(tableoid) < pg_total_relation_size('measured_rows'),
                          pg_indexes_size(tableoid) = 0,
                          pg_typeof(pg_total_relation_size(tableoid)) = 'bigint'::regtype,
                          pg_typeof(pg_indexes_size(tableoid)) = 'bigint'::regtype
                   FROM "Size Scope".measured_rows"#,
            )
            .unwrap()
            .rows,
        vec![vec![SqlValue::Bool(true); 6]]
    );
    session
        .execute("CREATE ROLE storage_reader; SET ROLE storage_reader")
        .unwrap();
    let query = "SELECT pg_total_relation_size('measured_rows'), pg_indexes_size('measured_rows')";
    assert_eq!(
        session.execute(query).unwrap().rows,
        [[SqlValue::Null, SqlValue::Null]]
    );
    session
        .execute(
            "RESET ROLE;
             GRANT SELECT ON measured_rows TO storage_reader;
             SET ROLE storage_reader",
        )
        .unwrap();
    assert_eq!(
        session.execute(query).unwrap().rows,
        [[SqlValue::Int(actual_length), SqlValue::Int(0)]]
    );
    session
        .execute(
            "RESET ROLE;
             CREATE INDEX measured_rows_value_idx ON measured_rows (value)",
        )
        .unwrap();
    for query in [
        "SELECT pg_total_relation_size('measured_rows')",
        "SELECT pg_indexes_size('measured_rows')",
    ] {
        assert_eq!(session.execute(query).unwrap_err().sqlstate(), "0A000");
    }
    session
        .execute("REVOKE SELECT ON measured_rows FROM storage_reader; SET ROLE storage_reader")
        .unwrap();
    assert_eq!(
        session.execute(query).unwrap().rows,
        [[SqlValue::Null, SqlValue::Null]]
    );
    session
        .execute("RESET ROLE; DROP INDEX measured_rows_value_idx")
        .unwrap();
    drop(session);
    db.create_index(IndexDefinition {
        name: "native_value_index".into(),
        collection: "measured_rows".into(),
        fields: vec![IndexField::MetadataPath(vec!["value".into()])],
        unique: false,
        nulls_not_distinct: false,
        kind: IndexKind::BTree,
        predicate: None,
        exclusion: None,
    })
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    for query in [
        "SELECT pg_total_relation_size('measured_rows')",
        "SELECT pg_indexes_size('measured_rows')",
    ] {
        assert_eq!(session.execute(query).unwrap_err().sqlstate(), "0A000");
    }
}

#[test]
fn pg_total_relation_size_refuses_unattributed_attachment_bytes() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(
        root.path(),
        DbConfig::default().with_storage_mode(StorageMode::EmbeddedMemory),
    )
    .unwrap();
    SqlSession::new(&mut db)
        .execute(
            "CREATE TABLE attachment_rows (value integer);
             INSERT INTO attachment_rows VALUES (17)",
        )
        .unwrap();
    let record = db.scan_collection("attachment_rows").unwrap().remove(0);
    db.write_attachment_from_reader(
        "attachment_rows",
        &record.id,
        "payload",
        None,
        &b"stored outside the append segment"[..],
    )
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        session
            .execute("SELECT pg_total_relation_size('attachment_rows')")
            .unwrap_err()
            .sqlstate(),
        "0A000"
    );
    assert_eq!(
        session
            .execute("SELECT pg_indexes_size('attachment_rows')")
            .unwrap()
            .rows,
        [[SqlValue::Int(0)]]
    );
}

#[test]
fn pg_total_relation_size_requires_proven_empty_unindexed_paged_storage() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(
        root.path(),
        DbConfig::default().with_storage_mode(StorageMode::ServerPaged),
    )
    .unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE TABLE sz (a integer)").unwrap();
    assert_eq!(
        session
            .execute(
                "SELECT pg_total_relation_size('sz'),
                        pg_database_size(current_database()) > 0,
                        pg_size_pretty(1024::bigint)",
            )
            .unwrap()
            .rows,
        [[
            SqlValue::Int(0),
            SqlValue::Bool(true),
            SqlValue::String("1024 bytes".into())
        ]],
    );
    session.execute("INSERT INTO sz VALUES (31)").unwrap();
    assert_eq!(
        session
            .execute("SELECT pg_total_relation_size('sz')")
            .unwrap_err()
            .sqlstate(),
        "0A000"
    );
    assert_eq!(
        session
            .execute("SELECT pg_indexes_size('sz')")
            .unwrap()
            .rows,
        [[SqlValue::Int(0)]]
    );
    session
        .execute(
            "CREATE TABLE indexed_empty (a integer);
             CREATE INDEX indexed_empty_a_idx ON indexed_empty (a);",
        )
        .unwrap();
    assert_eq!(
        session
            .execute("SELECT pg_total_relation_size('indexed_empty')")
            .unwrap_err()
            .sqlstate(),
        "0A000",
    );
    assert_eq!(
        session
            .execute("SELECT pg_indexes_size('indexed_empty')")
            .unwrap_err()
            .sqlstate(),
        "0A000"
    );
}

#[test]
fn oid_and_regclass_compare_by_relation_oid() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE oid_comparison (a int);
             INSERT INTO oid_comparison VALUES (1)",
        )
        .unwrap();
    assert_eq!(
        session
            .execute(
                "SELECT ctid IS NOT NULL, tableoid = 'oid_comparison'::regclass,
                        'oid_comparison'::regclass = tableoid,
                        to_regclass('oid_comparison') = tableoid
                 FROM oid_comparison WHERE tableoid = 'oid_comparison'::regclass",
            )
            .unwrap()
            .rows,
        vec![vec![SqlValue::Bool(true); 4]]
    );
    assert_eq!(
        session
            .execute(
                "SELECT NULL::oid = 'oid_comparison'::regclass,
                        'pg_class'::regclass < 1259::oid",
            )
            .unwrap()
            .rows,
        vec![vec![SqlValue::Null, SqlValue::Bool(false)]]
    );
}

#[test]
fn oid_uses_postgresql_unsigned_input_cast_comparison_and_catalog_semantics() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE oid_values (id int4 PRIMARY KEY, value oid NOT NULL)")
        .unwrap();
    session
        .execute(
            "INSERT INTO oid_values VALUES
                (1, '0'),
                (2, '-1'),
                (3, '0x1a'),
                (4, '037777777777')",
        )
        .unwrap();

    let result = session
        .execute(
            "SELECT id, value, pg_typeof(value), value::text
             FROM oid_values ORDER BY value, id",
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![
                SqlValue::Int(1),
                SqlValue::Int(0),
                SqlValue::String("oid".into()),
                SqlValue::String("0".into()),
            ],
            vec![
                SqlValue::Int(3),
                SqlValue::Int(26),
                SqlValue::String("oid".into()),
                SqlValue::String("26".into()),
            ],
            vec![
                SqlValue::Int(2),
                SqlValue::Int(4_294_967_295),
                SqlValue::String("oid".into()),
                SqlValue::String("4294967295".into()),
            ],
            vec![
                SqlValue::Int(4),
                SqlValue::Int(4_294_967_295),
                SqlValue::String("oid".into()),
                SqlValue::String("4294967295".into()),
            ],
        ]
    );

    assert_eq!(
        session
            .execute(
                "SELECT
                    (-1)::int2::oid,
                    (-1)::int4::oid,
                    4294967295::int8::oid,
                    4294967295::oid::int4,
                    4294967295::oid::int8,
                    4294967295::oid = (-1)::int4,
                    2147483648::oid = (-2147483648)::int4",
            )
            .unwrap()
            .rows,
        vec![vec![
            SqlValue::Int(4_294_967_295),
            SqlValue::Int(4_294_967_295),
            SqlValue::Int(4_294_967_295),
            SqlValue::Int(-1),
            SqlValue::Int(4_294_967_295),
            SqlValue::Bool(true),
            SqlValue::Bool(true),
        ]]
    );

    assert_eq!(
        session
            .execute(
                "SELECT min(value), max(value), 26::oid::regtype::text,
                        'pg_type'::regclass::oid
                 FROM oid_values",
            )
            .unwrap()
            .rows,
        vec![vec![
            SqlValue::Int(0),
            SqlValue::Int(4_294_967_295),
            SqlValue::String("oid".into()),
            SqlValue::Int(1247),
        ]]
    );
}

#[test]
fn oid_rejects_out_of_range_malformed_and_undefined_operations() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE oid_rejections (id int4 PRIMARY KEY, value oid);
             INSERT INTO oid_rejections VALUES (1, 1)",
        )
        .unwrap();

    for sql in [
        "SELECT '4294967296'::oid",
        "SELECT '-2147483649'::oid",
        "SELECT (-1)::int8::oid",
        "INSERT INTO oid_rejections VALUES (1, 2)
         ON CONFLICT (id) DO UPDATE SET value = (-1)::int8",
    ] {
        assert_eq!(
            session.execute(sql).unwrap_err().sqlstate(),
            "22003",
            "{sql}"
        );
    }
    for sql in ["SELECT '08'::oid", "SELECT 'pg_type'::oid"] {
        assert_eq!(
            session.execute(sql).unwrap_err().sqlstate(),
            "22P02",
            "{sql}"
        );
    }
    assert_eq!(
        session
            .execute("SELECT 1.0::numeric::oid")
            .unwrap_err()
            .sqlstate(),
        "42846"
    );
    for sql in [
        "SELECT 1::oid + 2::oid",
        "SELECT sum(value) FROM oid_rejections",
    ] {
        assert_eq!(
            session.execute(sql).unwrap_err().sqlstate(),
            "42883",
            "{sql}"
        );
    }
}

#[test]
fn builtin_regtype_names_compare_by_oid() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    let rows = sql
        .execute(
            "SELECT pg_typeof('a'::char(8)) = 'bpchar'::regtype,
                    pg_typeof(NULL::int) = 'int4'::regtype,
                    pg_typeof(ARRAY[1]) = 'integer[]'::regtype,
                    pg_typeof('a'::char(8))::oid",
        )
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        [vec![
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::Int(1042),
        ]],
    );
    let result = sql
        .execute("SELECT pg_typeof(x) = 'bpchar'::regtype FROM (VALUES ('a'::char(8))) AS v(x)")
        .unwrap();
    assert_eq!(result.rows, [vec![SqlValue::Bool(true)]]);
    sql.execute(
        "CREATE FUNCTION regtype_comparison() RETURNS bool LANGUAGE plpgsql AS $$
         DECLARE v char(8) := 'a'; BEGIN RETURN pg_typeof(v) = 'bpchar'::regtype; END $$",
    )
    .unwrap();
    assert_eq!(
        sql.execute("SELECT regtype_comparison()").unwrap().rows,
        [vec![SqlValue::Bool(true)]],
    );
}
