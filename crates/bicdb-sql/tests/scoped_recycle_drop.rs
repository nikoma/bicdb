use bicdb_core::{BicDb, DbConfig, Record, StorageMode};
use bicdb_sql::{SqlSession, SqlValue};

fn payload(sql: &mut SqlSession<'_>, value: &str) {
    assert_eq!(
        sql.execute("SELECT payload FROM original ORDER BY id")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String(value.into())]],
    );
}

#[test]
fn written_table_drop_and_same_name_creation_follow_the_owner_outcome() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        for outcome in ["commit", "savepoint", "rollback"] {
            let root = tempfile::tempdir().unwrap();
            let config = DbConfig::default().with_storage_mode(mode.clone());
            let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
            bicdb_sql::initialize_rename_journal_identities(&mut db).unwrap();
            SqlSession::new(&mut db)
                .execute(
                    "CREATE TABLE original(id int, payload text);
                     INSERT INTO original VALUES (1, 'original')",
                )
                .unwrap();
            assert!(db
                .index_definitions()
                .iter()
                .all(|index| index.collection != "original"));
            db.create_collection("independent").unwrap();
            let mut unrelated = db.begin_transaction().unwrap();
            unrelated
                .insert("independent", Record::new("other-owner"))
                .unwrap();
            {
                let mut sql = SqlSession::new(&mut db);
                sql.execute(
                    "SET bicdb.recyclebin = on;
                     BEGIN;
                     UPDATE original SET payload = 'retained-write';
                     SAVEPOINT before_drop;
                     DROP TABLE original;
                     SAVEPOINT before_replacement;
                     CREATE TABLE original(id int PRIMARY KEY, payload text);
                     INSERT INTO original VALUES (2, 'first-replacement')",
                )
                .unwrap_or_else(|error| panic!("{mode:?} {outcome}: {error}"));
                payload(&mut sql, "first-replacement");
                sql.execute(
                    "ROLLBACK TO before_replacement;
                     CREATE TABLE original(id int PRIMARY KEY, payload text);
                     INSERT INTO original VALUES (3, 'replacement')",
                )
                .unwrap_or_else(|error| panic!("{mode:?} {outcome}: {error}"));
                payload(&mut sql, "replacement");
                sql.execute(match outcome {
                    "commit" => "COMMIT",
                    "savepoint" => "ROLLBACK TO before_drop; COMMIT",
                    _ => "ROLLBACK",
                })
                .unwrap_or_else(|error| panic!("{mode:?} {outcome}: {error}"));
            }
            unrelated.commit().unwrap();
            assert!(db.get("independent", "other-owner").unwrap().is_some());
            let expected = match outcome {
                "commit" => "replacement",
                "savepoint" => "retained-write",
                _ => "original",
            };
            payload(&mut SqlSession::new(&mut db), expected);
            db.close().unwrap();
            let mut reopened = BicDb::open_with_config(root.path(), config).unwrap();
            bicdb_sql::oracle::initialize_existing_database_profile(&mut reopened).unwrap();
            payload(&mut SqlSession::new(&mut reopened), expected);
        }
    }
}

#[test]
fn pending_observer_of_the_actual_table_still_refuses_scoped_drop() {
    let root = tempfile::tempdir().unwrap();
    let config = DbConfig::default().with_storage_mode(StorageMode::ServerPaged);
    let mut db = BicDb::open_with_config(root.path(), config).unwrap();
    bicdb_sql::initialize_rename_journal_identities(&mut db).unwrap();
    SqlSession::new(&mut db)
        .execute(
            "CREATE TABLE original(id int, payload text);
             INSERT INTO original VALUES (1, 'original')",
        )
        .unwrap();
    let id = db.scan_collection("original").unwrap()[0].id.clone();
    let observer = db.begin_transaction().unwrap();
    assert!(observer.get("original", &id).unwrap().is_some());
    {
        let mut sql = SqlSession::new(&mut db);
        sql.execute(
            "SET bicdb.recyclebin = on; BEGIN; UPDATE original SET payload = 'uncommitted'",
        )
        .unwrap();
        let error = sql.execute("DROP TABLE original").unwrap_err();
        assert_eq!(error.sqlstate(), "40001");
        assert!(error
            .to_string()
            .contains("existing transaction observation"));
        sql.execute("ROLLBACK").unwrap();
    }
    assert!(observer.get("original", &id).unwrap().is_some());
    observer.rollback().unwrap();
    payload(&mut SqlSession::new(&mut db), "original");
}

#[test]
fn indexed_table_keeps_the_legacy_foreign_transaction_gate() {
    let root = tempfile::tempdir().unwrap();
    let config = DbConfig::default().with_storage_mode(StorageMode::ServerPaged);
    let mut db = BicDb::open_with_config(root.path(), config).unwrap();
    bicdb_sql::initialize_rename_journal_identities(&mut db).unwrap();
    SqlSession::new(&mut db)
        .execute(
            "CREATE TABLE original(id int PRIMARY KEY, payload text);
             INSERT INTO original VALUES (1, 'original')",
        )
        .unwrap();
    let unrelated = db.begin_transaction().unwrap();
    {
        let mut sql = SqlSession::new(&mut db);
        sql.execute(
            "SET bicdb.recyclebin = on; BEGIN; UPDATE original SET payload = 'uncommitted'",
        )
        .unwrap();
        let error = sql.execute("DROP TABLE original").unwrap_err();
        assert_eq!(error.sqlstate(), "40001");
        assert!(error
            .to_string()
            .contains("cannot rename while another transaction"));
        sql.execute("ROLLBACK").unwrap();
    }
    unrelated.rollback().unwrap();
    payload(&mut SqlSession::new(&mut db), "original");
}
