//! Foreign-data wrappers, servers and user mappings: DDL, options and their
//! validator, USAGE privileges, dependencies, comments and the catalogs.
//! Expected results were checked against PostgreSQL 18.4.
use bicdb_core::{BicDb, DbConfig, StorageMode};
use bicdb_sql::SqlSession;

fn rows(session: &mut SqlSession<'_>, sql: &str) -> Vec<Vec<String>> {
    session
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
        .iter()
        .map(|row| row.iter().map(|value| value.to_cell()).collect())
        .collect()
}

fn run(session: &mut SqlSession<'_>, sql: &str) {
    session
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn error(session: &mut SqlSession<'_>, sql: &str) -> String {
    match session.execute(sql) {
        Ok(_) => panic!("{sql}: unexpectedly succeeded"),
        Err(error) => error.to_string(),
    }
}

fn with_session(test: impl FnOnce(&mut SqlSession<'_>)) {
    let root = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(root.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    test(&mut session);
}

#[test]
fn wrappers_servers_and_mappings_round_trip_through_the_catalogs() {
    with_session(|session| {
        run(
            session,
            "CREATE FOREIGN DATA WRAPPER w1 OPTIONS (testing '1', \"two words\" 'x')",
        );
        run(
            session,
            "CREATE FOREIGN DATA WRAPPER pgw VALIDATOR postgresql_fdw_validator",
        );
        run(session, "COMMENT ON FOREIGN DATA WRAPPER w1 IS 'first'");
        assert_eq!(
            rows(
                session,
                "SELECT fdwname, fdwvalidator::regproc::text, fdwoptions::text FROM pg_foreign_data_wrapper ORDER BY 1"
            ),
            vec![
                vec!["pgw".to_string(), "postgresql_fdw_validator".to_string(), "".to_string()],
                vec![
                    "w1".to_string(),
                    "-".to_string(),
                    "{testing=1,\"two words=x\"}".to_string()
                ],
            ]
        );
        run(session, "CREATE SERVER s1 TYPE 'remote' VERSION '1.0' FOREIGN DATA WRAPPER pgw OPTIONS (host 'h', dbname 'd')");
        run(
            session,
            "CREATE USER MAPPING FOR current_user SERVER s1 OPTIONS (user 'u', password 'p')",
        );
        run(session, "CREATE USER MAPPING FOR public SERVER s1");
        assert_eq!(
            rows(
                session,
                "SELECT s.srvname, f.fdwname, s.srvtype, s.srvversion, \
                 array_to_string(ARRAY(SELECT option_name || '=' || option_value \
                 FROM pg_options_to_table(s.srvoptions)), ',') \
                 FROM pg_foreign_server s JOIN pg_foreign_data_wrapper f ON f.oid = s.srvfdw"
            ),
            vec![vec![
                "s1".to_string(),
                "pgw".to_string(),
                "remote".to_string(),
                "1.0".to_string(),
                "host=h,dbname=d".to_string()
            ]]
        );
        assert_eq!(
            rows(
                session,
                "SELECT srvname, usename, umoptions::text FROM pg_user_mappings ORDER BY usename"
            ),
            vec![
                vec![
                    "s1".to_string(),
                    "bicdb".to_string(),
                    "{user=u,password=p}".to_string()
                ],
                vec!["s1".to_string(), "public".to_string(), "".to_string()],
            ]
        );
        assert_eq!(
            rows(
                session,
                "SELECT d.description FROM pg_foreign_data_wrapper w \
                 JOIN pg_description d ON d.classoid = w.tableoid AND d.objoid = w.oid"
            ),
            vec![vec!["first".to_string()]]
        );
        assert_eq!(
            rows(
                session,
                "SELECT foreign_server_name, option_name, option_value \
                 FROM information_schema.foreign_server_options ORDER BY 2"
            ),
            vec![
                vec!["s1".to_string(), "dbname".to_string(), "d".to_string()],
                vec!["s1".to_string(), "host".to_string(), "h".to_string()],
            ]
        );
    });
}

#[test]
fn options_are_checked_by_the_validator_and_the_alter_actions() {
    with_session(|session| {
        run(
            session,
            "CREATE FOREIGN DATA WRAPPER pgw VALIDATOR postgresql_fdw_validator",
        );
        assert_eq!(
            error(
                session,
                "CREATE SERVER bad FOREIGN DATA WRAPPER pgw OPTIONS (foo '1')"
            ),
            "invalid option \"foo\""
        );
        run(
            session,
            "CREATE SERVER s FOREIGN DATA WRAPPER pgw OPTIONS (host 'a')",
        );
        assert_eq!(
            error(
                session,
                "CREATE USER MAPPING FOR current_user SERVER s OPTIONS (username 'x')"
            ),
            "invalid option \"username\""
        );
        assert_eq!(
            error(session, "ALTER SERVER s OPTIONS (host 'b')"),
            "option \"host\" provided more than once"
        );
        assert_eq!(
            error(session, "ALTER SERVER s OPTIONS (SET port '1')"),
            "option \"port\" not found"
        );
        run(
            session,
            "ALTER SERVER s OPTIONS (SET host 'b', ADD port '5432')",
        );
        run(session, "ALTER SERVER s OPTIONS (DROP host)");
        assert_eq!(
            rows(session, "SELECT srvoptions::text FROM pg_foreign_server"),
            vec![vec!["{port=5432}".to_string()]]
        );
        assert_eq!(
            error(
                session,
                "CREATE FOREIGN DATA WRAPPER w OPTIONS (a '1', a '2')"
            ),
            "option \"a\" provided more than once"
        );
        assert_eq!(
            error(session, "CREATE FOREIGN DATA WRAPPER w VALIDATOR nope"),
            "function nope(text[], oid) does not exist"
        );
    });
}

#[test]
fn usage_privileges_gate_servers_and_mappings() {
    with_session(|session| {
        run(session, "CREATE ROLE fd_alice");
        run(session, "CREATE ROLE fd_bob");
        run(session, "CREATE FOREIGN DATA WRAPPER w");
        run(session, "SET ROLE fd_alice");
        assert_eq!(
            error(session, "CREATE SERVER s FOREIGN DATA WRAPPER w"),
            "permission denied for foreign-data wrapper w"
        );
        assert!(error(session, "CREATE FOREIGN DATA WRAPPER w2")
            .contains("permission denied to create foreign-data wrapper \"w2\""));
        run(session, "RESET ROLE");
        run(
            session,
            "GRANT USAGE ON FOREIGN DATA WRAPPER w TO fd_alice WITH GRANT OPTION",
        );
        run(session, "SET ROLE fd_alice");
        run(session, "CREATE SERVER s FOREIGN DATA WRAPPER w");
        run(session, "GRANT USAGE ON FOREIGN DATA WRAPPER w TO fd_bob");
        run(session, "CREATE USER MAPPING FOR fd_alice SERVER s");
        run(session, "RESET ROLE");
        assert_eq!(
            rows(session, "SELECT fdwacl::text FROM pg_foreign_data_wrapper"),
            vec![vec![
                "{bicdb=U/bicdb,fd_alice=U*/bicdb,fd_bob=U/fd_alice}".to_string()
            ]]
        );
        assert_eq!(
            rows(
                session,
                "SELECT has_foreign_data_wrapper_privilege('fd_bob', 'w', 'USAGE'), \
                 has_server_privilege('fd_bob', 's', 'USAGE')"
            ),
            vec![vec!["true".to_string(), "false".to_string()]]
        );
        assert_eq!(
            error(
                session,
                "REVOKE USAGE ON FOREIGN DATA WRAPPER w FROM fd_alice"
            ),
            "dependent privileges exist"
        );
        run(
            session,
            "REVOKE USAGE ON FOREIGN DATA WRAPPER w FROM fd_alice CASCADE",
        );
        assert_eq!(
            rows(session, "SELECT fdwacl::text FROM pg_foreign_data_wrapper"),
            vec![vec!["{bicdb=U/bicdb}".to_string()]]
        );
        // A mapping or a server keeps its role from being dropped.
        assert!(error(session, "DROP ROLE fd_alice").contains("cannot be dropped"));
        run(session, "SET ROLE fd_bob");
        assert_eq!(
            error(session, "DROP SERVER s"),
            "must be owner of foreign server s"
        );
        assert_eq!(
            error(session, "SELECT * FROM pg_user_mapping"),
            "permission denied for table pg_user_mapping"
        );
        run(session, "RESET ROLE");
        assert!(error(session, "DROP SERVER s").contains("because other objects depend on it"));
        run(session, "DROP FOREIGN DATA WRAPPER w CASCADE");
        assert_eq!(
            rows(session, "SELECT count(*) FROM pg_foreign_server"),
            vec![vec!["0".to_string()]]
        );
        run(session, "DROP ROLE fd_alice");
    });
}

#[test]
fn foreign_data_ddl_rolls_back_with_its_transaction() {
    with_session(|session| {
        run(session, "CREATE FOREIGN DATA WRAPPER kept");
        run(session, "BEGIN");
        run(session, "CREATE FOREIGN DATA WRAPPER gone");
        run(session, "DROP FOREIGN DATA WRAPPER kept");
        run(session, "ROLLBACK");
        assert_eq!(
            rows(session, "SELECT fdwname FROM pg_foreign_data_wrapper"),
            vec![vec!["kept".to_string()]]
        );
    });
}

#[test]
fn foreign_catalog_writes_are_private_until_commit_in_both_storage_modes() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let root = tempfile::tempdir().unwrap();
        let config = DbConfig::default()
            .with_fsync(false)
            .with_storage_mode(mode);
        let mut db = BicDb::open_with_config(root.path(), config).unwrap();
        let mut writer = SqlSession::new(&mut db);
        run(&mut writer, "CREATE ROLE fd_snapshot_role");
        run(&mut writer, "CREATE FOREIGN DATA WRAPPER wrapper");
        run(&mut writer, "BEGIN");
        run(
            &mut writer,
            "CREATE SERVER snapshot_srv FOREIGN DATA WRAPPER wrapper",
        );
        run(
            &mut writer,
            "GRANT USAGE ON FOREIGN SERVER snapshot_srv TO fd_snapshot_role",
        );
        run(&mut writer, "SAVEPOINT before_comment");
        run(&mut writer, "COMMENT ON SERVER snapshot_srv IS 'discarded'");
        run(&mut writer, "ROLLBACK TO before_comment");
        run(
            &mut writer,
            "COMMENT ON SERVER snapshot_srv IS 'visible after commit'",
        );
        assert_eq!(
            rows(
                &mut writer,
                "SELECT has_server_privilege('fd_snapshot_role', 'snapshot_srv', 'USAGE')"
            ),
            vec![vec!["true".to_string()]],
        );
        let pending = writer.take_pending_transaction().unwrap();
        drop(writer);

        let mut other = SqlSession::new(&mut db);
        let dependency = other.execute("DROP ROLE fd_snapshot_role").unwrap_err();
        assert_eq!(dependency.sqlstate(), "40001");
        run(&mut other, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert!(rows(&mut other, "SELECT srvname FROM pg_foreign_server").is_empty());
        let reader = other.take_pending_transaction().unwrap();
        drop(other);

        let mut writer = SqlSession::new(&mut db).with_pending_transaction(pending);
        run(&mut writer, "COMMIT");
        drop(writer);

        let mut other = SqlSession::new(&mut db).with_pending_transaction(reader);
        assert!(rows(&mut other, "SELECT srvname FROM pg_foreign_server").is_empty());
        run(&mut other, "COMMIT");
        assert_eq!(
            rows(&mut other, "SELECT srvname FROM pg_foreign_server"),
            vec![vec!["snapshot_srv".to_string()]],
        );
        assert_eq!(
            rows(
                &mut other,
                "SELECT description FROM pg_description WHERE classoid = 1417"
            ),
            vec![vec!["visible after commit".to_string()]],
        );
    }
}

#[test]
fn foreign_tables_import_and_handlers_refuse_clearly() {
    with_session(|session| {
        run(session, "CREATE FOREIGN DATA WRAPPER w");
        run(session, "CREATE SERVER s FOREIGN DATA WRAPPER w");
        assert_eq!(
            error(session, "IMPORT FOREIGN SCHEMA r FROM SERVER s INTO public"),
            "foreign-data wrapper \"w\" has no handler"
        );
        run(
            session,
            "CREATE FUNCTION not_a_handler() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        );
        assert_eq!(
            error(
                session,
                "CREATE FOREIGN DATA WRAPPER h HANDLER not_a_handler"
            ),
            "function not_a_handler must return type fdw_handler"
        );
    });
}

#[test]
fn postgres_fdw_availability_tracks_transactional_installation() {
    with_session(|session| {
        let available = "SELECT name, default_version, installed_version, comment
                         FROM pg_catalog.pg_available_extensions WHERE name = 'postgres_fdw'";
        let expected = |installed_version: &'static str| {
            vec![vec![
                "postgres_fdw",
                "1.2",
                installed_version,
                "foreign-data wrapper for remote PostgreSQL servers",
            ]]
        };
        assert_eq!(rows(session, available), expected(""));
        run(session, "BEGIN");
        run(session, "CREATE EXTENSION postgres_fdw");
        assert_eq!(rows(session, available), expected("1.2"));
        run(session, "ROLLBACK");
        assert_eq!(rows(session, available), expected(""));
        run(session, "CREATE EXTENSION postgres_fdw");
        run(session, "BEGIN");
        run(session, "DROP EXTENSION postgres_fdw");
        assert_eq!(rows(session, available), expected(""));
        run(session, "ROLLBACK");
        assert_eq!(rows(session, available), expected("1.2"));
    });
}

#[test]
fn postgres_fdw_owns_catalog_wrapper_and_dependent_server() {
    with_session(|session| {
        run(session, "CREATE SCHEMA fdw_catalog");
        run(session, "SET search_path = fdw_catalog, public");
        run(session, "CREATE EXTENSION IF NOT EXISTS postgres_fdw");
        run(
            session,
            "CREATE SERVER fs FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'x')",
        );
        assert_eq!(
            rows(
                session,
                "SELECT e.extversion, s.srvname, d.deptype, n.nspname
             FROM pg_extension e JOIN pg_depend d ON d.refobjid=e.oid
             JOIN pg_foreign_data_wrapper w ON w.oid=d.objid
             JOIN pg_foreign_server s ON s.srvfdw=w.oid
             JOIN pg_namespace n ON n.oid=e.extnamespace
             WHERE e.extname='postgres_fdw' AND d.classid=2328 AND d.refclassid=3079"
            ),
            vec![vec!["1.2", "fs", "e", "fdw_catalog"]]
        );
        run(
            session,
            "CREATE USER MAPPING FOR CURRENT_USER SERVER fs OPTIONS (user 'local_fixture')",
        );
        for sql in [
            "DROP FOREIGN DATA WRAPPER postgres_fdw CASCADE",
            "DROP EXTENSION postgres_fdw",
            "DROP SCHEMA fdw_catalog",
        ] {
            assert_eq!(
                session.execute(sql).unwrap_err().sqlstate(),
                "2BP01",
                "{sql}"
            );
        }
        assert!(error(
            session,
            "CREATE FOREIGN TABLE f(id int DEFAULT 1) SERVER fs"
        )
        .contains("column constraints and options are not supported"));
        assert!(error(
            session,
            "IMPORT FOREIGN SCHEMA r FROM SERVER fs INTO public"
        )
        .contains("requires a foreign-data wrapper transport"));
        run(session, "BEGIN");
        run(session, "DROP EXTENSION postgres_fdw CASCADE");
        assert!(rows(
            session,
            "SELECT srvname FROM pg_foreign_server WHERE srvname='fs'"
        )
        .is_empty());
        run(session, "ROLLBACK");
        assert_eq!(
            rows(
                session,
                "SELECT srvname FROM pg_foreign_server WHERE srvname='fs'"
            ),
            vec![vec!["fs"]]
        );
        run(session, "DROP EXTENSION postgres_fdw CASCADE");
        assert!(rows(
            session,
            "SELECT extname FROM pg_extension WHERE extname='postgres_fdw'"
        )
        .is_empty());
        assert!(rows(
            session,
            "SELECT srvname FROM pg_foreign_server WHERE srvname='fs'"
        )
        .is_empty());
        assert!(rows(
            session,
            "SELECT umid FROM pg_user_mappings WHERE srvname='fs'"
        )
        .is_empty());
        run(session, "DROP SCHEMA fdw_catalog");
    });
}

#[test]
fn postgres_fdw_repairs_legacy_catalog_atomically_through_reopen() {
    const LEGACY: &str = "__bicdb_pg_extensions";
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let root = tempfile::tempdir().unwrap();
        let config = DbConfig::default().with_storage_mode(mode);
        let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
        db.create_collection(LEGACY).unwrap();
        db.insert(
            LEGACY,
            bicdb_core::Record::new("postgres_fdw").with_metadata(serde_json::json!({
                "name": "postgres_fdw",
                "schema": "public",
                "version": null,
            })),
        )
        .unwrap();

        for decision in ["ROLLBACK", "COMMIT"] {
            let mut writer = SqlSession::new(&mut db);
            run(&mut writer, "BEGIN");
            run(&mut writer, "CREATE EXTENSION IF NOT EXISTS postgres_fdw");
            run(
                &mut writer,
                "CREATE SERVER fs FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'x')",
            );
            assert_eq!(
                rows(
                    &mut writer,
                    "SELECT extversion FROM pg_extension WHERE extname='postgres_fdw'"
                ),
                vec![vec!["1.2"]],
            );
            let pending = writer.take_pending_transaction().unwrap();
            drop(writer);
            assert!(db.get(LEGACY, "postgres_fdw").unwrap().is_some());
            let mut reader = SqlSession::new(&mut db);
            assert_eq!(
                rows(
                    &mut reader,
                    "SELECT installed_version FROM pg_available_extensions WHERE name='postgres_fdw'"
                ),
                vec![vec!["1.2"]],
            );
            assert!(rows(&mut reader, "SELECT fdwname FROM pg_foreign_data_wrapper").is_empty());
            assert!(rows(&mut reader, "SELECT srvname FROM pg_foreign_server").is_empty());
            drop(reader);
            let mut writer = SqlSession::new(&mut db).with_pending_transaction(pending);
            run(&mut writer, decision);
        }
        assert!(db.get(LEGACY, "postgres_fdw").unwrap().is_none());
        drop(db);
        let mut db = BicDb::open_with_config(root.path(), config).unwrap();
        assert!(db.get(LEGACY, "postgres_fdw").unwrap().is_none());
        let mut session = SqlSession::new(&mut db);
        assert_eq!(
            rows(&mut session, "SELECT fdwname, srvname FROM pg_foreign_data_wrapper w JOIN pg_foreign_server s ON w.oid=s.srvfdw"),
            vec![vec!["postgres_fdw", "fs"]],
        );
    }
}

#[test]
fn postgres_foreign_tables_have_catalog_types_and_no_heap() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let root = tempfile::tempdir().unwrap();
        let config = DbConfig::default().with_storage_mode(mode);
        let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
        let mut session = SqlSession::new(&mut db);
        run(&mut session, "CREATE EXTENSION postgres_fdw");
        run(
            &mut session,
            "CREATE SERVER fs FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'x')",
        );
        run(&mut session, "CREATE SCHEMA fdw_space");
        drop(session);
        let before = db
            .collections()
            .into_iter()
            .map(|entry| entry.name)
            .collect::<std::collections::BTreeSet<_>>();
        let mut session = SqlSession::new(&mut db);
        run(&mut session, "BEGIN");
        run(&mut session, "CREATE FOREIGN TABLE fdw_space.remote_items (id int, label text) SERVER fs OPTIONS (schema_name 'remote_schema', table_name 'source_rows')");
        assert_eq!(rows(&mut session,
            "SELECT c.relkind, c.relfilenode, t.typrelid=c.oid, t.typarray=a.oid, a.typelem=t.oid
             FROM pg_class c JOIN pg_type t ON t.oid=c.reltype
             JOIN pg_type a ON a.oid=t.typarray WHERE c.relname='remote_items'"
        ), vec![vec!["f", "0", "true", "true", "true"]]);
        assert_eq!(
            rows(
                &mut session,
                "SELECT a.attname, a.attnum FROM pg_class c
             JOIN pg_attribute a ON a.attrelid=c.oid WHERE c.relname='remote_items'
             AND a.attnum > 0 ORDER BY a.attnum"
            ),
            vec![vec!["id", "1"], vec!["label", "2"]]
        );
        run(&mut session, "ROLLBACK");
        assert!(rows(
            &mut session,
            "SELECT oid FROM pg_class WHERE relname='remote_items'"
        )
        .is_empty());
        run(
            &mut session,
            "CREATE FOREIGN TABLE fdw_space.remote_items (id int, label text) SERVER fs",
        );
        drop(session);
        let after = db
            .collections()
            .into_iter()
            .map(|entry| entry.name)
            .collect::<std::collections::BTreeSet<_>>();
        assert!(after
            .difference(&before)
            .all(|name| name == "__bicdb_pg_user_type_oids"));
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config).unwrap();
        let mut session = SqlSession::new(&mut db);
        assert_eq!(
            rows(
                &mut session,
                "SELECT d.deptype FROM pg_depend d JOIN pg_foreign_table f ON d.objid=f.ftrelid
             JOIN pg_foreign_server s ON s.oid=f.ftserver AND s.oid=d.refobjid
             WHERE d.classid=1259 AND d.refclassid=1417 AND s.srvname='fs'"
            ),
            vec![vec!["n"]]
        );
        assert!(error(&mut session, "SELECT * FROM fdw_space.remote_items")
            .contains("foreign table scans require an installed runtime transport"));
        assert_eq!(
            session
                .execute("DROP TABLE fdw_space.remote_items")
                .unwrap_err()
                .sqlstate(),
            "42809"
        );
        assert_eq!(
            session.execute("DROP SERVER fs").unwrap_err().sqlstate(),
            "2BP01"
        );
        run(&mut session, "BEGIN");
        run(&mut session, "DROP SERVER fs CASCADE");
        assert!(rows(
            &mut session,
            "SELECT oid FROM pg_class WHERE relname='remote_items'"
        )
        .is_empty());
        run(&mut session, "ROLLBACK");
        run(&mut session, "DROP FOREIGN TABLE fdw_space.remote_items");
        run(&mut session, "DROP SERVER fs");
        run(&mut session, "DROP EXTENSION postgres_fdw");
    }
}
