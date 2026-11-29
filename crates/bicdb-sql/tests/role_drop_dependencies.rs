use bicdb_core::BicDb;
use bicdb_sql::SqlSession;

#[test]
fn role_drop_requires_removal_of_every_persisted_object_dependency() {
    for (create, remove) in [
        ("CREATE SCHEMA AUTHORIZATION retiring", "ALTER SCHEMA retiring OWNER TO keeper"),
        ("CREATE TABLE held_rows (id INT PRIMARY KEY); ALTER TABLE held_rows OWNER TO retiring", "DROP TABLE held_rows"),
        ("SET ROLE retiring; CREATE TYPE held_type AS ENUM ('one'); RESET ROLE", "DROP TYPE held_type"),
        ("CREATE SEQUENCE granted_seq; GRANT USAGE ON SEQUENCE granted_seq TO retiring", "REVOKE USAGE ON SEQUENCE granted_seq FROM retiring"),
        ("CREATE SCHEMA granted_schema; GRANT USAGE ON SCHEMA granted_schema TO retiring", "REVOKE USAGE ON SCHEMA granted_schema FROM retiring"),
        ("CREATE DATABASE granted_db; GRANT CONNECT ON DATABASE granted_db TO retiring", "REVOKE CONNECT ON DATABASE granted_db FROM retiring"),
        ("CREATE FUNCTION granted_fn() RETURNS INT LANGUAGE SQL AS 'SELECT 1'; GRANT EXECUTE ON FUNCTION granted_fn() TO retiring", "REVOKE EXECUTE ON FUNCTION granted_fn() FROM retiring"),
        ("CREATE TYPE granted_type AS ENUM ('one'); GRANT USAGE ON TYPE granted_type TO retiring", "REVOKE USAGE ON TYPE granted_type FROM retiring"),
        ("CREATE TABLE granted_columns (id INT PRIMARY KEY); GRANT UPDATE (id) ON granted_columns TO retiring", "REVOKE UPDATE (id) ON granted_columns FROM retiring"),
        ("CREATE SEQUENCE held_seq; ALTER SEQUENCE held_seq OWNER TO retiring", "DROP SEQUENCE held_seq"),
        ("CREATE VIEW held_view AS SELECT 1 AS n; ALTER VIEW held_view OWNER TO retiring", "DROP VIEW held_view"),
        ("CREATE FUNCTION held_fn() RETURNS INT LANGUAGE SQL AS 'SELECT 1'; ALTER FUNCTION held_fn() OWNER TO retiring", "DROP FUNCTION held_fn()"),
        ("CREATE SCHEMA held_schema AUTHORIZATION retiring", "ALTER SCHEMA held_schema OWNER TO keeper"),
        ("CREATE DATABASE held_db OWNER retiring", "ALTER DATABASE held_db OWNER TO keeper"),
        ("CREATE TABLE held_rows (id INT PRIMARY KEY); CREATE POLICY access_rows ON held_rows TO retiring USING (true)", "DROP POLICY access_rows ON held_rows"),
        ("ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO retiring", "ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM retiring"),
        ("SET ROLE retiring; ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO reader; RESET ROLE", "SET ROLE retiring; ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM reader; RESET ROLE"),
        ("CREATE TABLE held_rows (id INT PRIMARY KEY); GRANT SELECT ON held_rows TO retiring", "REVOKE SELECT ON held_rows FROM retiring"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(dir.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session.execute("CREATE ROLE retiring; CREATE ROLE reader; CREATE ROLE keeper").unwrap();
        execute_steps(&mut session, create);
        let error = session.execute("DROP ROLE retiring").expect_err(create);
        assert_eq!(error.sqlstate(), "2BP01", "{create}: {error}");
        assert!(session.execute("CREATE ROLE retiring").is_err(), "role must still exist");
        execute_steps(&mut session, remove);
        session.execute("DROP ROLE retiring; CREATE ROLE retiring").unwrap();
    }
}

#[test]
fn membership_grantors_and_bulk_role_drop_preserve_dependencies() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE ROLE retiring CREATEROLE; CREATE ROLE grouping; CREATE ROLE recipient; CREATE ROLE unrelated; SET ROLE retiring; GRANT grouping TO recipient; RESET ROLE").unwrap();
    assert_eq!(
        session
            .execute("DROP ROLE retiring")
            .unwrap_err()
            .sqlstate(),
        "2BP01"
    );
    assert_eq!(
        session
            .execute("DROP ROLE unrelated, retiring")
            .unwrap_err()
            .sqlstate(),
        "2BP01"
    );
    assert!(
        session.execute("CREATE ROLE unrelated").is_err(),
        "a failed bulk drop must not remove earlier roles"
    );
    execute_steps(
        &mut session,
        "REVOKE grouping FROM recipient; DROP ROLE unrelated, retiring; CREATE ROLE retiring",
    );
}

#[test]
fn revoked_privileges_do_not_return_after_restart_and_role_name_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    {
        let mut session = SqlSession::new(&mut db);
        session.execute("CREATE ROLE retiring; CREATE TABLE private_rows (id INT PRIMARY KEY); INSERT INTO private_rows VALUES (1); GRANT SELECT ON private_rows TO retiring").unwrap();
        assert_eq!(
            session
                .execute("DROP ROLE retiring")
                .unwrap_err()
                .sqlstate(),
            "2BP01"
        );
        session.execute("REVOKE SELECT ON private_rows FROM retiring; DROP ROLE retiring; CREATE ROLE retiring").unwrap();
    }
    drop(db);
    let mut reopened = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new_unprivileged(&mut reopened, "retiring");
    assert!(session.execute("SELECT * FROM private_rows").is_err());
}

fn execute_steps(session: &mut SqlSession<'_>, sql: &str) {
    for statement in sql.split(';').map(str::trim).filter(|sql| !sql.is_empty()) {
        session
            .execute(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
}

#[test]
fn schema_authorization_requires_an_existing_settable_owner() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    SqlSession::new(&mut db)
        .execute("CREATE ROLE creator; CREATE ROLE owner_role")
        .unwrap();
    let mut session = SqlSession::new_unprivileged(&mut db, "creator");
    assert!(session
        .execute("CREATE SCHEMA foreign_owned AUTHORIZATION owner_role")
        .is_err());
    assert!(session
        .execute("CREATE SCHEMA unknown_owned AUTHORIZATION missing_role")
        .is_err());
    session
        .execute("CREATE SCHEMA self_owned AUTHORIZATION creator")
        .unwrap();
}

#[test]
fn role_qualified_default_privileges_respect_effective_membership() {
    use bicdb_core::{DbConfig, StorageMode};
    use bicdb_sql::SqlValue;

    for storage in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let dir = tempfile::tempdir().unwrap();
        let mut db =
            BicDb::open_with_config(dir.path(), DbConfig::default().with_storage_mode(storage))
                .unwrap();
        let mut session = SqlSession::new(&mut db);
        execute_steps(
            &mut session,
            r#"
                CREATE ROLE acl_actor;
                CREATE ROLE "grant";
                CREATE ROLE acl_owner;
                CREATE ROLE acl_reader;
                CREATE ROLE acl_other;
                CREATE SCHEMA acl_a AUTHORIZATION "grant";
                CREATE SCHEMA acl_b AUTHORIZATION acl_owner;
                CREATE SCHEMA acl_outside AUTHORIZATION "grant";
                GRANT USAGE, CREATE ON SCHEMA acl_a TO acl_owner;
                GRANT "grant" TO acl_actor WITH INHERIT TRUE, SET FALSE;
                GRANT acl_owner TO acl_actor WITH INHERIT FALSE, SET TRUE;
                SET ROLE "grant";
                CREATE TABLE acl_a.before_defaults(id int PRIMARY KEY);
                RESET ROLE;
                SET ROLE acl_actor
            "#,
        );

        let error = session
            .execute(r#"ALTER DEFAULT PRIVILEGES FOR ROLE "grant", acl_owner IN SCHEMA acl_a GRANT UPDATE ON TABLES TO acl_reader"#)
            .unwrap_err();
        assert_eq!(error.sqlstate(), "42501", "{error}");
        assert!(
            session
                .execute("SELECT * FROM pg_catalog.pg_default_acl")
                .unwrap()
                .rows
                .is_empty()
        );

        session
            .execute(
                r#"ALTER /* PostgreSQL option order */ DEFAULT PRIVILEGES
                   IN SCHEMA "acl_a", acl_b FOR USER "grant"
                   GRANT SELECT ON TABLES TO acl_reader, acl_other"#,
            )
            .unwrap();
        execute_steps(
            &mut session,
            r#"
                RESET ROLE;
                ALTER DEFAULT PRIVILEGES FOR ROLE acl_owner IN SCHEMA acl_a
                    GRANT SELECT ON TABLES TO acl_reader;
                BEGIN;
                ALTER DEFAULT PRIVILEGES FOR ROLE "grant" IN SCHEMA acl_a
                    GRANT INSERT ON TABLES TO acl_reader;
                ROLLBACK;
                SET ROLE "grant";
                CREATE TABLE acl_a.after_defaults(id int PRIMARY KEY);
                CREATE TABLE acl_outside.other_schema(id int PRIMARY KEY);
                RESET ROLE;
                SET ROLE acl_owner;
                CREATE TABLE acl_a.other_owner(id int PRIMARY KEY);
                RESET ROLE
            "#,
        );
        let select = session
            .execute(
                "SELECT has_table_privilege('acl_reader', 'acl_a.before_defaults', 'SELECT'),
                        has_table_privilege('acl_reader', 'acl_a.after_defaults', 'SELECT'),
                        has_table_privilege('acl_other', 'acl_a.after_defaults', 'SELECT'),
                        has_table_privilege('acl_reader', 'acl_a.after_defaults', 'UPDATE'),
                        has_table_privilege('acl_reader', 'acl_a.after_defaults', 'INSERT'),
                        has_table_privilege('acl_reader', 'acl_outside.other_schema', 'SELECT'),
                        has_table_privilege('acl_reader', 'acl_a.other_owner', 'SELECT'),
                        has_table_privilege('acl_other', 'acl_a.other_owner', 'SELECT')",
            )
            .unwrap();
        assert_eq!(
            select.rows,
            vec![
                [false, true, true, false, false, false, true, false]
                    .into_iter()
                    .map(SqlValue::Bool)
                    .collect::<Vec<_>>()
            ]
        );

        let acls = session
            .execute("SELECT defaclacl FROM pg_catalog.pg_default_acl")
            .unwrap()
            .rows;
        assert_eq!(acls.len(), 3);
        assert_eq!(
            acls.iter()
                .filter(|row| matches!(&row[0], SqlValue::String(acl) if acl.contains("acl_reader=r/grant")))
                .count(),
            2
        );
        assert!(acls.iter().any(
            |row| matches!(&row[0], SqlValue::String(acl) if acl.contains("acl_reader=r/acl_owner"))
        ));

        execute_steps(
            &mut session,
            r#"
                SET ROLE acl_actor;
                ALTER DEFAULT PRIVILEGES IN SCHEMA acl_a FOR ROLE "grant"
                    REVOKE SELECT ON TABLES FROM acl_reader;
                RESET ROLE;
                SET ROLE "grant";
                CREATE TABLE acl_a.after_revoke(id int PRIMARY KEY);
                RESET ROLE
            "#,
        );
        assert_eq!(
            session
                .execute(
                    "SELECT has_table_privilege('acl_reader', 'acl_a.after_revoke', 'SELECT'),
                            has_table_privilege('acl_other', 'acl_a.after_revoke', 'SELECT'),
                            has_table_privilege('acl_reader', 'acl_a.after_defaults', 'SELECT')"
                )
                .unwrap()
                .rows,
            vec![vec![
                SqlValue::Bool(false),
                SqlValue::Bool(true),
                SqlValue::Bool(true)
            ]]
        );

        for (sql, state) in [
            (
                r#"ALTER DEFAULT PRIVILEGES FOR ROLE "grant" REVOKE SELECT ON TABLES FROM "grant""#,
                "0A000",
            ),
            (
                r#"ALTER DEFAULT PRIVILEGES FOR ROLE "grant" IN SCHEMA acl_a GRANT SELECT ON SEQUENCES TO acl_reader"#,
                "0A000",
            ),
            (
                r#"ALTER DEFAULT PRIVILEGES FOR ROLE "grant" IN SCHEMA acl_a GRANT SELECT ON TABLES TO acl_reader WITH GRANT OPTION"#,
                "0A000",
            ),
            (
                r#"ALTER DEFAULT PRIVILEGES FOR ROLE "grant" IN SCHEMA acl_a, missing_acl_schema GRANT SELECT ON TABLES TO acl_reader"#,
                "3F000",
            ),
            (
                "ALTER DEFAULT PRIVILEGES FOR ROLE grant IN SCHEMA acl_a GRANT SELECT ON TABLES TO acl_reader",
                "42601",
            ),
        ] {
            let error = session.execute(sql).unwrap_err();
            assert_eq!(error.sqlstate(), state, "{sql}: {error}");
        }
    }
}
