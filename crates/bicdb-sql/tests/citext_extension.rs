use bicdb_core::{BicDb, DbConfig, StorageMode};
use bicdb_sql::{pg_user_type_oid_by_name, SqlSession, SqlValue};

fn text(value: &str) -> SqlValue {
    SqlValue::String(value.into())
}

#[test]
fn citext_scalar_comparison_preserves_type_and_text() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    assert_eq!(
        sql.execute("SELECT 'A'::citext").unwrap_err().sqlstate(),
        "42704"
    );
    assert_eq!(
        sql.execute("CREATE EXTENSION IF NOT EXISTS citext; SELECT 'A'::citext = 'a'::citext")
            .unwrap()
            .rows,
        [vec![SqlValue::Bool(true)]]
    );

    let result = sql
        .execute(
            "SELECT 'Mixed Case'::citext, 'A'::citext = 'a', 'A'::citext <> 'a'::text,
                    NULL::citext = 'a'::citext, 'É'::citext = 'é'::citext",
        )
        .unwrap();
    assert_eq!(
        result.rows,
        [vec![
            text("Mixed Case"),
            SqlValue::Bool(true),
            SqlValue::Bool(true),
            SqlValue::Null,
            SqlValue::Bool(false),
        ]]
    );
    assert_eq!(result.column_types[0].as_deref(), Some("citext"));
    assert_eq!(
        sql.execute("SELECT pg_typeof('A'::citext)").unwrap().rows,
        [vec![text("citext")]]
    );
    assert_eq!(
        sql.execute("SELECT 'A'::text = 'a'::text").unwrap().rows,
        [vec![SqlValue::Bool(false)]]
    );
    assert_eq!(
        sql.execute("DROP TYPE citext").unwrap_err().sqlstate(),
        "2BP01"
    );
}

#[test]
fn citext_qualified_install_and_oid_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let oid = {
        let mut db = BicDb::open(dir.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        sql.execute("CREATE SCHEMA \"Auth Scope\"").unwrap();
        sql.execute("CREATE EXTENSION citext WITH SCHEMA \"Auth Scope\"")
            .unwrap();
        assert_eq!(
            sql.execute("SELECT 'A'::\"Auth Scope\".citext = 'a'::\"Auth Scope\".citext")
                .unwrap()
                .rows,
            [vec![SqlValue::Bool(false)]]
        );
        sql.execute("SET search_path TO \"Auth Scope\", public")
            .unwrap();
        assert_eq!(
            sql.execute("SELECT 'A'::citext = 'a'::citext")
                .unwrap()
                .rows,
            [vec![SqlValue::Bool(true)]]
        );
        drop(sql);
        pg_user_type_oid_by_name(&db, "\"Auth Scope\".citext")
            .unwrap()
            .unwrap()
    };
    let mut db = BicDb::open(dir.path()).unwrap();
    assert_eq!(
        pg_user_type_oid_by_name(&db, "\"Auth Scope\".citext").unwrap(),
        Some(oid)
    );
    let mut sql = SqlSession::new(&mut db);
    sql.execute("DROP EXTENSION citext").unwrap();
    assert_eq!(
        sql.execute("SELECT 'A'::\"Auth Scope\".citext")
            .unwrap_err()
            .sqlstate(),
        "42704"
    );
}

#[test]
fn citext_refuses_unimplemented_storage_and_keys() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE EXTENSION citext").unwrap();
    for statement in [
        "CREATE TABLE ci (value citext PRIMARY KEY)",
        "CREATE TABLE ci (value citext UNIQUE)",
        "CREATE TABLE ci (value citext[])",
        "CREATE TABLE ci AS SELECT 'a'::citext AS value",
        "CREATE VIEW cv AS SELECT 'a'::citext AS value",
        "SELECT DISTINCT 'a'::citext",
        "SELECT 'a'::citext LIKE 'A'",
    ] {
        assert_eq!(
            sql.execute(statement).unwrap_err().sqlstate(),
            "0A000",
            "{statement}"
        );
    }
    assert_eq!(
        sql.execute("SELECT to_regclass('ci'), to_regclass('cv')")
            .unwrap()
            .rows,
        [vec![SqlValue::Null, SqlValue::Null]]
    );
}

#[test]
fn citext_heap_preserves_spelling_and_fences_keys_in_both_storage_modes() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::default().with_storage_mode(mode.clone());
        {
            let mut db = BicDb::open_with_config(dir.path(), config.clone()).unwrap();
            assert!(!db.sql_citext_heap_v1_enabled());
            let mut sql = SqlSession::new(&mut db);
            sql.execute("CREATE EXTENSION citext").unwrap();
            sql.execute("CREATE TABLE ci_heap (value citext)").unwrap();
            sql.execute("INSERT INTO ci_heap VALUES ('MiXeD'), ('mixed'), ('É'), ('é'), (NULL)")
                .unwrap();
            assert_eq!(
                sql.execute("SELECT value FROM ci_heap WHERE value = 'é'")
                    .unwrap()
                    .rows,
                [vec![text("é")]],
            );
            assert_eq!(
                sql.execute("SELECT value FROM ci_heap WHERE value IS NULL")
                    .unwrap()
                    .rows,
                [vec![SqlValue::Null]],
            );
        }

        let mut db = BicDb::open_with_config(dir.path(), config).unwrap();
        assert!(db.sql_citext_heap_v1_enabled());
        let direct = bicdb_sql::SqlEngine::new(&db)
            .execute("SELECT * FROM ci_heap WHERE value = 'é'")
            .unwrap();
        assert_eq!(direct.rows, [vec![text("é")]]);
        let records = db.scan_collection("ci_heap").unwrap();
        let case_keys = records
            .iter()
            .filter_map(|record| {
                let stored = &record.metadata["value"]["$bicdb_typed"];
                matches!(stored["value"].as_str(), Some("MiXeD" | "mixed"))
                    .then(|| stored.get("index_key").expect("canonical key"))
            })
            .collect::<Vec<_>>();
        assert_eq!(case_keys.len(), 2);
        assert_eq!(case_keys[0], case_keys[1]);
        let mut sql = SqlSession::new(&mut db);
        let result = sql
            .execute("SELECT value FROM ci_heap WHERE value = 'MIXED'")
            .unwrap();
        let mut spellings = result
            .rows
            .iter()
            .map(|row| row[0].to_cell())
            .collect::<Vec<_>>();
        spellings.sort();
        assert_eq!(spellings, ["MiXeD", "mixed"], "{mode}");
        assert_eq!(result.column_types[0].as_deref(), Some("citext"), "{mode}");
        assert_eq!(
            sql.execute("SELECT value FROM ci_heap WHERE value = 'mixed'::text")
                .unwrap()
                .rows,
            [vec![text("mixed")]],
        );
        assert_eq!(
            sql.execute("CREATE UNIQUE INDEX ci_unique ON ci_heap (value)")
                .unwrap_err()
                .sqlstate(),
            "23505",
            "{mode}"
        );
        for statement in [
            "CREATE INDEX ci_nonunique ON ci_heap (value)",
            "CREATE UNIQUE INDEX ci_expression ON ci_heap ((value::text))",
            "CREATE UNIQUE INDEX ci_desc ON ci_heap (value DESC)",
            "CREATE UNIQUE INDEX ci_equal_nulls ON ci_heap (value) NULLS NOT DISTINCT",
            "CREATE INDEX ci_partial ON ci_heap ((value::text)) WHERE value = 'mixed'",
            "ALTER TABLE ci_heap ADD PRIMARY KEY (value)",
            "ALTER TABLE ci_heap ADD UNIQUE (value)",
            "SELECT DISTINCT value FROM ci_heap",
            "SELECT value FROM ci_heap ORDER BY value",
            "SELECT value FROM ci_heap WHERE value LIKE 'M%'",
            "SELECT ci_heap.value FROM ci_heap JOIN ci_heap AS b ON ci_heap.value = b.value",
            "SELECT value FROM ci_heap UNION SELECT value FROM ci_heap",
            "INSERT INTO ci_heap SELECT value FROM ci_heap",
            "UPDATE ci_heap SET value = 'new' WHERE value = 'mixed'",
            "DELETE FROM ci_heap WHERE value = 'mixed'",
            "CREATE VIEW ci_view AS SELECT value::text FROM ci_heap",
        ] {
            let error = sql.execute(statement).unwrap_err();
            assert_eq!(error.sqlstate(), "0A000", "{mode}: {statement}: {error}");
        }
        assert_eq!(
            sql.execute("DROP EXTENSION citext").unwrap_err().sqlstate(),
            "2BP01"
        );
        assert_eq!(
            sql.execute("DROP EXTENSION citext CASCADE")
                .unwrap_err()
                .sqlstate(),
            "0A000"
        );
        sql.execute("DROP TABLE ci_heap").unwrap();
        sql.execute("DROP EXTENSION citext").unwrap();
        drop(sql);
        assert!(db.sql_citext_heap_v1_enabled());
    }
}

#[test]
fn citext_unique_btree_indexes_fold_only_bound_citext_equality() {
    use bicdb_sql::plan_diagnostics::{with_plan_diagnostics, DiagnosticsOptions, PlanSignature};

    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::default().with_storage_mode(mode.clone());
        {
            let mut db = BicDb::open_with_config(dir.path(), config.clone()).unwrap();
            let mut sql = SqlSession::new(&mut db);
            sql.execute(
                r#"CREATE EXTENSION citext;
                CREATE TABLE ci_indexed ("Value" citext);
                INSERT INTO ci_indexed VALUES ('MiXeD'), ('É'), ('é'), (NULL), (NULL)"#,
            )
            .unwrap();
            sql.execute("BEGIN").unwrap();
            sql.execute(r#"CREATE UNIQUE INDEX ci_rollback ON ci_indexed ("Value")"#)
                .unwrap();
            sql.execute("ROLLBACK").unwrap();
            sql.execute(r#"CREATE UNIQUE INDEX ci_rollback ON ci_indexed ("Value")"#)
                .unwrap();
            assert_eq!(
                sql.execute("INSERT INTO ci_indexed VALUES ('mixed')")
                    .unwrap_err()
                    .sqlstate(),
                "23505",
                "{mode}"
            );
            sql.execute("BEGIN").unwrap();
            sql.execute("INSERT INTO ci_indexed VALUES ('NeW')")
                .unwrap();
            assert_eq!(
                sql.execute(r#"SELECT "Value" FROM ci_indexed WHERE "Value" = 'new'"#)
                    .unwrap()
                    .rows,
                [vec![text("NeW")]],
                "{mode}"
            );
            sql.execute("ROLLBACK").unwrap();
            assert!(sql
                .execute(r#"SELECT "Value" FROM ci_indexed WHERE "Value" = 'new'"#)
                .unwrap()
                .rows
                .is_empty());
            sql.execute("INSERT INTO ci_indexed VALUES ('NEW'), (NULL)")
                .unwrap();
        }

        let mut db = BicDb::open_with_config(dir.path(), config).unwrap();
        let mut sql = SqlSession::new(&mut db);
        let options = DiagnosticsOptions {
            force: Some(PlanSignature {
                kind: "IndexLookup",
                index: Some("ci_rollback".into()),
                prefix_len: 1,
            }),
            ..DiagnosticsOptions::default()
        };
        let (result, decisions) = with_plan_diagnostics(options.clone(), || {
            sql.execute(r#"SELECT "Value" FROM ci_indexed WHERE 'mixed' = "Value""#)
        });
        let result = result.unwrap();
        assert_eq!(result.rows, [vec![text("MiXeD")]], "{mode}");
        assert_eq!(result.column_types[0].as_deref(), Some("citext"));
        assert!(
            decisions.iter().any(|decision| {
                let chosen = &decision.candidates[decision.chosen].signature;
                chosen.kind == "IndexLookup"
                    && chosen.index.as_deref() == Some("ci_rollback")
                    && decision.rows_fetched == Some(1)
            }),
            "{mode}: {decisions:?}"
        );
        let (result, decisions) = with_plan_diagnostics(options, || {
            sql.execute(r#"SELECT "Value" FROM ci_indexed WHERE "Value" = 'mixed'::text"#)
        });
        assert!(result.unwrap().rows.is_empty(), "{mode}");
        assert!(decisions.iter().all(|decision| decision
            .candidates
            .iter()
            .all(|candidate| candidate.signature.index.as_deref() != Some("ci_rollback"))));
        assert_eq!(
            sql.execute("INSERT INTO ci_indexed VALUES ('new')")
                .unwrap_err()
                .sqlstate(),
            "23505",
            "{mode}"
        );
        drop(sql);
        let native_index = db
            .index_definitions()
            .into_iter()
            .find(|index| index.name == "ci_rollback")
            .unwrap();
        // Simulate an interruption after the native half of DROP INDEX.
        assert!(db.drop_index("ci_rollback").unwrap());
        drop(db);
        let mut db = BicDb::open_with_config(
            dir.path(),
            DbConfig::default().with_storage_mode(mode.clone()),
        )
        .unwrap();
        let mut sql = SqlSession::new(&mut db);
        let error = sql
            .execute("INSERT INTO ci_indexed VALUES ('mixed')")
            .unwrap_err();
        assert_eq!(error.sqlstate(), "0A000", "{mode}");
        sql.execute("DROP INDEX ci_rollback").unwrap();
        drop(sql);
        // A build interrupted before SQL catalog publication leaves the
        // inverse mismatch, which must also prevent subsequent writes.
        db.create_index(native_index).unwrap();
        let mut sql = SqlSession::new(&mut db);
        let error = sql
            .execute("INSERT INTO ci_indexed VALUES ('other')")
            .unwrap_err();
        assert_eq!(error.sqlstate(), "0A000", "{mode}");
        sql.execute("DROP INDEX ci_rollback").unwrap();
        sql.execute("INSERT INTO ci_indexed VALUES ('mixed')")
            .unwrap();
    }
}

#[test]
fn citext_heap_uses_the_installed_type_identity_in_a_quoted_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute(
        r#"CREATE TYPE public.citext AS ENUM ('X');
        CREATE SCHEMA "Auth Scope";
        CREATE EXTENSION citext WITH SCHEMA "Auth Scope";
        CREATE TABLE ci_heap (value "Auth Scope".citext);
        INSERT INTO ci_heap VALUES ('MiXeD')"#,
    )
    .unwrap();
    assert!(sql
        .execute("SELECT value FROM ci_heap WHERE value = 'mixed'")
        .unwrap()
        .rows
        .is_empty());
    sql.execute(r#"SET search_path TO "Auth Scope", public"#)
        .unwrap();
    let result = sql
        .execute("SELECT value FROM ci_heap WHERE value = 'mixed'")
        .unwrap();
    assert_eq!(result.rows, [vec![text("MiXeD")]]);
    assert_eq!(
        result.column_types[0].as_deref(),
        Some(r#""Auth Scope".citext"#)
    );
}

#[test]
fn citext_legacy_marker_upgrades_without_adopting_homonyms() {
    let directory = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(directory.path()).unwrap();
    let collection = "__bicdb_pg_extensions";
    db.create_collection(collection).unwrap();
    db.insert(
        collection,
        bicdb_core::Record::new("citext").with_metadata(serde_json::json!({
            "name": "citext",
            "schema": "public",
            "version": null,
        })),
    )
    .unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TYPE citext AS ENUM ('A', 'a')")
        .unwrap();
    assert_eq!(
        sql.execute("CREATE EXTENSION IF NOT EXISTS citext")
            .unwrap_err()
            .sqlstate(),
        "42710"
    );
    assert_eq!(
        sql.execute("SELECT 'A'::citext = 'a'::citext")
            .unwrap()
            .rows,
        [vec![SqlValue::Bool(false)]]
    );
    sql.execute("DROP TYPE citext").unwrap();
    sql.execute("BEGIN").unwrap();
    sql.execute("CREATE EXTENSION IF NOT EXISTS citext")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT 'A'::citext = 'a'::citext")
            .unwrap()
            .rows,
        [vec![SqlValue::Bool(true)]]
    );
    sql.execute("ROLLBACK").unwrap();
    assert_eq!(
        sql.execute("SELECT 'A'::citext").unwrap_err().sqlstate(),
        "42704"
    );
    sql.execute("CREATE EXTENSION IF NOT EXISTS citext")
        .unwrap();
    assert_eq!(
        sql.execute("SELECT 'B'::citext = 'b'::citext")
            .unwrap()
            .rows,
        [vec![SqlValue::Bool(true)]]
    );
}
