//! PostgreSQL parity for parser gaps (postfix null tests, routine DDL,
//! extended statistics, REINDEX, element assignment, split operator names,
//! JSON_TABLE clauses) and date/time input and templates. Expected values
//! are the ones PostgreSQL 18 returns; `fixtures/postgres-compat/
//! pgsql-parity/d4.cases` diffs the same statements against a live server.
use bicdb_core::{BicDb, DbConfig, StorageMode};
use bicdb_sql::{SqlSession, SqlValue};

fn rows(session: &mut SqlSession<'_>, sql: &str) -> Vec<Vec<String>> {
    session
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
        .iter()
        .map(|row| row.iter().map(SqlValue::to_cell).collect())
        .collect()
}

fn strings(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.iter().map(|cell| cell.to_string()).collect())
        .collect()
}

fn error(session: &mut SqlSession<'_>, sql: &str) -> (String, String) {
    match session.execute(sql) {
        Ok(_) => panic!("{sql} succeeded"),
        Err(error) => (error.sqlstate().to_string(), error.to_string()),
    }
}

fn with_session(test: impl FnOnce(&mut SqlSession<'_>)) {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    test(&mut session);
}

#[test]
fn column_statistics_do_not_follow_a_reused_table_name() {
    with_session(|session| {
        let select = "SELECT stxrelid FROM pg_statistic_ext WHERE stxname = 'ab1_a_b_stats'";
        session
            .execute("CREATE TABLE ab1 (a integer, b integer)")
            .unwrap();
        session
            .execute("CREATE STATISTICS ab1_a_b_stats ON a, b FROM ab1")
            .unwrap();
        let original = rows(session, select);
        assert_eq!(original.len(), 1);

        session
            .execute("CREATE VIEW keep_ab1 AS SELECT a FROM ab1")
            .unwrap();
        assert!(session.execute("DROP TABLE ab1").is_err());
        assert_eq!(rows(session, select), original);
        session.execute("DROP VIEW keep_ab1").unwrap();

        session.execute("BEGIN").unwrap();
        session.execute("SAVEPOINT old_table").unwrap();
        session.execute("DROP TABLE ab1").unwrap();
        session
            .execute("CREATE TABLE ab1 (a integer, b integer)")
            .unwrap();
        assert!(rows(session, select).is_empty());
        session
            .execute("CREATE STATISTICS ab1_a_b_stats ON a, b FROM ab1")
            .unwrap();
        let replacement = rows(session, select);
        assert_eq!(replacement.len(), 1);
        assert_ne!(replacement, original);
        session.execute("ROLLBACK TO SAVEPOINT old_table").unwrap();
        assert_eq!(rows(session, select), original);
        session.execute("COMMIT").unwrap();

        session
            .execute("ALTER TABLE ab1 RENAME TO old_ab1")
            .unwrap();
        assert_eq!(rows(session, select), original);
        session.execute("DROP TABLE old_ab1").unwrap();
        session
            .execute("CREATE TABLE ab1 (a integer, b integer)")
            .unwrap();
        assert!(rows(session, select).is_empty());

        // The original PostgreSQL 18.4 regression reuses this statistics name
        // after dropping and recreating the table.
        session
            .execute("CREATE STATISTICS ab1_a_b_stats ON a, b FROM ab1")
            .unwrap();
        assert_eq!(rows(session, select).len(), 1);
    });
}

#[test]
fn extended_statistics_deparse_the_exact_catalog_oid() {
    with_session(|session| {
        session
            .execute("CREATE TABLE ab1 (a integer, b integer)")
            .unwrap();
        session.execute("CREATE SCHEMA regress_schema_2").unwrap();
        session
            .execute("CREATE STATISTICS regress_schema_2.ab1_a_b_stats ON a, b FROM ab1")
            .unwrap();

        // PostgreSQL 18.4 stats_ext regression witness.
        let result = session
            .execute("SELECT pg_get_statisticsobjdef(oid) FROM pg_statistic_ext WHERE stxname = 'ab1_a_b_stats'")
            .unwrap();
        assert_eq!(result.column_types, vec![Some("text".into())]);
        assert_eq!(
            result.rows,
            vec![vec![SqlValue::String(
                "CREATE STATISTICS regress_schema_2.ab1_a_b_stats ON a, b FROM ab1".into()
            )]]
        );
        assert_eq!(
            rows(session, "SELECT pg_catalog.pg_get_statisticsobjdef_columns(oid) FROM pg_statistic_ext WHERE stxname = 'ab1_a_b_stats'"),
            strings(&[&["a, b"]])
        );
        assert_eq!(
            session
                .execute("SELECT pg_get_statisticsobjdef(0::oid), pg_catalog.pg_get_statisticsobjdef_columns(NULL::oid)")
                .unwrap().rows,
            vec![vec![SqlValue::Null, SqlValue::Null]]
        );

        session
            .execute(r#"CREATE TABLE regress_schema_2.ab1 ("First" integer, second integer)"#)
            .unwrap();
        session
            .execute(r#"CREATE STATISTICS regress_schema_2."Quoted.Name" (mcv, ndistinct) ON second, "First" FROM regress_schema_2.ab1"#)
            .unwrap();
        assert_eq!(
            rows(session, "SELECT pg_get_statisticsobjdef(oid), pg_get_statisticsobjdef_columns(oid) FROM pg_statistic_ext WHERE stxname = 'Quoted.Name'"),
            strings(&[&[
                r#"CREATE STATISTICS regress_schema_2."Quoted.Name" (ndistinct, mcv) ON "First", second FROM regress_schema_2.ab1"#,
                r#""First", second"#,
            ]])
        );
        session
            .execute("SET search_path TO regress_schema_2, public")
            .unwrap();
        assert_eq!(
            rows(session, "SELECT pg_get_statisticsobjdef(oid) FROM pg_catalog.pg_statistic_ext WHERE stxname = 'ab1_a_b_stats'"),
            strings(&[&["CREATE STATISTICS regress_schema_2.ab1_a_b_stats ON a, b FROM public.ab1"]])
        );
        // The same two exact statistics OIDs resolve against the current
        // search order each time. Only the table spelling can change.
        let both = "SELECT pg_catalog.pg_get_statisticsobjdef(oid)
                    FROM pg_catalog.pg_statistic_ext ORDER BY stxname";
        assert_eq!(
            rows(session, both),
            strings(&[
                &[
                    r#"CREATE STATISTICS regress_schema_2."Quoted.Name" (ndistinct, mcv) ON "First", second FROM ab1"#,
                ],
                &["CREATE STATISTICS regress_schema_2.ab1_a_b_stats ON a, b FROM public.ab1",],
            ])
        );
        session
            .execute("SET search_path TO public, regress_schema_2")
            .unwrap();
        assert_eq!(
            rows(session, both),
            strings(&[
                &[
                    r#"CREATE STATISTICS regress_schema_2."Quoted.Name" (ndistinct, mcv) ON "First", second FROM regress_schema_2.ab1"#,
                ],
                &["CREATE STATISTICS regress_schema_2.ab1_a_b_stats ON a, b FROM ab1",],
            ])
        );
    });
}

#[test]
fn extended_statistics_validate_targets_before_catalog_publication() {
    with_session(|session| {
        session
            .execute("CREATE TABLE ext_stats_test (x text, y int, z int)")
            .unwrap();
        session.execute("CREATE TABLE ext_stats_test1 (x int, y int, z int GENERATED ALWAYS AS (x+y) VIRTUAL, w xid)").unwrap();
        for (statement, expected_state, expected_text) in [
            ("CREATE STATISTICS tst FROM sometab;", "42601", "at or near \"FROM\""),
            ("CREATE STATISTICS tst ON x, x, y, x, x, y, x, x, y FROM ext_stats_test", "54011", "cannot have more than 8 columns"),
            ("CREATE STATISTICS tst ON (x || 'x'), (x || 'x'), (y + 1), (x || 'x'), (x || 'x'), (y + 1), (x || 'x'), (x || 'x'), (y + 1) FROM ext_stats_test", "54011", "cannot have more than 8 columns"),
            ("CREATE STATISTICS tst ON (x || 'x'), (x || 'x'), y FROM ext_stats_test", "42701", "duplicate expression"),
            ("CREATE STATISTICS tst ON (y+1), ((y+1)) FROM ext_stats_test", "42701", "duplicate expression"),
            ("CREATE STATISTICS tst ON (y) FROM ext_stats_test", "42P17", "require at least 2 columns"),
            ("CREATE STATISTICS tst ON y + z FROM ext_stats_test", "42601", "statistics targets"),
            ("CREATE STATISTICS tst ON (y) + z FROM ext_stats_test", "42601", "statistics targets"),
            ("CREATE STATISTICS tst ON (x, y) FROM ext_stats_test", "42601", "statistics targets"),
            ("CREATE STATISTICS tst ON a FROM (VALUES (1)) AS foo", "0A000", "only supports relation names"),
            ("CREATE STATISTICS tst ON (y), y FROM ext_stats_test", "42701", "duplicate column"),
            ("CREATE STATISTICS tst (ndistinct) ON (y + 1) FROM ext_stats_test", "0A000", "statistics kinds may not be specified"),
            ("CREATE STATISTICS tst (unrecognized) ON x, y FROM ext_stats_test", "42601", "unrecognized statistics kind"),
            ("CREATE STATISTICS tst ON z FROM ext_stats_test1", "0A000", "virtual generated columns"),
            ("CREATE STATISTICS tst ON (z) FROM ext_stats_test1", "0A000", "virtual generated columns"),
            ("CREATE STATISTICS tst ON (z+1) FROM ext_stats_test1", "0A000", "virtual generated columns"),
            ("CREATE STATISTICS tst ON tableoid FROM ext_stats_test1", "0A000", "system columns"),
            ("CREATE STATISTICS tst ON (tableoid::int+1) FROM ext_stats_test1", "0A000", "system columns"),
            ("CREATE STATISTICS tst (ndistinct) ON w FROM ext_stats_test1", "0A000", "xid has no default btree operator class"),
        ] {
            let (state, message) = error(session, statement);
            assert_eq!(state, expected_state, "{statement}: {message}");
            assert!(message.contains(expected_text), "{statement}: {message}");
            assert_eq!(rows(session, "SELECT count(*) FROM pg_statistic_ext WHERE stxname = 'tst'"), strings(&[&["0"]]));
        }
        for statement in [
            "CREATE STATISTICS stx_var ON z, (y) FROM ext_stats_test",
            "CREATE STATISTICS stx_expr ON (y + 1) FROM ext_stats_test",
            "CREATE STATISTICS stx_func ON lower(x), y FROM ext_stats_test",
        ] {
            session.execute(statement).unwrap();
        }
        assert_eq!(rows(session, "SELECT stxname, stxkeys, stxkind, stxexprs IS NULL FROM pg_statistic_ext ORDER BY stxname"), strings(&[
            &["stx_expr", "", "[\"e\"]", "false"],
            &["stx_func", "2", "[\"d\",\"f\",\"m\",\"e\"]", "false"],
            &["stx_var", "2 3", "[\"d\",\"f\",\"m\"]", "true"],
        ]));
    });
}

#[test]
fn reindex_rebuilds_the_qualified_embedded_btree_and_checks_maintain() {
    check_qualified_reindex_and_maintain(StorageMode::EmbeddedMemory);
}

#[test]
fn reindex_rebuilds_the_qualified_paged_btree_and_checks_maintain() {
    check_qualified_reindex_and_maintain(StorageMode::ServerPaged);
}

#[test]
fn reindex_table_rebuilds_the_search_path_table_and_refuses_mixed_index_kinds() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let directory = tempfile::tempdir().unwrap();
        let config = DbConfig::default()
            .with_storage_mode(mode)
            .with_fsync(false);
        let mut db = BicDb::open_with_config(directory.path(), config).unwrap();
        {
            let mut session = SqlSession::new(&mut db);
            session
                .execute(
                    r#"CREATE SCHEMA "Reindex Scope";
                   CREATE TABLE public.rx_target(id int, label text);
                   CREATE INDEX rx_public_idx ON public.rx_target(label);
                   CREATE TABLE "Reindex Scope".rx_target(id int PRIMARY KEY, label text, n int);
                   INSERT INTO "Reindex Scope".rx_target VALUES (1, 'present', 2);
                   CREATE UNIQUE INDEX "rx unique label" ON "Reindex Scope".rx_target(label);
                   CREATE INDEX rx_scoped_n ON "Reindex Scope".rx_target(n);
                   CREATE ROLE table_reindex_operator;
                   GRANT USAGE ON SCHEMA "Reindex Scope" TO table_reindex_operator;
                   GRANT MAINTAIN ON "Reindex Scope".rx_target TO table_reindex_operator;
                   CREATE TABLE public.rx_mixed(a int, doc jsonb);
                   CREATE INDEX rx_mixed_btree ON public.rx_mixed(a);
                   CREATE INDEX rx_mixed_gin ON public.rx_mixed USING gin(doc);"#,
                )
                .unwrap();
        }
        let before = db.index_generation();
        let definitions = db.index_definitions();
        {
            let mut session = SqlSession::new(&mut db);
            session
                .execute(
                    r#"SET ROLE table_reindex_operator;
                   SET search_path TO "Reindex Scope", public;
                   REINDEX TABLE rx_target;
                   RESET ROLE;"#,
                )
                .unwrap();
            assert_eq!(
                rows(
                    &mut session,
                    "SELECT id FROM rx_target WHERE label = 'present'"
                ),
                strings(&[&["1"]]),
            );
        }
        assert_eq!(db.index_generation(), before + 1);
        assert_eq!(db.index_definitions(), definitions);

        {
            let mut session = SqlSession::new(&mut db);
            assert_eq!(
                error(&mut session, "REINDEX TABLE public.rx_mixed").0,
                "0A000"
            );
        }
        assert_eq!(db.index_generation(), before + 1);
        assert_eq!(db.index_definitions(), definitions);
    }
}

#[test]
fn reindex_schema_rebuilds_owned_namespace_tables_regardless_of_table_owner() {
    let directory = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(directory.path(), DbConfig::default().with_fsync(false)).unwrap();
    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                r#"CREATE ROLE reindex_schema_owner;
                   CREATE ROLE reindex_schema_outsider;
                   CREATE SCHEMA "Schema Reindex" AUTHORIZATION reindex_schema_owner;
                   CREATE TABLE "Schema Reindex".first(a int PRIMARY KEY, b text);
                   CREATE TABLE "Schema Reindex".second(a int PRIMARY KEY, b text);
                   CREATE INDEX first_b ON "Schema Reindex".first(b);
                   CREATE INDEX second_b ON "Schema Reindex".second(b);
                   GRANT USAGE ON SCHEMA "Schema Reindex" TO reindex_schema_outsider;
                   GRANT MAINTAIN ON "Schema Reindex".first TO reindex_schema_outsider"#,
            )
            .unwrap();
    }
    let before = db.index_generation();
    let definitions = db.index_definitions();
    {
        let mut session = SqlSession::new(&mut db);
        session.execute("SET ROLE reindex_schema_outsider").unwrap();
        assert_eq!(
            error(&mut session, r#"REINDEX SCHEMA "Schema Reindex""#).0,
            "42501"
        );
    }
    assert_eq!(db.index_generation(), before);
    {
        let mut session = SqlSession::new(&mut db);
        session.execute("SET ROLE reindex_schema_owner").unwrap();
        session
            .execute(r#"REINDEX SCHEMA "Schema Reindex""#)
            .unwrap();
    }
    assert_eq!(db.index_generation(), before + 2);
    assert_eq!(db.index_definitions(), definitions);
}

#[test]
fn reindex_database_rebuilds_across_schemas_and_requires_database_authority() {
    let directory = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(directory.path(), DbConfig::default().with_fsync(false)).unwrap();
    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE ROLE reindex_database_operator;
                 CREATE SCHEMA reindex_database_extra;
                 CREATE TABLE public.first_table(id int PRIMARY KEY, value text);
                 CREATE TABLE reindex_database_extra.second_table(id int PRIMARY KEY, value text);
                 CREATE INDEX first_value ON public.first_table(value);
                 CREATE INDEX second_value ON reindex_database_extra.second_table(value);
                 GRANT MAINTAIN ON public.first_table TO reindex_database_operator",
            )
            .unwrap();
    }
    let before = db.index_generation();
    let definitions = db.index_definitions();
    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute("SET ROLE reindex_database_operator")
            .unwrap();
        assert_eq!(error(&mut session, "REINDEX DATABASE").0, "42501");
    }
    assert_eq!(db.index_generation(), before);
    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "GRANT pg_maintain TO reindex_database_operator;
                 SET ROLE reindex_database_operator",
            )
            .unwrap();
        assert_eq!(
            error(&mut session, "REINDEX DATABASE other_database").0,
            "0A000"
        );
        session.execute("REINDEX DATABASE bicdb").unwrap();
    }
    assert_eq!(db.index_generation(), before + 2);
    assert_eq!(db.index_definitions(), definitions);
}

fn check_qualified_reindex_and_maintain(mode: StorageMode) {
    let directory = tempfile::tempdir().unwrap();
    let config = DbConfig::default().with_storage_mode(mode);
    let mut db = BicDb::open_with_config(directory.path(), config.clone()).unwrap();
    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                r#"CREATE SCHEMA "Index Scope";
                   CREATE TABLE "Index Scope".records(id int, label text);
                   INSERT INTO "Index Scope".records VALUES (1, 'present');
                   CREATE UNIQUE INDEX "literal concurrently name" ON "Index Scope".records(label);
                   CREATE ROLE reindex_operator;
                   GRANT USAGE ON SCHEMA "Index Scope" TO reindex_operator"#,
            )
            .unwrap();
    }
    let before = db.index_generation();
    let definitions = db.index_definitions();
    {
        let mut session = SqlSession::new(&mut db);
        assert_eq!(
            error(
                &mut session,
                r#"REINDEX INDEX public."literal concurrently name""#
            )
            .0,
            "42P01"
        );
        assert_eq!(
            error(&mut session, r#"REINDEX INDEX "Index Scope".records"#).0,
            "42809"
        );
        session.execute("SET ROLE reindex_operator").unwrap();
        assert_eq!(
            error(
                &mut session,
                r#"REINDEX INDEX "Index Scope"."literal concurrently name""#
            )
            .0,
            "42501"
        );
        session
            .execute(
                r#"RESET ROLE;
                   GRANT MAINTAIN ON "Index Scope".records TO reindex_operator;
                   SET ROLE reindex_operator"#,
            )
            .unwrap();
        session
            .execute(
                r#"REINDEX (CONCURRENTLY off) INDEX "Index Scope"."literal concurrently name""#,
            )
            .unwrap();
        session.execute("BEGIN").unwrap();
        assert_eq!(
            error(
                &mut session,
                r#"REINDEX (CONCURRENTLY true) INDEX "Index Scope"."literal concurrently name""#,
            )
            .0,
            "25001"
        );
        session.execute("ROLLBACK; RESET ROLE").unwrap();
        assert_eq!(
            rows(
                &mut session,
                r#"SELECT label FROM "Index Scope".records WHERE label = 'present'"#,
            ),
            strings(&[&["present"]])
        );
    }
    assert_eq!(db.index_generation(), before + 1);
    assert_eq!(db.index_definitions(), definitions);
    drop(db);

    let mut db = BicDb::open_with_config(directory.path(), config).unwrap();
    assert_eq!(db.index_definitions(), definitions);
    let mut session = SqlSession::new(&mut db);
    let (state, _) = error(
        &mut session,
        r#"INSERT INTO "Index Scope".records VALUES (2, 'present')"#,
    );
    assert_eq!(state, "23505");
    session
        .execute(r#"UPDATE "Index Scope".records SET label = 'updated' WHERE label = 'present'"#)
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            r#"SELECT id FROM "Index Scope".records WHERE label = 'updated'"#,
        ),
        strings(&[&["1"]])
    );
}

#[test]
fn postfix_null_tests_collate_after_cast_and_typed_frames() {
    with_session(|s| {
        s.execute("CREATE TABLE isn(a int, b text)").unwrap();
        s.execute("INSERT INTO isn VALUES (1, NULL), (2, 'x')")
            .unwrap();
        assert_eq!(
            rows(s, "SELECT a FROM isn WHERE b isnull"),
            strings(&[&["1"]])
        );
        assert_eq!(
            rows(s, "SELECT a FROM isn WHERE b notnull"),
            strings(&[&["2"]])
        );
        assert_eq!(
            rows(
                s,
                "SELECT 'b'::text COLLATE \"C\" < 'a'::text COLLATE \"C\""
            ),
            strings(&[&["false"]])
        );
        s.execute("CREATE TABLE wif(d date, v int)").unwrap();
        s.execute("INSERT INTO wif VALUES ('2020-01-01',1),('2020-01-03',2),('2020-01-10',3)")
            .unwrap();
        assert_eq!(
            rows(
                s,
                "SELECT d, sum(v) OVER (ORDER BY d RANGE BETWEEN '3 days'::interval PRECEDING AND CURRENT ROW) FROM wif ORDER BY d"
            ),
            strings(&[&["2020-01-01", "1"], &["2020-01-03", "3"], &["2020-01-10", "3"]])
        );
    });
}

#[test]
fn routine_ddl_statistics_and_reindex() {
    with_session(|s| {
        s.execute("CREATE FUNCTION rt_f(a int) RETURNS int LANGUAGE sql AS 'SELECT a'")
            .unwrap();
        s.execute("ALTER ROUTINE rt_f(int) RENAME TO rt_f2")
            .unwrap();
        assert_eq!(rows(s, "SELECT rt_f2(5)"), strings(&[&["5"]]));
        s.execute("ALTER FUNCTION rt_f2(int) IMMUTABLE").unwrap();
        s.execute("ALTER FUNCTION rt_f2(int) STRICT").unwrap();
        assert_eq!(
            rows(
                s,
                "SELECT provolatile, proisstrict FROM pg_proc WHERE proname = 'rt_f2'"
            ),
            strings(&[&["i", "true"]])
        );
        s.execute("DROP ROUTINE rt_f2(int)").unwrap();
        let (state, message) = error(s, "DROP ROUTINE nosuch_routine(int)");
        assert_eq!(state, "42883");
        assert!(
            message.contains("function nosuch_routine(integer) does not exist"),
            "{message}"
        );

        s.execute("CREATE TABLE st1(a int, b int, c text)").unwrap();
        s.execute("CREATE STATISTICS st1_s (ndistinct, dependencies) ON a, b FROM st1")
            .unwrap();
        s.execute("CREATE STATISTICS ON a, c FROM st1").unwrap();
        assert_eq!(
            rows(
                s,
                "SELECT stxname, stxkind FROM pg_statistic_ext ORDER BY stxname"
            ),
            strings(&[
                &["st1_a_c_stat", "[\"d\",\"f\",\"m\"]"],
                &["st1_s", "[\"d\",\"f\"]"]
            ])
        );
        assert_eq!(error(s, "CREATE STATISTICS st1_x ON a FROM st1").0, "42P17");
        assert_eq!(error(s, "DROP STATISTICS nosuch_stat").0, "42704");
        s.execute("DROP STATISTICS st1_s").unwrap();

        s.execute("CREATE INDEX st1_b ON st1(b)").unwrap();
        s.execute("REINDEX INDEX st1_b").unwrap();
        s.execute("REINDEX TABLE st1").unwrap();
        assert_eq!(error(s, "REINDEX TABLE nosuch_rx").0, "42P01");
        s.execute("BEGIN").unwrap();
        assert_eq!(error(s, "REINDEX TABLE CONCURRENTLY st1").0, "25001");
        s.execute("ROLLBACK").unwrap();
        assert_eq!(
            error(
                s,
                "CREATE TABLE tmp_rng(id int, valid_at daterange, PRIMARY KEY (id, valid_at WITHOUT OVERLAPS))"
            )
            .0,
            "0A000"
        );
    });
}

#[test]
fn element_field_and_subscript_assignment() {
    with_session(|s| {
        s.execute("CREATE TABLE aa(id int, e int[], t text[])")
            .unwrap();
        s.execute("INSERT INTO aa VALUES (1, '{1,2,3}', '{a,b}')")
            .unwrap();
        s.execute("UPDATE aa SET e[2] = 20, t[3] = 'c'").unwrap();
        s.execute("UPDATE aa SET e[1:2] = '{7,8}'").unwrap();
        assert_eq!(
            rows(s, "SELECT e, t FROM aa"),
            strings(&[&["[7,8,3]", "[\"a\",\"b\",\"c\"]"]])
        );
        s.execute("CREATE TABLE ai(id int, f int[])").unwrap();
        s.execute("INSERT INTO ai (id, f[1], f[3]) VALUES (1, 10, 30)")
            .unwrap();
        assert_eq!(rows(s, "SELECT f FROM ai"), strings(&[&["[10,null,30]"]]));
        s.execute("CREATE TYPE cpx AS (r float8, i float8)")
            .unwrap();
        s.execute("CREATE TABLE ac(id int, c cpx)").unwrap();
        s.execute("INSERT INTO ac VALUES (1, ROW(1,2))").unwrap();
        s.execute("UPDATE ac SET c.r = 9").unwrap();
        s.execute("INSERT INTO ac (id, c.i) VALUES (2, 5)").unwrap();
        assert_eq!(
            rows(s, "SELECT id, c FROM ac ORDER BY id"),
            strings(&[&["1", "(9,2)"], &["2", "(,5)"]])
        );
        s.execute("CREATE TABLE aj(j jsonb)").unwrap();
        s.execute("INSERT INTO aj VALUES ('{\"a\":1}')").unwrap();
        s.execute("UPDATE aj SET j['b'] = '2'").unwrap();
        assert_eq!(
            rows(s, "SELECT j FROM aj"),
            strings(&[&["{\"a\":1,\"b\":2}"]])
        );
    });
}

#[test]
fn split_operator_names_and_json_table_clauses() {
    with_session(|s| {
        s.execute(
            "CREATE FUNCTION op3eq(a int, b int) RETURNS bool LANGUAGE sql AS 'SELECT a = b'",
        )
        .unwrap();
        s.execute("CREATE OPERATOR === (leftarg = int, rightarg = int, function = op3eq)")
            .unwrap();
        assert_eq!(
            rows(s, "SELECT 1 === 1, 2 === 3, 3 OPERATOR(public.===) 3"),
            strings(&[&["true", "false", "true"]])
        );
        s.execute("CREATE FUNCTION optl(a text) RETURNS text LANGUAGE sql AS 'SELECT upper(a)'")
            .unwrap();
        s.execute("CREATE OPERATOR ~~~ (rightarg = text, function = optl)")
            .unwrap();
        assert_eq!(rows(s, "SELECT ~~~ 'abc'"), strings(&[&["ABC"]]));
        assert_eq!(
            rows(
                s,
                "SELECT * FROM JSON_TABLE('[1,2,3,4]'::jsonb, '$[*] ? (@ > $lim)' PASSING 2 AS lim COLUMNS (v int PATH '$'))"
            ),
            strings(&[&["3"], &["4"]])
        );
        assert_eq!(
            rows(
                s,
                "SELECT * FROM JSON_TABLE('{\"a\":[1,2],\"b\":[\"x\"]}'::jsonb, '$' COLUMNS (NESTED PATH '$.a[*]' COLUMNS (a int PATH '$'), NESTED PATH '$.b[*]' COLUMNS (b text PATH '$'))) ORDER BY a NULLS LAST, b"
            ),
            strings(&[&["1", ""], &["2", ""], &["", "x"]])
        );
    });
}

#[test]
fn json_table_column_names_share_one_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let truncated = "012345678901234567890123456789012345678901234567890123456789012";
    let long_names = format!(
        r#"SELECT * FROM JSON_TABLE('[]'::jsonb, '$' COLUMNS ("{truncated}34a" int PATH '$', "{truncated}34b" int PATH '$'))"#
    );
    let cases = [
        (
            r#"SELECT * FROM JSON_TABLE(jsonb'"1.23"', '$.a' COLUMNS (js2 int path '$', js2 int path '$'))"#,
            "js2",
        ),
        (
            "SELECT * FROM JSON_TABLE('[9]', '$[*]' COLUMNS (item FOR ORDINALITY, NESTED PATH '$' COLUMNS (ITEM int PATH '$')))",
            "item",
        ),
        (long_names.as_str(), truncated),
    ];
    for (sql, name) in cases {
        let diagnostic = format!("duplicate JSON_TABLE column or path name: {name}");
        let (state, message) = error(&mut SqlSession::new(&mut db), sql);
        assert_eq!(state, "42712");
        assert!(message.contains(&diagnostic), "{message}");
        let describe = bicdb_sql::infer_query_result_columns_for_describe(&db, sql).unwrap_err();
        assert_eq!(describe.sqlstate(), "42712");
        assert!(describe.to_string().contains(&diagnostic), "{describe}");
    }
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE jt_conflict_target (id int, value int)")
        .unwrap();
    drop(session);
    let conflict = bicdb_sql::infer_parameter_types(
        &db,
        "INSERT INTO jt_conflict_target SELECT * FROM JSON_TABLE('[9]', '$[*]' COLUMNS (id int PATH '$', id FOR ORDINALITY)) ON CONFLICT (id) WHERE id > 0 DO NOTHING",
    )
    .unwrap_err();
    assert_eq!(conflict.sqlstate(), "42712");

    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        rows(
            &mut session,
            r#"SELECT * FROM JSON_TABLE('[9]', '$[*]' COLUMNS (item FOR ORDINALITY, NESTED PATH '$' COLUMNS ("ITEM" int PATH '$')))"#,
        ),
        strings(&[&["1", "9"]])
    );
}

#[test]
fn json_table_path_names_and_implicit_paths_match_postgres() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let collisions = [
        (
            "SELECT * FROM JSON_TABLE(jsonb '[]', '$' AS a COLUMNS (b int, NESTED PATH '$' AS a COLUMNS (c int))) jt",
            "a",
        ),
        (
            "SELECT * FROM JSON_TABLE(jsonb '[]', '$' COLUMNS (b int, NESTED PATH '$' AS b COLUMNS (c int))) jt",
            "b",
        ),
        (
            "SELECT * FROM JSON_TABLE(jsonb '[]', '$' COLUMNS (NESTED PATH '$' AS a COLUMNS (b int), NESTED PATH '$' COLUMNS (NESTED PATH '$' AS a COLUMNS (c int)))) jt",
            "a",
        ),
        (
            "SELECT * FROM JSON_TABLE(jsonb '[]', '$' COLUMNS (json_table_path_0 int PATH '$')) jt",
            "json_table_path_0",
        ),
        (
            r#"SELECT * FROM JSON_TABLE(jsonb '[]', '$' AS "A""B" COLUMNS (NESTED PATH '$' AS "A""B" COLUMNS (c int))) jt"#,
            r#"A"B"#,
        ),
    ];
    for (sql, name) in collisions {
        let diagnostic = format!("duplicate JSON_TABLE column or path name: {name}");
        let (state, message) = error(&mut SqlSession::new(&mut db), sql);
        assert_eq!(state, "42712", "{sql}");
        assert!(message.contains(&diagnostic), "{message}");

        let describe = bicdb_sql::infer_query_result_columns_for_describe(&db, sql).unwrap_err();
        assert_eq!(describe.sqlstate(), "42712", "{sql}");
        assert!(describe.to_string().contains(&diagnostic), "{describe}");
    }
    let mut session = SqlSession::new(&mut db);
    let distinct =
        "SELECT * FROM JSON_TABLE(jsonb '[]', '$' AS a COLUMNS (b int, NESTED PATH '$' AS n_a COLUMNS (c int))) jt";
    assert_eq!(rows(&mut session, distinct), strings(&[&["", ""]]));
    let quotes = r#"SELECT * FROM JSON_TABLE(jsonb '{"a":1,"a\"b":"hit","n":[{"v": 7}]}', '$' AS "A" COLUMNS (A int, "a""b" text, NESTED PATH '$.n[*]' AS "N""P" COLUMNS (v int))) jt"#;
    let result = session.execute(quotes).unwrap();
    assert_eq!(result.columns, ["a", r#"a"b"#, "v"]);
    assert_eq!(
        result.rows,
        [vec![
            SqlValue::Int(1),
            SqlValue::String("hit".into()),
            SqlValue::Int(7)
        ]]
    );
    let passing = r#"SELECT * FROM JSON_TABLE('[{"v":1},{"v":2}]'::jsonb, '$[*] ? (@.v > $lim)' AS r PASSING 1 AS lim COLUMNS (v int) ERROR ON ERROR)"#;
    assert_eq!(rows(&mut session, passing), strings(&[&["2"]]));

    let deeper = error(
        &mut session,
        "SELECT * FROM JSON_TABLE(jsonb '[]', '$' COLUMNS (NESTED PATH '$' AS a COLUMNS (b int), NESTED PATH '$' COLUMNS (NESTED PATH '$' AS other COLUMNS (c int)))) jt",
    );
    assert!(
        deeper.1.contains("under sibling NESTED PATH clauses"),
        "{deeper:?}"
    );

    // The generated name of an unnamed nested path is assigned only after
    // duplicate checking, unlike the generated root name.
    let generated = "SELECT * FROM JSON_TABLE(jsonb '[]', '$' AS root COLUMNS (json_table_path_0 int, NESTED PATH '$' COLUMNS (v int))) jt";
    assert_eq!(rows(&mut session, generated), strings(&[&["", ""]]));
    assert_eq!(
        error(
            &mut session,
            "SELECT * FROM JSON_TABLE('[]', '$' AS select COLUMNS (v int))"
        )
        .0,
        "42601"
    );
}

#[test]
fn datetime_special_values_zones_and_templates() {
    with_session(|s| {
        s.execute("SET timezone = 'America/Los_Angeles'").unwrap();
        assert_eq!(
            rows(
                s,
                "SELECT 'today'::date = current_date, 'tomorrow'::date - 'yesterday'::date, 'epoch'::date"
            ),
            strings(&[&["true", "2", "1970-01-01"]])
        );
        assert_eq!(
            rows(
                s,
                "SELECT 'Mon Feb 10 17:32:01 1997 PST'::timestamptz, 'Mon Feb 10 17:32:01 1997 PST'::timestamp"
            ),
            strings(&[&["1997-02-10 17:32:01-08", "1997-02-10 17:32:01"]])
        );
        assert_eq!(
            rows(s, "SELECT '1997-06-10 18:32:01 EST'::timestamptz"),
            strings(&[&["1997-06-10 16:32:01-07"]])
        );
        assert_eq!(
            rows(
                s,
                "SELECT to_timestamp('97/Feb/16', 'YY:Mon:DD'), to_date('1,582nd VIII 21', 'Y,YYYth FMRM DD')"
            ),
            strings(&[&["1997-02-16 00:00:00-08", "1582-08-21"]])
        );
        let (state, message) = error(s, "SELECT to_timestamp('97/Feb/16', 'YYMonDD')");
        assert_eq!(state, "22007");
        assert!(
            message.contains("invalid value \"/Fe\" for \"Mon\""),
            "{message}"
        );
        assert_eq!(
            rows(
                s,
                "SELECT to_char(timestamptz '2020-07-01 12:00:00-07', 'TZ OF CC FF3 IYYY-IW-ID')"
            ),
            strings(&[&["PDT -07 21 000 2020-27-3"]])
        );
        assert_eq!(
            rows(s, "SELECT to_char('infinity'::timestamp, 'YYYY') IS NULL"),
            strings(&[&["true"]])
        );
    });
}

#[test]
fn alter_operator_assigns_reciprocal_links_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("CREATE FUNCTION link_equal(int,int) RETURNS bool LANGUAGE sql IMMUTABLE RETURN $1=$2; CREATE OPERATOR === (LEFTARG=int,RIGHTARG=int,FUNCTION=link_equal); CREATE OPERATOR ==== (LEFTARG=int,RIGHTARG=int,FUNCTION=link_equal); CREATE OPERATOR ===== (LEFTARG=int,RIGHTARG=int,FUNCTION=link_equal)").unwrap();
    let links = "SELECT original.oprcom = linked.oid, linked.oprcom = original.oid, original.oprnegate = linked.oid, linked.oprnegate = original.oid FROM pg_operator AS original CROSS JOIN pg_operator AS linked WHERE original.oprname='===' AND linked.oprname='====' AND original.oprleft='integer'::regtype AND linked.oprleft='integer'::regtype";
    let assert_links = |session: &mut SqlSession<'_>, expected| {
        assert_eq!(
            session.execute(links).unwrap().rows,
            vec![vec![SqlValue::Bool(expected); 4]]
        );
    };
    let (state, message) = error(
        &mut session,
        "ALTER OPERATOR === (int,int) SET (COMMUTATOR= ====,NEGATOR= ===)",
    );
    assert_eq!(state, "42P13");
    assert!(message.contains("operator cannot be its own negator"));
    assert_links(&mut session, false);

    session
        .execute("BEGIN; ALTER OPERATOR === (int,int) SET (COMMUTATOR= ====,NEGATOR= ====)")
        .unwrap();
    assert_links(&mut session, true);
    session.execute("ROLLBACK").unwrap();
    assert_links(&mut session, false);

    session.execute("ALTER OPERATOR === (int,int) SET (COMMUTATOR= ====,NEGATOR= ====); ALTER OPERATOR === (int,int) SET (COMMUTATOR= ====,NEGATOR= ====)").unwrap();
    assert_links(&mut session, true);
    assert_eq!(
        rows(
            &mut session,
            "SELECT oprcom::regoperator::text, oprnegate::regoperator::text,
                    '===(integer,integer)'::regoperator::oid = oid,
                    'public.==='::regoper::oid = oid
             FROM pg_operator WHERE oprname = '==='"
        ),
        strings(&[&[
            "====(integer,integer)",
            "====(integer,integer)",
            "true",
            "true"
        ]])
    );
    let (state, message) = error(
        &mut session,
        "ALTER OPERATOR ===== (int,int) SET (COMMUTATOR= ===)",
    );
    assert_eq!(state, "42P13");
    assert!(message.contains("commutator operator === is already the commutator of operator ===="));
    let (state, message) = error(
        &mut session,
        "ALTER OPERATOR === (int,int) SET (NEGATOR= =====)",
    );
    assert_eq!(state, "42P13");
    assert!(message.contains("operator attribute \"negator\" cannot be changed"));
    assert_links(&mut session, true);
    session.execute("CREATE FUNCTION add_operator(int,int) RETURNS int LANGUAGE sql IMMUTABLE RETURN $1+$2; CREATE OPERATOR ~~~ (LEFTARG=int,RIGHTARG=int,FUNCTION=add_operator)").unwrap();
    let (state, message) = error(
        &mut session,
        "ALTER OPERATOR ~~~ (int,int) SET (NEGATOR= =====)",
    );
    assert_eq!(state, "42P13");
    assert!(message.contains("only boolean operators can have negators"));
}

#[test]
fn drop_column_removes_persisted_named_statistics_and_rollback_restores_them() {
    let dir = tempfile::tempdir().unwrap();
    let config = DbConfig::default().with_fsync(false);
    let named = "SELECT stxname, stxstattarget FROM pg_catalog.pg_statistic_ext \
                 WHERE stxrelid = 'ab1'::regclass ORDER BY stxname";
    let target = "SELECT attstattarget FROM pg_catalog.pg_attribute \
                  WHERE attrelid = 'ab1'::regclass AND attname = 'a'";
    let original = strings(&[
        &["ab1_a_b_c_stats", "27"],
        &["ab1_b_a_stats", "5"],
        &["ab1_b_c_stats", "11"],
    ]);
    let surviving = strings(&[&["ab1_b_c_stats", "11"]]);
    {
        let mut db = BicDb::open_with_config(dir.path(), config.clone()).unwrap();
        let mut session = SqlSession::new(&mut db);
        // The three objects and DROP come from PostgreSQL 18.4 stats_ext.sql.
        for statement in [
            "CREATE TABLE ab1 (a integer, b integer, c integer)",
            "INSERT INTO ab1 VALUES (42, 2, 3)",
            "CREATE STATISTICS ab1_b_c_stats ON b, c FROM ab1",
            "CREATE STATISTICS ab1_a_b_c_stats ON a, b, c FROM ab1",
            "CREATE STATISTICS ab1_b_a_stats ON b, a FROM ab1",
            "ALTER STATISTICS ab1_a_b_c_stats SET STATISTICS 27",
            "ALTER STATISTICS ab1_b_a_stats SET STATISTICS 5",
            "ALTER STATISTICS ab1_b_c_stats SET STATISTICS 11",
            "ALTER TABLE ab1 ALTER a SET STATISTICS 13",
        ] {
            session.execute(statement).unwrap();
        }
    }
    {
        let mut db = BicDb::open_with_config(dir.path(), config.clone()).unwrap();
        let mut session = SqlSession::new(&mut db);
        assert_eq!(rows(&mut session, named), original);
        assert_eq!(
            session.execute(target).unwrap().rows,
            vec![vec![SqlValue::Int(13)]]
        );
        session.execute("BEGIN").unwrap();
        session.execute("ALTER TABLE ab1 DROP COLUMN a").unwrap();
        assert_eq!(rows(&mut session, named), surviving);
        assert!(session.execute(target).unwrap().rows.is_empty());
        session
            .execute("ALTER TABLE ab1 ADD COLUMN a integer")
            .unwrap();
        assert_eq!(rows(&mut session, named), surviving);
        assert_eq!(
            session.execute(target).unwrap().rows,
            vec![vec![SqlValue::Null]]
        );
        session.execute("ROLLBACK").unwrap();
        assert_eq!(rows(&mut session, named), original);
        assert_eq!(
            session.execute(target).unwrap().rows,
            vec![vec![SqlValue::Int(13)]]
        );
        assert_eq!(
            rows(&mut session, "SELECT a,b,c FROM ab1"),
            strings(&[&["42", "2", "3"]])
        );

        session.execute("BEGIN").unwrap();
        session.execute("ALTER TABLE ab1 DROP COLUMN a").unwrap();
        assert_eq!(rows(&mut session, named), surviving);
        session
            .execute("ALTER TABLE ab1 ADD COLUMN a integer")
            .unwrap();
        session.execute("COMMIT").unwrap();
    }
    let mut db = BicDb::open_with_config(dir.path(), config).unwrap();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(rows(&mut session, named), surviving);
    assert_eq!(
        session.execute(target).unwrap().rows,
        vec![vec![SqlValue::Null]]
    );
    session
        .execute("CREATE STATISTICS ab1_b_a_stats ON b, a FROM ab1")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "SELECT stxname FROM pg_catalog.pg_statistic_ext ORDER BY stxname"
        ),
        strings(&[&["ab1_b_a_stats"], &["ab1_b_c_stats"]])
    );
}

#[test]
fn resolved_statistics_expressions_follow_column_rename_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let config = DbConfig::default().with_fsync(false);
    let named = "SELECT stxname FROM pg_catalog.pg_statistic_ext WHERE stxrelid = 'ab1'::regclass ORDER BY stxname";
    let original = strings(&[
        &["ab1_exprstat_1"],
        &["ab1_exprstat_3"],
        &["constant_only"],
        &["independent_expr"],
        &["mixed_expr"],
    ]);
    let surviving = strings(&[&["constant_only"], &["independent_expr"]]);
    {
        let mut db = BicDb::open_with_config(dir.path(), config.clone()).unwrap();
        let mut session = SqlSession::new(&mut db);
        // The expression-only and mixed forms come from PostgreSQL 18.4
        // stats_ext.sql. Constants depend on the table as a whole.
        for statement in [
            "CREATE TABLE ab1 (a integer, b integer, c integer)",
            "CREATE STATISTICS ab1_exprstat_1 ON (a+b) FROM ab1",
            "CREATE STATISTICS ab1_exprstat_3 ON (a+b), a FROM ab1",
            "CREATE STATISTICS independent_expr ON (b+1) FROM ab1",
            "CREATE STATISTICS constant_only ON (1+2) FROM ab1",
            "CREATE STATISTICS mixed_expr ON c, (ab1.a+2) FROM ab1",
        ] {
            session.execute(statement).unwrap();
        }
        assert_eq!(rows(&mut session, named), original);
        session.execute("BEGIN").unwrap();
        session
            .execute("ALTER TABLE ab1 RENAME COLUMN a TO renamed")
            .unwrap();
        assert_eq!(
            rows(
                &mut session,
                "SELECT stxkeys FROM pg_catalog.pg_statistic_ext WHERE stxname = 'ab1_exprstat_3'"
            ),
            strings(&[&["1"]])
        );
        assert!(rows(
            &mut session,
            "SELECT stxexprs FROM pg_catalog.pg_statistic_ext WHERE stxname = 'ab1_exprstat_1'",
        )[0][0]
            .contains("\"renamed\""));
        session
            .execute("ALTER TABLE ab1 DROP COLUMN renamed")
            .unwrap();
        assert_eq!(rows(&mut session, named), surviving);
        session.execute("ROLLBACK").unwrap();
        assert_eq!(rows(&mut session, named), original);

        session
            .execute("ALTER TABLE ab1 RENAME COLUMN a TO renamed")
            .unwrap();
        session
            .execute("ALTER TABLE ab1 ADD COLUMN a integer")
            .unwrap();
    }
    let mut db = BicDb::open_with_config(dir.path(), config).unwrap();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(rows(&mut session, named), original);
    session.execute("ALTER TABLE ab1 DROP COLUMN a").unwrap();
    assert_eq!(rows(&mut session, named), original);
    session
        .execute("ALTER TABLE ab1 DROP COLUMN renamed")
        .unwrap();
    assert_eq!(rows(&mut session, named), surviving);
    session.execute("DROP TABLE ab1").unwrap();
    session
        .execute("CREATE TABLE ab1 (a integer, b integer, c integer)")
        .unwrap();
    assert!(rows(&mut session, named).is_empty());
}

#[test]
fn statistics_expression_binding_requires_a_persisted_reader_capability() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let catalog = "__bicdb_pg_statistic_ext";
    let bound = "SELECT stxname FROM pg_catalog.pg_statistic_ext WHERE stxname = 'bound_stats'";
    {
        let mut session = SqlSession::new(&mut db);
        for statement in [
            "CREATE TABLE cap_stats (a int, b int)",
            "CREATE STATISTICS plain_stats ON a, b FROM cap_stats",
            "CREATE STATISTICS unbound_stats ON abs(a) FROM cap_stats",
        ] {
            session.execute(statement).unwrap();
        }
    }
    assert!(db.require_sql_statistics_expression_binding_v1().is_err());

    let original = db.get(catalog, "public.unbound_stats").unwrap().unwrap();
    let mut unmarked = original.as_ref().clone();
    unmarked.metadata["expression_columns"] = serde_json::json!(["a"]);
    db.insert(catalog, unmarked).unwrap();
    {
        let mut session = SqlSession::new(&mut db);
        let error = session.execute(bound).unwrap_err();
        assert!(error
            .to_string()
            .contains("missing its required reader capability"));
    }
    db.insert(catalog, original.as_ref().clone()).unwrap();

    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute("CREATE STATISTICS bound_stats ON (1+2) FROM cap_stats")
            .unwrap();
        assert_eq!(rows(&mut session, bound), strings(&[&["bound_stats"]]));
    }
    db.require_sql_statistics_expression_binding_v1().unwrap();
    drop(db);

    let mut db = BicDb::open(dir.path()).unwrap();
    db.require_sql_statistics_expression_binding_v1().unwrap();
    let mut session = SqlSession::new(&mut db);
    session.execute("BEGIN").unwrap();
    session.execute("DROP STATISTICS bound_stats").unwrap();
    assert!(rows(&mut session, bound).is_empty());
    session.execute("ROLLBACK").unwrap();
    assert_eq!(rows(&mut session, bound), strings(&[&["bound_stats"]]));
}

#[test]
fn column_statistics_target_is_typed_and_durable() {
    let dir = tempfile::tempdir().unwrap();
    let config = DbConfig::default().with_fsync(false);
    let target = "SELECT attstattarget FROM pg_catalog.pg_attribute
                  WHERE attrelid = 'ab1'::regclass AND attname = 'a'";
    {
        let mut db = BicDb::open_with_config(dir.path(), config.clone()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute("CREATE TABLE ab1 (a integer, b integer)")
            .unwrap();
        session
            .execute("CREATE TABLE stats_virtual (a integer, c integer GENERATED ALWAYS AS (a + 1) VIRTUAL)")
            .unwrap();
        assert_eq!(
            session.execute(target).unwrap().rows,
            vec![vec![SqlValue::Null]]
        );
        // These are the original PostgreSQL 18.4 stats_ext statements.
        session
            .execute("ALTER TABLE ab1 ALTER a SET STATISTICS 0")
            .unwrap();
        let result = session.execute(target).unwrap();
        assert_eq!(result.column_types, vec![Some("int2".into())]);
        assert_eq!(result.rows, vec![vec![SqlValue::Int(0)]]);
        session
            .execute("ALTER TABLE ab1 ALTER a SET STATISTICS -1")
            .unwrap();
        assert_eq!(
            session.execute(target).unwrap().rows,
            vec![vec![SqlValue::Null]]
        );
        for (statement, state) in [
            ("ALTER TABLE ab1 ALTER a SET STATISTICS -2", "22023"),
            ("ALTER TABLE ab1 ALTER a SET STATISTICS 1.0", "42601"),
            ("ALTER TABLE ab1 ALTER a SET STATISTICS 2147483648", "42601"),
            ("ALTER TABLE ab1 ALTER ctid SET STATISTICS 0", "0A000"),
            (
                "ALTER TABLE stats_virtual ALTER c SET STATISTICS 0",
                "0A000",
            ),
            ("ALTER TABLE ab1 ALTER missing SET STATISTICS 0", "42703"),
        ] {
            assert_eq!(error(&mut session, statement).0, state, "{statement}");
        }
        let clipped = session
            .execute("ALTER TABLE ONLY public.ab1 ALTER COLUMN \"a\" SET\n STATISTICS +10001")
            .unwrap();
        assert_eq!(clipped.notices.len(), 1);
        assert_eq!(clipped.notices[0].sqlstate, "22023");
        assert_eq!(
            session.execute(target).unwrap().rows,
            vec![vec![SqlValue::Int(10000)]]
        );
        session
            .execute("CREATE TABLE ab1_child () INHERITS (ab1)")
            .unwrap();
        assert_eq!(
            session
                .execute("SELECT attstattarget FROM pg_attribute WHERE attrelid = 'ab1_child'::regclass AND attname = 'a'")
                .unwrap()
                .rows,
            vec![vec![SqlValue::Null]]
        );
        assert_eq!(
            error(&mut session, "ALTER TABLE ab1 ALTER a SET STATISTICS 99").0,
            "0A000"
        );
    }
    let mut db = BicDb::open_with_config(dir.path(), config).unwrap();
    let mut session = SqlSession::new(&mut db);
    assert_eq!(
        session.execute(target).unwrap().rows,
        vec![vec![SqlValue::Int(10000)]]
    );
    session.execute("CREATE TABLE defaults(a integer)").unwrap();
    session
        .execute("ALTER TABLE defaults ALTER a SET STATISTICS 5")
        .unwrap();
    session
        .execute("ALTER TABLE defaults ALTER a SET STATISTICS DEFAULT")
        .unwrap();
    assert_eq!(
        session.execute("SELECT attstattarget FROM pg_attribute WHERE attrelid = 'defaults'::regclass AND attname = 'a'").unwrap().rows,
        vec![vec![SqlValue::Null]]
    );
}

#[test]
fn column_statistics_target_refuses_embedded_transaction_and_text_batch() {
    with_session(|session| {
        session.execute("CREATE TABLE ab1(a integer)").unwrap();
        session.execute("BEGIN").unwrap();
        assert_eq!(
            error(session, "ALTER TABLE ab1 ALTER a SET STATISTICS 7").0,
            "25001"
        );
        session.execute("ROLLBACK").unwrap();
        assert_eq!(
            error(
                session,
                "ALTER TABLE ab1 ALTER a SET STATISTICS 7; SELECT 1"
            )
            .0,
            "25001"
        );
        assert_eq!(
            error(
                session,
                "SELECT 1; ALTER TABLE ab1 ALTER a SET STATISTICS 7"
            )
            .0,
            "25001"
        );
        // The last statement still belongs to the submitted batch even
        // when an earlier COMMIT ended its explicit transaction.
        assert_eq!(
            error(
                session,
                "BEGIN; COMMIT; ALTER TABLE ab1 ALTER a SET STATISTICS 7"
            )
            .0,
            "25001"
        );
        assert_eq!(session
            .execute("SELECT attstattarget FROM pg_attribute WHERE attrelid = 'ab1'::regclass AND attname = 'a'")
            .unwrap().rows, vec![vec![SqlValue::Null]]);
    });
}
