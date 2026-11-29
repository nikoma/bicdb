//! Indexes and constraints of a partitioned table reach its partitions as in
//! PostgreSQL: CREATE INDEX builds one per partition (recursively), new and
//! attached partitions get theirs, an attached index cannot be dropped alone,
//! and a UNIQUE index must include the partition key.
use bicdb_core::{BicDb, DbConfig};
use bicdb_sql::{SqlSession, SqlValue};

fn s(value: &str) -> SqlValue {
    SqlValue::String(value.into())
}

fn rows(sql: &mut SqlSession<'_>, query: &str) -> Vec<Vec<SqlValue>> {
    sql.execute(query).unwrap().rows
}

fn partition_indexes(sql: &mut SqlSession<'_>, pattern: &str) -> Vec<Vec<SqlValue>> {
    rows(
        sql,
        &format!(
            "SELECT t.relname, c.relname, c.relkind FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_class t ON t.oid = i.indrelid WHERE t.relname LIKE '{pattern}' ORDER BY 1, 2"
        ),
    )
}

#[test]
fn unnamed_indexes_attach_in_the_owning_temporary_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    for statement in [
        "CREATE TABLE permanent (b int)",
        "CREATE INDEX prtx2_1_b_idx ON permanent (b)",
        "CREATE TEMP TABLE prtx2 (a int, b int, c int) PARTITION BY RANGE (a)",
        "CREATE TEMP TABLE prtx2_1 PARTITION OF prtx2 FOR VALUES FROM (1) TO (11)",
        "CREATE TEMP TABLE prtx2_2 PARTITION OF prtx2 FOR VALUES FROM (11) TO (21)",
        "INSERT INTO prtx2 VALUES (1,2,3), (12,13,14)",
        "CREATE INDEX ON prtx2 (b)",
        "CREATE INDEX ON prtx2 (c)",
        "CREATE INDEX ON prtx2 (b)",
    ] {
        sql.execute(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    assert_eq!(
        rows(
            &mut sql,
            "SELECT p.relname, c.relname FROM pg_inherits i
             JOIN pg_class p ON p.oid = i.inhparent JOIN pg_class c ON c.oid = i.inhrelid
             WHERE p.relkind = 'I' ORDER BY 1, 2"
        ),
        vec![
            vec![s("prtx2_b_idx"), s("prtx2_1_b_idx")],
            vec![s("prtx2_b_idx"), s("prtx2_2_b_idx")],
            vec![s("prtx2_b_idx1"), s("prtx2_1_b_idx1")],
            vec![s("prtx2_b_idx1"), s("prtx2_2_b_idx1")],
            vec![s("prtx2_c_idx"), s("prtx2_1_c_idx")],
            vec![s("prtx2_c_idx"), s("prtx2_2_c_idx")],
        ]
    );
    for statement in [
        "DROP INDEX prtx2_1_b_idx",
        "DROP INDEX pg_temp.prtx2_1_b_idx",
    ] {
        let error = sql.execute(statement).unwrap_err();
        assert_eq!(error.sqlstate(), "2BP01", "{statement}: {error}");
    }
    sql.execute("DROP INDEX pg_temp.prtx2_b_idx").unwrap();
    assert_eq!(
        rows(&mut sql, "SELECT count(*) FROM prtx2 WHERE b = 13"),
        vec![vec![SqlValue::Int(1)]]
    );
    assert_eq!(
        partition_indexes(&mut sql, "permanent"),
        vec![vec![s("permanent"), s("prtx2_1_b_idx"), s("i")]]
    );
}

#[test]
fn create_index_on_partitioned_table_reaches_every_partition() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    {
        let mut sql = SqlSession::new(&mut db);
        sql.execute("CREATE TABLE pi (a int, b int) PARTITION BY RANGE (a)")
            .unwrap();
        sql.execute("CREATE TABLE pi_1 PARTITION OF pi FOR VALUES FROM (0) TO (10)")
            .unwrap();
        sql.execute(
            "CREATE TABLE pi_2 PARTITION OF pi FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (a)",
        )
        .unwrap();
        sql.execute("CREATE TABLE pi_2a PARTITION OF pi_2 FOR VALUES FROM (10) TO (15)")
            .unwrap();
        sql.execute("CREATE INDEX pi_b ON pi (b)").unwrap();
        // A partition created later and one attached later get the index;
        // an equivalent existing index is adopted instead of duplicated.
        sql.execute("CREATE TABLE pi_3 PARTITION OF pi FOR VALUES FROM (20) TO (30)")
            .unwrap();
        sql.execute("CREATE TABLE pi_4 (a int, b int)").unwrap();
        sql.execute("CREATE INDEX pi_4_mine ON pi_4 (b)").unwrap();
        sql.execute("ALTER TABLE pi ATTACH PARTITION pi_4 FOR VALUES FROM (30) TO (40)")
            .unwrap();
        sql.execute("INSERT INTO pi VALUES (1, 1), (12, 2), (25, 3), (35, 4)")
            .unwrap();
    }
    db.close().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    assert_eq!(
        partition_indexes(&mut sql, "pi%"),
        vec![
            vec![s("pi"), s("pi_b"), s("I")],
            vec![s("pi_1"), s("pi_1_b_idx"), s("i")],
            vec![s("pi_2"), s("pi_2_b_idx"), s("I")],
            vec![s("pi_2a"), s("pi_2a_b_idx"), s("i")],
            vec![s("pi_3"), s("pi_3_b_idx"), s("i")],
            vec![s("pi_4"), s("pi_4_mine"), s("i")],
        ]
    );
    assert_eq!(
        rows(
            &mut sql,
            "SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = 'pi_b'::regclass ORDER BY 1"
        ),
        vec![
            vec![s("pi_1_b_idx")],
            vec![s("pi_2_b_idx")],
            vec![s("pi_3_b_idx")],
            vec![s("pi_4_mine")],
        ]
    );
    let error = sql.execute("DROP INDEX pi_1_b_idx").unwrap_err();
    assert_eq!(error.sqlstate(), "2BP01");
    assert_eq!(
        error.postgres_message(),
        "cannot drop index pi_1_b_idx because index pi_b requires it"
    );
    sql.execute("DROP INDEX pi_b").unwrap();
    assert_eq!(
        partition_indexes(&mut sql, "pi%"),
        Vec::<Vec<SqlValue>>::new()
    );
    assert_eq!(
        rows(&mut sql, "SELECT count(*) FROM pi WHERE b = 3"),
        vec![vec![SqlValue::Int(1)]]
    );
}

#[test]
fn partition_index_on_only_tracks_real_attachments_and_included_columns() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    let status = "SELECT indisvalid, indisready FROM pg_index
                  WHERE indexrelid = 'only_parent_idx'::regclass";
    sql.execute("CREATE TABLE only_parent (part int, code text, val int) PARTITION BY RANGE(part)")
        .unwrap();
    sql.execute("CREATE TABLE only_first PARTITION OF only_parent FOR VALUES FROM (0) TO (10)")
        .unwrap();
    sql.execute(
        "CREATE INDEX only_parent_idx ON ONLY only_parent (part DESC, lower(code)) INCLUDE (val)",
    )
    .unwrap();
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(false), SqlValue::Bool(true)]]
    );
    assert_eq!(
        rows(&mut sql, "SELECT indnatts, indnkeyatts, indkey, indoption, pg_get_indexdef(indexrelid)
                        FROM pg_index WHERE indexrelid = 'only_parent_idx'::regclass"),
        [[SqlValue::Int(3), SqlValue::Int(2), s("1 0 3"), s("3 0"),
          s("CREATE INDEX only_parent_idx ON ONLY public.only_parent USING btree (part DESC, lower(code)) INCLUDE (val)")]]
    );
    assert_eq!(
        rows(
            &mut sql,
            "SELECT relnatts, relkind, relfilenode FROM pg_class WHERE oid = 'only_parent_idx'::regclass"
        ),
        [[SqlValue::Int(3), s("I"), SqlValue::Int(0)]]
    );

    sql.execute("CREATE TABLE only_later PARTITION OF only_parent FOR VALUES FROM (10) TO (20)")
        .unwrap();
    let children = "SELECT inhrelid::regclass::text FROM pg_inherits
                    WHERE inhparent = 'only_parent_idx'::regclass ORDER BY 1";
    assert_eq!(rows(&mut sql, children), [[s("only_later_part_lower_idx")]]);
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(false), SqlValue::Bool(true)]]
    );
    sql.execute("CREATE INDEX wrong_child ON only_first (part, upper(code)) INCLUDE (val)")
        .unwrap();
    assert_eq!(
        sql.execute("ALTER INDEX only_parent_idx ATTACH PARTITION wrong_child")
            .unwrap_err()
            .sqlstate(),
        "42P17"
    );
    sql.execute("CREATE INDEX only_first_idx ON only_first (part DESC, lower(code)) INCLUDE (val)")
        .unwrap();
    // Merely creating a matching index does not attach it.
    assert_eq!(rows(&mut sql, children), [[s("only_later_part_lower_idx")]]);
    sql.execute("BEGIN").unwrap();
    sql.execute("ALTER INDEX only_parent_idx ATTACH PARTITION only_first_idx")
        .unwrap();
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(true), SqlValue::Bool(true)]]
    );
    sql.execute("ROLLBACK").unwrap();
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(false), SqlValue::Bool(true)]]
    );
    sql.execute("ALTER INDEX only_parent_idx ATTACH PARTITION only_first_idx")
        .unwrap();
    sql.execute("ALTER INDEX only_parent_idx ATTACH PARTITION only_first_idx")
        .unwrap();
    assert_eq!(
        rows(&mut sql, children),
        [[s("only_first_idx")], [s("only_later_part_lower_idx")]]
    );
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(true), SqlValue::Bool(true)]]
    );
    assert_eq!(
        sql.execute("DROP INDEX only_first_idx")
            .unwrap_err()
            .sqlstate(),
        "2BP01"
    );
    assert_eq!(
        sql.execute("ALTER TABLE only_first RENAME COLUMN code TO changed_code")
            .unwrap_err()
            .sqlstate(),
        "42P16"
    );
    assert_eq!(
        sql.execute("ALTER TABLE only_parent DROP COLUMN val")
            .unwrap_err()
            .sqlstate(),
        "0A000"
    );
    sql.execute("DROP INDEX only_parent_idx").unwrap();
    assert_eq!(
        partition_indexes(&mut sql, "only_%"),
        [[s("only_first"), s("wrong_child"), s("i")]]
    );
    drop(sql);
    db.require_sql_partition_index_v1().unwrap();
}

#[test]
fn empty_partitioned_index_on_only_is_valid_and_new_child_inherits_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TABLE only_empty (k int, v int) PARTITION BY LIST (k)")
        .unwrap();
    sql.execute("CREATE INDEX only_empty_idx ON ONLY only_empty (v)")
        .unwrap();
    let status = "SELECT indisvalid, indisready FROM pg_index
                  WHERE indexrelid = 'only_empty_idx'::regclass";
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(true), SqlValue::Bool(true)]]
    );
    sql.execute("CREATE TABLE only_leaf PARTITION OF only_empty FOR VALUES IN (1)")
        .unwrap();
    assert_eq!(
        rows(&mut sql, status),
        [[SqlValue::Bool(true), SqlValue::Bool(true)]]
    );
    assert_eq!(
        rows(
            &mut sql,
            "SELECT inhrelid::regclass::text FROM pg_inherits
        WHERE inhparent = 'only_empty_idx'::regclass"
        ),
        [[s("only_leaf_v_idx")]]
    );
}

#[test]
fn partition_index_only_follows_renamed_keys_and_included_columns() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute(
        "CREATE TABLE rename_only (part int, v text, payload int) PARTITION BY LIST (part)",
    )
    .unwrap();
    sql.execute("CREATE INDEX rename_only_idx ON ONLY rename_only (v DESC) INCLUDE (payload)")
        .unwrap();
    sql.execute(r#"ALTER TABLE rename_only RENAME COLUMN v TO "value.final""#)
        .unwrap();
    sql.execute(r#"ALTER TABLE rename_only RENAME COLUMN payload TO "included.final""#)
        .unwrap();
    assert_eq!(
        rows(
            &mut sql,
            "SELECT indkey, indisvalid, pg_get_indexdef(indexrelid) FROM pg_index
                        WHERE indexrelid = 'rename_only_idx'::regclass"
        ),
        [[
            s("2 3"),
            SqlValue::Bool(true),
            s(
                r#"CREATE INDEX rename_only_idx ON ONLY public.rename_only USING btree ("value.final" DESC) INCLUDE ("included.final")"#
            )
        ]]
    );
    sql.execute(r#"ALTER TABLE rename_only DROP COLUMN "included.final""#)
        .unwrap();
    assert_eq!(
        rows(
            &mut sql,
            "SELECT count(*) FROM pg_class WHERE relname = 'rename_only_idx'"
        ),
        [[SqlValue::Int(0)]]
    );
}

#[test]
fn unique_index_on_partitioned_table_needs_the_key_and_is_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TABLE pu (a int, b int) PARTITION BY LIST (a)")
        .unwrap();
    sql.execute("CREATE TABLE pu_1 PARTITION OF pu FOR VALUES IN (1)")
        .unwrap();
    sql.execute("CREATE TABLE pu_2 PARTITION OF pu FOR VALUES IN (2)")
        .unwrap();
    let error = sql
        .execute("CREATE UNIQUE INDEX pu_b ON pu (b)")
        .unwrap_err();
    assert_eq!(error.sqlstate(), "0A000");
    assert_eq!(
        error.postgres_message(),
        "unique constraint on partitioned table must include all partitioning columns"
    );
    sql.execute("CREATE UNIQUE INDEX pu_ab ON pu (a, b)")
        .unwrap();
    sql.execute("INSERT INTO pu VALUES (1, 1), (2, 1)").unwrap();
    assert_eq!(
        sql.execute("INSERT INTO pu VALUES (1, 1)")
            .unwrap_err()
            .sqlstate(),
        "23505"
    );
}

#[test]
fn detached_partition_keeps_its_index_as_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TABLE pd (a int, b int) PARTITION BY LIST (a)")
        .unwrap();
    sql.execute("CREATE TABLE pd_1 PARTITION OF pd FOR VALUES IN (1)")
        .unwrap();
    sql.execute("CREATE INDEX pd_b ON pd (b)").unwrap();
    sql.execute("ALTER TABLE pd DETACH PARTITION pd_1").unwrap();
    sql.execute("DROP INDEX pd_1_b_idx").unwrap();
}

#[test]
fn checks_reach_partitions_and_attach_requires_them() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute(
        "CREATE TABLE pc (a int, b int CONSTRAINT pc_b CHECK (b > 0)) PARTITION BY LIST (a)",
    )
    .unwrap();
    sql.execute("CREATE TABLE pc_1 PARTITION OF pc FOR VALUES IN (1)")
        .unwrap();
    sql.execute("ALTER TABLE pc ADD CONSTRAINT pc_b2 CHECK (b < 100)")
        .unwrap();
    sql.execute("ALTER TABLE pc ALTER COLUMN a SET NOT NULL")
        .unwrap();
    // Added to the parent, enforced on direct inserts into the partition.
    let error = sql.execute("INSERT INTO pc_1 VALUES (1, 200)").unwrap_err();
    assert_eq!(
        (error.sqlstate(), error.postgres_message().as_str()),
        (
            "23514",
            "new row for relation \"pc_1\" violates check constraint \"pc_b2\""
        )
    );
    sql.execute("CREATE TABLE pc_2 (a int NOT NULL, b int)")
        .unwrap();
    let error = sql
        .execute("ALTER TABLE pc ATTACH PARTITION pc_2 FOR VALUES IN (2)")
        .unwrap_err();
    assert_eq!(
        (error.sqlstate(), error.postgres_message().as_str()),
        ("42804", "child table is missing constraint \"pc_b\"")
    );
    sql.execute(
        "CREATE TABLE pc_3 (a int NOT NULL, b int CONSTRAINT pc_b CHECK (b > 0) CONSTRAINT pc_b2 CHECK (b < 100))",
    )
    .unwrap();
    sql.execute("ALTER TABLE pc ATTACH PARTITION pc_3 FOR VALUES IN (3)")
        .unwrap();
}

#[test]
fn unnamed_indexes_get_postgresql_names() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open_with_config(dir.path(), DbConfig::default()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TABLE nm (a int, b text) PARTITION BY LIST (a)")
        .unwrap();
    sql.execute("CREATE TABLE nm_1 PARTITION OF nm FOR VALUES IN (1)")
        .unwrap();
    sql.execute("CREATE INDEX ON nm (a, b)").unwrap();
    sql.execute("CREATE INDEX ON nm (a, b)").unwrap();
    sql.execute("CREATE INDEX ON nm (lower(b))").unwrap();
    assert_eq!(
        partition_indexes(&mut sql, "nm%")
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>(),
        vec![
            s("nm_a_b_idx"),
            s("nm_a_b_idx1"),
            s("nm_lower_idx"),
            s("nm_1_a_b_idx"),
            s("nm_1_a_b_idx1"),
            s("nm_1_lower_idx"),
        ]
    );
}
