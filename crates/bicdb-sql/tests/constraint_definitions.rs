//! Constraint catalog texts as PostgreSQL 18 has them: exclusion constraints declared inside
//! CREATE TABLE (named or not, elements in declared order) and NOT NULL constraints.
use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

fn run(db: &mut BicDb, sql: &str) {
    SqlSession::new(db)
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn cells(db: &mut BicDb, sql: &str) -> Vec<Vec<String>> {
    SqlSession::new(db)
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
        .iter()
        .map(|row| row.iter().map(|value| value.to_cell()).collect())
        .collect()
}

fn fails(db: &mut BicDb, sql: &str) -> String {
    SqlSession::new(db)
        .execute(sql)
        .unwrap_err()
        .sqlstate()
        .to_string()
}

#[test]
fn create_table_takes_exclusion_constraints_inline() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    run(
        &mut db,
        "CREATE TABLE r (room int, during int4range, \
         EXCLUDE USING gist (room WITH =, during WITH &&))",
    );
    run(
        &mut db,
        "CREATE TABLE r2 (room int, during int4range, \
         CONSTRAINT r2_no_overlap EXCLUDE USING gist (during WITH &&, room WITH =))",
    );
    run(
        &mut db,
        "CREATE TABLE r3 (room int, during int4range, EXCLUDE USING gist (during WITH &&))",
    );
    assert_eq!(
        cells(
            &mut db,
            "SELECT conname, contype, pg_get_constraintdef(oid) FROM pg_constraint \
             WHERE contype = 'x' ORDER BY conname"
        ),
        [
            [
                "r2_no_overlap",
                "x",
                "EXCLUDE USING gist (during WITH &&, room WITH =)"
            ],
            ["r3_during_excl", "x", "EXCLUDE USING gist (during WITH &&)"],
            [
                "r_room_during_excl",
                "x",
                "EXCLUDE USING gist (room WITH =, during WITH &&)"
            ],
        ]
    );
    run(&mut db, "INSERT INTO r VALUES (1, '[1,5)'), (2, '[1,5)')");
    assert_eq!(fails(&mut db, "INSERT INTO r VALUES (1, '[3,8)')"), "23P01");
    run(&mut db, "INSERT INTO r2 VALUES (1, '[1,5)')");
    assert_eq!(
        fails(&mut db, "INSERT INTO r2 VALUES (1, '[3,8)')"),
        "23P01"
    );
    // A column named like the keyword is a column.
    run(&mut db, "CREATE TABLE kw (exclude int)");
    // A constraint that cannot be created leaves no table behind.
    assert_eq!(
        fails(
            &mut db,
            "CREATE TABLE bad (room int, EXCLUDE USING gist (missing WITH &&))"
        ),
        "42703"
    );
    assert_eq!(fails(&mut db, "SELECT * FROM bad"), "42P01");
}

#[test]
fn not_null_constraint_definitions_name_the_column_after_the_keywords() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    run(&mut db, "CREATE TABLE n (id int NOT NULL, v text)");
    assert_eq!(
        cells(
            &mut db,
            "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint \
             WHERE conrelid::regclass::text = 'n' AND contype = 'n'"
        ),
        [["n_id_not_null", "NOT NULL id"]]
    );
}

#[test]
fn foreign_key_definitions_keep_actions_timing_validation_and_quoted_names() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    run(
        &mut db,
        r#"CREATE TABLE "Parent.Table" ("Key Col" int PRIMARY KEY);
           CREATE TABLE fk_deparse_probe ("Ref Col" int, ordinary int);
           ALTER TABLE fk_deparse_probe ADD CONSTRAINT fk_order
             FOREIGN KEY ("Ref Col") REFERENCES "Parent.Table" ("Key Col")
             ON UPDATE CASCADE ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED NOT VALID;
           ALTER TABLE fk_deparse_probe ADD CONSTRAINT fk_control
             FOREIGN KEY (ordinary) REFERENCES "Parent.Table" ("Key Col");"#,
    );
    let sql =
        "SELECT conname, convalidated, pg_get_constraintdef(oid), pg_get_constraintdef(oid, true)
                FROM pg_constraint WHERE contype = 'f' AND conrelid = 'fk_deparse_probe'::regclass
                ORDER BY conname";
    let control = r#"FOREIGN KEY (ordinary) REFERENCES "Parent.Table"("Key Col")"#;
    let action = r#"FOREIGN KEY ("Ref Col") REFERENCES "Parent.Table"("Key Col") ON UPDATE CASCADE ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED"#;
    let not_valid = format!("{action} NOT VALID");
    assert_eq!(
        cells(&mut db, sql),
        [
            ["fk_control", "true", control, control],
            ["fk_order", "false", not_valid.as_str(), not_valid.as_str()],
        ],
    );
    run(
        &mut db,
        "ALTER TABLE fk_deparse_probe VALIDATE CONSTRAINT fk_order",
    );
    assert_eq!(
        cells(&mut db, sql),
        [
            ["fk_control", "true", control, control],
            ["fk_order", "true", action, action]
        ],
    );
}

#[test]
fn check_constraint_definitions_observe_pretty_mode_and_validation_flags() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    run(
        &mut db,
        "CREATE TABLE checks (a int, b numeric, ok bool,
           CONSTRAINT codex_check_compound CHECK (a > 0 AND b < 7),
           CONSTRAINT codex_check_membership CHECK (a IN (1, 2)),
           CONSTRAINT codex_check_no_inherit CHECK (a > 0) NO INHERIT,
           CONSTRAINT codex_check_not CHECK (NOT ok));
         ALTER TABLE checks ADD CONSTRAINT codex_check_not_valid CHECK (a > 3) NOT VALID",
    );
    assert_eq!(
        cells(
            &mut db,
            "SELECT conname, pg_get_constraintdef(oid), pg_get_constraintdef(oid, true)
             FROM pg_constraint WHERE contype = 'c' AND conrelid = 'checks'::regclass
             ORDER BY conname",
        ),
        [
            [
                "codex_check_compound",
                "CHECK (((a > 0) AND (b < (7)::numeric)))",
                "CHECK (a > 0 AND b < 7::numeric)",
            ],
            [
                "codex_check_membership",
                "CHECK ((a = ANY (ARRAY[1, 2])))",
                "CHECK (a = ANY (ARRAY[1, 2]))",
            ],
            [
                "codex_check_no_inherit",
                "CHECK ((a > 0)) NO INHERIT",
                "CHECK (a > 0) NO INHERIT",
            ],
            ["codex_check_not", "CHECK ((NOT ok))", "CHECK (NOT ok)"],
            [
                "codex_check_not_valid",
                "CHECK ((a > 3)) NOT VALID",
                "CHECK (a > 3) NOT VALID",
            ],
        ]
    );
    assert_eq!(
        SqlSession::new(&mut db)
            .execute(
                "SELECT pg_get_constraintdef(oid, false), pg_get_constraintdef(oid, NULL)
                 FROM pg_constraint WHERE conname = 'codex_check_not'",
            )
            .unwrap()
            .rows,
        [[SqlValue::String("CHECK ((NOT ok))".into()), SqlValue::Null]]
    );
}
