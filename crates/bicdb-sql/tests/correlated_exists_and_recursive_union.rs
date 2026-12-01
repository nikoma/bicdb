//! A correlated EXISTS over a table without a primary key is answered from one scan of the inner
//! table instead of a rescan per outer row, and a recursive UNION over a type without hashing is
//! refused like PostgreSQL instead of iterating forever.
use bicdb_core::BicDb;
use bicdb_sql::SqlSession;
use std::time::Duration;

fn cells(db: &mut BicDb, sql: &str) -> Vec<Vec<String>> {
    SqlSession::new(db)
        .execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
        .iter()
        .map(|row| row.iter().map(|value| value.to_cell()).collect())
        .collect()
}

#[test]
fn recursive_search_and_cycle_expose_rank_mark_and_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    SqlSession::new(&mut db)
        .execute("CREATE TABLE edges(parent int, child int); INSERT INTO edges VALUES (1,2),(1,3),(2,4),(3,4),(4,1)")
        .unwrap();
    let rows = cells(
        &mut db,
        "WITH RECURSIVE walk(n) AS (
        SELECT 1 UNION ALL SELECT e.child FROM walk w JOIN edges e ON e.parent = w.n
    ) SEARCH DEPTH FIRST BY n SET ord CYCLE n SET hit USING path
    SELECT n, hit, ord::text, path::text FROM walk ORDER BY walk.ord",
    );
    let expected = [
        ["1", "false", "{(1)}", "{(1)}"],
        ["2", "false", "{(1),(2)}", "{(1),(2)}"],
        ["4", "false", "{(1),(2),(4)}", "{(1),(2),(4)}"],
        ["1", "true", "{(1),(2),(4),(1)}", "{(1),(2),(4),(1)}"],
        ["3", "false", "{(1),(3)}", "{(1),(3)}"],
        ["4", "false", "{(1),(3),(4)}", "{(1),(3),(4)}"],
        ["1", "true", "{(1),(3),(4),(1)}", "{(1),(3),(4),(1)}"],
    ];
    assert_eq!(rows, expected.map(|row| row.map(String::from).to_vec()));

    let rows = cells(&mut db, "WITH RECURSIVE walk(n, depth) AS (
        SELECT 1,0 UNION ALL SELECT e.child,w.depth+1 FROM walk w JOIN edges e ON e.parent = w.n WHERE w.depth < 2
    ) SEARCH BREADTH FIRST BY n SET ord
    SELECT n, ord::text FROM walk ORDER BY walk.ord");
    assert_eq!(
        rows,
        [
            ["1", "(0,1)"],
            ["2", "(1,2)"],
            ["3", "(1,3)"],
            ["4", "(2,4)"],
            ["4", "(2,4)"]
        ]
        .map(|row| row.map(String::from).to_vec())
    );
}

const RECURSIVE_GRAPH: &str = "WITH RECURSIVE search_graph(f, t, label) AS (
    SELECT * FROM graph0 g
    UNION ALL SELECT g.* FROM graph0 g, search_graph sg WHERE g.f = sg.t
) SEARCH DEPTH FIRST BY f, t SET seq SELECT * FROM search_graph ORDER BY seq";

fn recursive_graph_path_text(sql: &str, column: &str) -> String {
    // The embedded cell is a typed array carrier. Ask SQL for its text output.
    sql.replace(
        &format!("SELECT * FROM search_graph ORDER BY {column}"),
        &format!("SELECT {column}::text FROM search_graph ORDER BY search_graph.{column}"),
    )
}

#[test]
fn recursive_search_and_cycle_bind_table_wildcards_in_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE graph0 (f int, t int, label text);
         INSERT INTO graph0 VALUES (1,2,'arc 1 -> 2'), (2,3,'arc 2 -> 3'), (1,3,'arc 1 -> 3'),
            (1,4,'arc 1 -> 4'), (4,5,'arc 4 -> 5');
         CREATE SCHEMA alternate;
         CREATE TABLE alternate.graph0 (f int, t int, label text);
         INSERT INTO alternate.graph0 VALUES (7,8,'alternate');",
        )
        .unwrap();

    // PostgreSQL 18.4 with.sql graph query, including the multi-column path.
    let result = session.execute(RECURSIVE_GRAPH).unwrap();
    assert_eq!(result.columns, ["f", "t", "label", "seq"]);
    assert_eq!(result.rows.len(), 7);
    assert_eq!(result.column_types[3].as_deref(), Some("record[]"));
    let text = session
        .execute(&recursive_graph_path_text(RECURSIVE_GRAPH, "seq"))
        .unwrap();
    assert_eq!(text.rows[0][0].to_cell(), r#"{"(1,2)"}"#);
    assert_eq!(text.rows[1][0].to_cell(), r#"{"(1,2)","(2,3)"}"#);
    let cycle = RECURSIVE_GRAPH.replace(
        "SEARCH DEPTH FIRST BY f, t SET seq SELECT * FROM search_graph ORDER BY seq",
        "CYCLE f, t SET hit USING path SELECT * FROM search_graph ORDER BY path",
    );
    let result = session.execute(&cycle).unwrap();
    assert_eq!(result.columns, ["f", "t", "label", "hit", "path"]);
    assert_eq!(result.rows.len(), 7);
    assert_eq!(result.column_types[4].as_deref(), Some("record[]"));
    assert_eq!(result.rows[1][3].to_cell(), "false");
    let text = session
        .execute(&recursive_graph_path_text(&cycle, "path"))
        .unwrap();
    assert_eq!(text.rows[1][0].to_cell(), r#"{"(1,2)","(2,3)"}"#);

    session
        .execute("BEGIN; SET LOCAL search_path TO alternate")
        .unwrap();
    let renamed = RECURSIVE_GRAPH
        .replace("search_graph(f, t, label)", "search_graph(source)")
        .replace("BY f, t SET seq", "BY source, t SET seq");
    let result = session.execute(&renamed).unwrap();
    assert_eq!(result.columns, ["source", "t", "label", "seq"]);
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][2].to_cell(), "alternate");
    session.execute("ROLLBACK").unwrap();
    assert_eq!(session.execute(RECURSIVE_GRAPH).unwrap().rows.len(), 7);
}

#[test]
fn recursive_wildcard_checks_width_aliases_and_read_privileges() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE graph0 (f int, t int, label text);
         CREATE TABLE narrower_graph (f int, t int);
         CREATE ROLE graph_reader;
         GRANT SELECT(f, t) ON graph0 TO graph_reader;",
        )
        .unwrap();
    for (sql, error) in [
        (
            RECURSIVE_GRAPH.replace(
                "FROM graph0 g, search_graph sg",
                "FROM narrower_graph g, search_graph sg",
            ),
            "42601",
        ),
        (
            RECURSIVE_GRAPH.replace(
                "search_graph(f, t, label)",
                "search_graph(f, t, label, extra)",
            ),
            "42P10",
        ),
        (
            RECURSIVE_GRAPH.replace(
                "search_graph sg WHERE g.f = sg.t",
                "search_graph g WHERE g.f = g.t",
            ),
            "42712",
        ),
        (
            RECURSIVE_GRAPH.replace("SELECT g.*", "SELECT graph0.*"),
            "42P01",
        ),
        (RECURSIVE_GRAPH.replace("SET seq", "SET label"), "42601"),
    ] {
        let failure = session.execute(&sql).unwrap_err();
        assert_eq!(failure.sqlstate(), error, "{sql}: {failure}");
    }
    session.execute("SET ROLE graph_reader").unwrap();
    assert_eq!(
        session.execute(RECURSIVE_GRAPH).unwrap_err().sqlstate(),
        "42501"
    );
}

#[test]
fn recursive_wildcard_binds_only_direct_outer_references_with_original_alias_width() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute(
            "CREATE TABLE graph0(f int, t int, label text);
             INSERT INTO graph0 VALUES (9, 10, 'public table');
             CREATE TEMP TABLE graph0(f int, t int, label text);
             INSERT INTO graph0 VALUES (1, 2, 'arc 1 -> 2'), (1, 3, 'arc 1 -> 3'),
                 (2, 3, 'arc 2 -> 3'), (1, 4, 'arc 1 -> 4'), (4, 5, 'arc 4 -> 5');",
        )
        .unwrap();

    // The original with.sql graph reads the temporary table in both arms.
    let result = session.execute(RECURSIVE_GRAPH).unwrap();
    assert_eq!(result.columns, ["f", "t", "label", "seq"]);
    assert_eq!(result.column_types[3].as_deref(), Some("record[]"));
    let text = session
        .execute(&recursive_graph_path_text(RECURSIVE_GRAPH, "seq"))
        .unwrap();
    assert_eq!(
        text.rows
            .iter()
            .map(|row| row[0].to_cell())
            .collect::<Vec<_>>(),
        [
            r#"{"(1,2)"}"#,
            r#"{"(1,2)","(2,3)"}"#,
            r#"{"(1,3)"}"#,
            r#"{"(1,4)"}"#,
            r#"{"(1,4)","(4,5)"}"#,
            r#"{"(2,3)"}"#,
            r#"{"(4,5)"}"#,
        ]
    );

    let with_outer =
        |outer: &str| RECURSIVE_GRAPH.replace("SELECT * FROM search_graph ORDER BY seq", outer);
    let aliased = session
        .execute(&with_outer(
            "SELECT s.* FROM search_graph AS s (source) ORDER BY s.seq",
        ))
        .unwrap();
    assert_eq!(aliased.columns, ["source", "t", "label", "seq"]);
    assert_eq!(aliased.rows, result.rows);

    let error = session
        .execute(&with_outer(
            "SELECT s.* FROM search_graph AS s (source, destination, name, renamed_seq)",
        ))
        .unwrap_err();
    assert_eq!(error.sqlstate(), "42P10", "{error}");
    assert!(
        error
            .to_string()
            .contains(r#"table "s" has 3 columns available but 4 columns specified"#),
        "{error}"
    );
    for outer in [
        "SELECT * FROM (SELECT s.* FROM search_graph s) AS nested",
        "SELECT s.*, (SELECT s.f) FROM search_graph s",
        "SELECT s.* FROM search_graph s WHERE EXISTS (SELECT 1)",
        "SELECT s.* FROM search_graph s ORDER BY (SELECT s.f)",
        "SELECT s.* FROM search_graph s LIMIT (SELECT 1)",
        "SELECT s.* FROM search_graph s CROSS JOIN search_graph second",
    ] {
        let error = session.execute(&with_outer(outer)).unwrap_err();
        assert_eq!(error.sqlstate(), "0A000", "{outer}: {error}");
    }
}

#[test]
fn correlated_exists_over_a_table_without_primary_key_is_not_quadratic() {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let dir = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(dir.path()).unwrap();
        cells(
            &mut db,
            "CREATE TABLE tk (unique1 int, unique2 int, thousand int)",
        );
        cells(
            &mut db,
            "INSERT INTO tk SELECT g, (g * 7) % 6000, g % 1000 FROM generate_series(0, 5999) g",
        );
        let exists = cells(
            &mut db,
            "select count(*), max(unique1) from tk a \
             where exists (select 1 from tk b where b.thousand = a.unique2)",
        );
        let not_exists = cells(
            &mut db,
            "select count(*) from tk a \
             where not exists (select 1 from tk b where b.thousand = a.unique2 and b.unique1 > 10)",
        );
        let with_second_correlation = cells(
            &mut db,
            "select count(*) from tk a \
             where exists (select 1 from tk b where b.thousand = a.unique2 and b.unique1 = a.unique1)",
        );
        sender
            .send((exists, not_exists, with_second_correlation))
            .unwrap();
    });
    let (exists, not_exists, with_second_correlation) = receiver
        .recv_timeout(Duration::from_secs(240))
        .expect("correlated EXISTS over 6000 x 6000 rows must not rescan the inner table per row");
    // Brute force: unique2 = (g*7) % 6000 is in 0..999 for exactly the g where that holds.
    let matching = (0..6000)
        .filter(|g| (g * 7) % 6000 < 1000)
        .collect::<Vec<i64>>();
    assert_eq!(
        exists,
        [[
            matching.len().to_string(),
            matching.iter().max().unwrap().to_string()
        ]]
    );
    // b.unique1 > 10 removes thousand values 0..=10 from the inner side.
    let not_matching = (0..6000)
        .filter(|g| {
            let u2 = (g * 7) % 6000;
            !(u2 < 1000 && (0..6000).any(|b: i64| b % 1000 == u2 && b > 10))
        })
        .count();
    assert_eq!(not_exists, [[not_matching.to_string()]]);
    let both = (0..6000)
        .filter(|g: &i64| (g * 7) % 6000 == g % 1000)
        .count();
    assert_eq!(with_second_correlation, [[both.to_string()]]);
}

#[test]
fn recursive_union_over_an_unhashable_type_is_refused_like_postgresql() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let error = SqlSession::new(&mut db)
        .execute(
            "WITH RECURSIVE t(n) AS (VALUES ('01'::varbit) UNION \
             SELECT n || '10'::varbit FROM t WHERE n < '100'::varbit) SELECT n FROM t",
        )
        .unwrap_err();
    assert_eq!(error.sqlstate(), "0A000");
    assert_eq!(error.to_string(), "could not implement recursive UNION");
    // Hashable types and UNION ALL are unaffected.
    assert_eq!(
        cells(
            &mut db,
            "WITH RECURSIVE t(n) AS (VALUES (1) UNION SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t"
        ),
        [["1"], ["2"], ["3"]]
    );
    assert_eq!(
        cells(
            &mut db,
            "WITH RECURSIVE t(n) AS (VALUES ('a'::text) UNION SELECT n || 'a' FROM t WHERE length(n) < 3) SELECT n FROM t"
        ),
        [["a"], ["aa"], ["aaa"]]
    );
    assert_eq!(
        cells(
            &mut db,
            "WITH RECURSIVE t(n) AS (VALUES ('01'::varbit) UNION ALL \
             SELECT n || '1'::varbit FROM t WHERE length(n) < 4) SELECT n FROM t"
        ),
        [["01"], ["011"], ["0111"]]
    );
}
