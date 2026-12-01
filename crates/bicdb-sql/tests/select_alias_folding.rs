use bicdb_core::{BicDb, DbConfig};
use bicdb_sql::{infer_query_result_columns_for_describe, SqlEngine, SqlSession, SqlValue};
use sqlparser::ast::{Ident, SelectItem, SetExpr, Statement};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

#[test]
fn postgres_select_aliases_fold_before_cache_execution_and_describe() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    let mut session = SqlSession::new(&mut db);
    session
        .execute("CREATE TABLE alias_input(n integer); INSERT INTO alias_input VALUES (5), (7)")
        .unwrap();

    let grouped = r#"SELECT count(*) AS One, max(n) "Mixed", min(n) MiN FROM alias_input"#;
    let result = session.execute(grouped).unwrap();
    assert_eq!(result.columns, ["one", "Mixed", "min"]);
    assert_eq!(
        result.rows,
        [vec![SqlValue::Int(2), SqlValue::Int(7), SqlValue::Int(5)]]
    );

    for number in [8, 9] {
        let sql = format!(
            r#"WITH q AS (SELECT {number} AS First, 2 AS "Second")
               SELECT q.FIRST AS Again, q."Second" AS "Keep" FROM q ORDER BY Again"#
        );
        let result = session.execute(&sql).unwrap();
        assert_eq!(result.columns, ["again", "Keep"]);
        assert_eq!(result.rows, [vec![SqlValue::Int(number), SqlValue::Int(2)]]);
    }

    let union = "SELECT 1 AS Leading UNION ALL SELECT 2 AS Other";
    let ast = Parser::parse_sql(&PostgreSqlDialect {}, union).unwrap();
    assert_eq!(
        session.execute_statement_ast(&ast[0]).unwrap().columns,
        ["leading"]
    );
    let mut synthetic = Parser::parse_sql(&PostgreSqlDialect {}, "SELECT 1 AS x").unwrap();
    let Statement::Query(query) = &mut synthetic[0] else {
        unreachable!()
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        unreachable!()
    };
    let SelectItem::ExprWithAlias { alias, .. } = &mut select.projection[0] else {
        unreachable!()
    };
    *alias = Ident::new("EngineLabel");
    assert_eq!(
        session
            .execute_statement_ast(&synthetic[0])
            .unwrap()
            .columns,
        ["EngineLabel"]
    );

    drop(session);
    assert_eq!(
        SqlEngine::new(&db).execute(union).unwrap().columns,
        ["leading"]
    );
    let described = infer_query_result_columns_for_describe(&db, grouped)
        .unwrap()
        .expect("statically typed aggregate projection");
    assert_eq!(
        described
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["one", "Mixed", "min"]
    );
}

#[test]
fn oracle_select_aliases_keep_the_profile_spelling() {
    use bicdb_sql::oracle::{ensure_database_profile, lower_profile_sql, ORACLE_PREVIEW_PROFILE};

    let dir = tempfile::tempdir().unwrap();
    let mut db =
        BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
    ensure_database_profile(&mut db, ORACLE_PREVIEW_PROFILE).unwrap();
    let lowered = lower_profile_sql(
        &db,
        r#"SELECT 1 AS ReportLabel, 2 AS "Mixed" FROM DUAL"#,
        ORACLE_PREVIEW_PROFILE,
    )
    .unwrap();
    assert_eq!(
        SqlSession::new(&mut db).execute(&lowered).unwrap().columns,
        ["REPORTLABEL", "Mixed"]
    );
}
