use bicdb_core::BicDb;
use bicdb_sql::{infer_query_result_columns_for_describe, SqlSession, SqlValue};

#[test]
fn jsonb_each_target_list_emits_typed_records_in_jsonb_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    for (sql, expected, value_type) in [
        (
            r#"SELECT jsonb_each('{"f1":[1,2,3],"f2":{"f3":1},"f4":null}')"#,
            vec![r#"(f1,"[1, 2, 3]")"#, r#"(f2,"{""f3"": 1}")"#, "(f4,null)"],
            "jsonb",
        ),
        (
            r#"SELECT jsonb_each_text('{"f1":[1,2,3],"f2":{"f3":1},"f4":null,"f5":"null"}')"#,
            vec![
                r#"(f1,"[1, 2, 3]")"#,
                r#"(f2,"{""f3"": 1}")"#,
                "(f4,)",
                "(f5,null)",
            ],
            "text",
        ),
        (
            r#"SELECT pg_catalog.jsonb_each('{"zz":0,"a":null,"z":"null","ä":"ü","b":{}}'::jsonb) AS q"#,
            vec![
                "(a,null)",
                "(b,{})",
                r#"(z,"""null""")"#,
                "(zz,0)",
                r#"(ä,"""ü""")"#,
            ],
            "jsonb",
        ),
    ] {
        let result = session.execute(sql).unwrap();
        assert_eq!(result.column_types, [Some(String::from("record"))]);
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row[0].to_cell())
                .collect::<Vec<_>>(),
            expected,
        );
        for row in result.rows {
            let SqlValue::Composite(record) = &row[0] else {
                panic!("target list SRF must return an actual SQL composite");
            };
            assert_eq!(record.fields[0].name, "key");
            assert_eq!(record.fields[0].pg_type, "text");
            assert_eq!(record.fields[1].name, "value");
            assert_eq!(record.fields[1].pg_type, value_type);
        }
    }
    for sql in [
        "SELECT jsonb_each(NULL::jsonb)",
        "SELECT jsonb_each_text('{}')",
    ] {
        assert!(session.execute(sql).unwrap().rows.is_empty());
    }
    for (sql, state) in [
        (r#"SELECT (jsonb_each('{}'))."Key""#, "42703"),
        ("SELECT jsonb_each('[]')", "22023"),
        ("SELECT jsonb_each_text('null')", "22023"),
        ("SELECT jsonb_each('not json')", "22P02"),
        ("SELECT jsonb_each('{}'::text)", "42883"),
    ] {
        assert_eq!(session.execute(sql).unwrap_err().sqlstate(), state);
    }
}

#[test]
fn jsonb_each_target_list_zips_record_sets_and_preserves_field_types() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let fields = r#"SELECT (pg_catalog.jsonb_each('{"a":1}')).key,
                          (jsonb_each('{"a":1}')).value,
                          (jsonb_each_text('{"a":null}')).value"#;
    let described = infer_query_result_columns_for_describe(&db, fields)
        .unwrap()
        .unwrap();
    assert_eq!(
        described
            .iter()
            .map(|(name, kind)| (name.as_str(), kind.as_deref()))
            .collect::<Vec<_>>(),
        [
            ("key", Some("text")),
            ("value", Some("jsonb")),
            ("value", Some("text"))
        ],
    );
    let mut session = SqlSession::new(&mut db);
    let result = session.execute(fields).unwrap();
    assert_eq!(
        result
            .column_types
            .iter()
            .map(Option::as_deref)
            .collect::<Vec<_>>(),
        [Some("text"), Some("jsonb"), Some("text")],
    );
    assert_eq!(result.rows[0][0], SqlValue::String("a".into()));
    assert!(matches!(&result.rows[0][1], SqlValue::Json(number) if number.as_i64() == Some(1)));
    assert_eq!(result.rows[0][2], SqlValue::Null);

    let result = session
        .execute(
            r#"SELECT jsonb_each('{"x":null}'), jsonb_each_text('{"aa":"abc","b":null}'),
                      generate_series(1, 3)"#,
        )
        .unwrap();
    assert_eq!(result.rows.len(), 3);
    assert_eq!(result.rows[0][0].to_cell(), "(x,null)");
    assert_eq!(result.rows[0][1].to_cell(), "(b,)");
    assert_eq!(result.rows[1][0], SqlValue::Null);
    assert_eq!(result.rows[1][1].to_cell(), "(aa,abc)");
    assert_eq!(
        result.rows[2],
        [SqlValue::Null, SqlValue::Null, SqlValue::Int(3)]
    );

    let result = session
        .execute(
            r#"SELECT id, jsonb_each_text(doc)
               FROM (VALUES (1,'{"n":null,"m":3}'::jsonb), (2,NULL::jsonb)) x(id,doc)"#,
        )
        .unwrap();
    assert_eq!(result.column_types[1].as_deref(), Some("record"));
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| (row[0].to_cell(), row[1].to_cell()))
            .collect::<Vec<_>>(),
        [
            ("1".to_owned(), "(m,3)".to_owned()),
            ("1".to_owned(), "(n,)".to_owned())
        ],
    );
}
