use bicdb_core::BicDb;
use bicdb_sql::{PgJsonText, SqlSession, SqlValue};
use serde_json::json;

#[test]
fn whole_derived_rows_convert_inside_ordered_json_aggregates() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);

    session
        .execute(
            r#"CREATE TABLE items (
                   id bigint PRIMARY KEY,
                   name text NOT NULL,
                   payload jsonb,
                   sort_order bigint NOT NULL
               )"#,
        )
        .unwrap();
    session
        .execute(
            r#"INSERT INTO items (id, name, payload, sort_order) VALUES
                   (1, 'first', '{"nested":true}'::jsonb, 20),
                   (2, 'second', NULL, 10)"#,
        )
        .unwrap();

    let result = session
        .execute(
            r#"SELECT
                   json_agg(row_to_json(rows) ORDER BY rows.sort_order) AS json_rows,
                   jsonb_agg(to_jsonb(rows) - 'sort_order' ORDER BY rows.sort_order DESC)
                       AS jsonb_rows
               FROM (
                   SELECT id, name, payload, sort_order
                   FROM items
                   ORDER BY sort_order
               ) rows"#,
        )
        .unwrap();

    assert_eq!(
        result.rows[0][0].to_cell(),
        r#"[{"id":2,"name":"second","payload":null,"sort_order":10}, {"id":1,"name":"first","payload":{"nested": true},"sort_order":20}]"#
    );
    assert_eq!(
        result.rows[0][1],
        SqlValue::json(json!([
            {"id": 1, "name": "first", "payload": {"nested": true}},
            {"id": 2, "name": "second", "payload": null}
        ]))
    );
    assert_eq!(
        result.column_types,
        vec![Some("json".to_string()), Some("jsonb".to_string())]
    );
}

#[test]
fn whole_row_conversion_does_not_change_scalar_to_jsonb() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);

    session
        .execute("CREATE TABLE items (id bigint PRIMARY KEY, name text NOT NULL)")
        .unwrap();
    session
        .execute("INSERT INTO items (id, name) VALUES (1, 'plain text')")
        .unwrap();

    let result = session
        .execute(
            r#"SELECT row_to_json(item_row), to_jsonb(item_row), to_jsonb(item_row.name)
               FROM (SELECT id, name FROM items) item_row"#,
        )
        .unwrap();

    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::JsonText(
                PgJsonText::parse(r#"{"id":1,"name":"plain text"}"#.to_string()).unwrap()
            ),
            SqlValue::json(json!({"id": 1, "name": "plain text"})),
            SqlValue::json(json!("plain text")),
        ]]
    );
    assert_eq!(
        result.column_types,
        vec![
            Some("json".to_string()),
            Some("jsonb".to_string()),
            Some("jsonb".to_string()),
        ]
    );

    let base_row = session
        .execute(
            "SELECT row_to_json(item), row_to_json(item, true),
                    row_to_json(item, NULL), to_json(item), to_jsonb(item.name)
             FROM items item",
        )
        .unwrap();
    assert_eq!(
        base_row.rows[0][0].to_cell(),
        r#"{"id":1,"name":"plain text"}"#
    );
    assert_eq!(
        base_row.rows[0][1].to_cell(),
        "{\"id\":1,\n \"name\":\"plain text\"}"
    );
    assert!(matches!(base_row.rows[0][2], SqlValue::Null));
    assert_eq!(base_row.rows[0][3].to_cell(), base_row.rows[0][0].to_cell());
    assert_eq!(base_row.rows[0][4], SqlValue::json(json!("plain text")));
    assert_eq!(
        base_row.column_types,
        vec![
            Some("json".to_string()),
            Some("json".to_string()),
            Some("json".to_string()),
            Some("json".to_string()),
            Some("jsonb".to_string()),
        ]
    );
}

#[test]
fn jsonb_agg_converts_record_arrays_in_derived_whole_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);

    let result = session
        .execute(
            r#"SELECT jsonb_agg(q)
                 FROM (SELECT $$a$$ || x AS b, y AS c,
                              ARRAY[ROW(x.*, ARRAY[1,2,3]),
                                    ROW(y.*, ARRAY[4,5,6])] AS z
                         FROM generate_series(1,2) x,
                              generate_series(4,5) y) q"#,
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![SqlValue::json(json!([
            {"b": "a1", "c": 4, "z": [{"f1": 1, "f2": [1,2,3]}, {"f1": 4, "f2": [4,5,6]}]},
            {"b": "a1", "c": 5, "z": [{"f1": 1, "f2": [1,2,3]}, {"f1": 5, "f2": [4,5,6]}]},
            {"b": "a2", "c": 4, "z": [{"f1": 2, "f2": [1,2,3]}, {"f1": 4, "f2": [4,5,6]}]},
            {"b": "a2", "c": 5, "z": [{"f1": 2, "f2": [1,2,3]}, {"f1": 5, "f2": [4,5,6]}]}
        ]))]]
    );
}

#[test]
fn jsonb_agg_does_not_interpret_user_json_with_record_carrier_keys() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(dir.path()).unwrap();
    let mut session = SqlSession::new(&mut db);
    let document = json!({
        "$bicdb_composite": {
            "type_oid": null,
            "type_name": "record",
            "fields": [{"name": "boom", "pg_type": "int4", "value": 7}]
        }
    });

    let result = session
        .execute(&format!(
            "WITH shadow AS (SELECT '{document}'::jsonb AS doc)
             SELECT jsonb_agg(q), jsonb_agg(doc)
             FROM (SELECT doc, ARRAY[ROW(doc, ARRAY[ROW(5)]), NULL::record] AS z FROM shadow) q"
        ))
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::json(json!([{
                "doc": document,
                "z": [{"f1": document, "f2": [{"f1": 5}]}, null]
            }])),
            SqlValue::json(json!([document])),
        ]]
    );

    let result = session
        .execute(&format!(
            "SELECT jsonb_agg(q)
             FROM (SELECT ROW('{document}'::jsonb) AS q, ARRAY[ROW(5)] AS f1) q"
        ))
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![SqlValue::json(json!([{"f1": document}]))]]
    );

    let result = session
        .execute(
            r#"SELECT json_agg(j) FROM (VALUES (' { "$bicdb_composite": {"k": 1, "k": 2} } '::json)) v(j)"#,
        )
        .unwrap();
    assert_eq!(
        result.rows[0][0].to_cell(),
        r#"[ { "$bicdb_composite": {"k": 1, "k": 2} } ]"#
    );
}
