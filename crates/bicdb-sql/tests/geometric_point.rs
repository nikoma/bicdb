mod geometric_support;
use geometric_support::GeometryDisplay;

use bicdb_core::BicDb;
use bicdb_sql::{SqlSession, SqlValue};

#[test]
fn postgres_point_is_planar_typed_and_durable() {
    let root = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(root.path()).unwrap();
    {
        let mut session = SqlSession::new(&mut db);
        session
            .execute("CREATE TABLE point_values (id text PRIMARY KEY, location point NOT NULL)")
            .unwrap();
        session
            .execute(
                "INSERT INTO point_values VALUES
                    ('parenthesized', '(1.5,-2)'),
                    ('bare', '1,2'),
                    ('unbounded', point(1000, -1000)),
                    ('special', '(NaN,Infinity)'),
                    ('hex', '(0x1p2,-0)')",
            )
            .unwrap();

        assert_eq!(
            session
                .execute("SELECT pg_typeof(point(1, 2)), point(1, 2)")
                .unwrap()
                .rows
                .with_geometry_display(),
            vec![vec![
                SqlValue::String("point".to_string()),
                SqlValue::String("(1,2)".to_string()),
            ]],
        );
        assert_eq!(
            session
                .execute("SELECT id, location FROM point_values ORDER BY id")
                .unwrap()
                .rows
                .with_geometry_display(),
            vec![
                vec!["bare", "(1,2)"],
                vec!["hex", "(4,-0)"],
                vec!["parenthesized", "(1.5,-2)"],
                vec!["special", "(NaN,Infinity)"],
                vec!["unbounded", "(1000,-1000)"],
            ]
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|value| SqlValue::String(value.to_string()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>(),
        );
        assert_eq!(
            session
                .execute("SELECT '(1)'::point")
                .unwrap_err()
                .sqlstate(),
            "22P02",
        );
        assert_eq!(
            session
                .execute("SELECT '(1e999,2)'::point")
                .unwrap_err()
                .sqlstate(),
            "22003",
        );
        assert!(session
            .execute("SELECT ST_Point('NaN'::float8, 1)")
            .is_err());
    }

    let stored = db.get("point_values", "unbounded").unwrap().unwrap();
    assert!(stored.geometry.is_none());
    assert_eq!(
        stored.metadata["location"]["$bicdb_typed"]["pg_type"],
        "point",
    );
    assert_eq!(
        stored.metadata["location"]["$bicdb_typed"]["value"]["type"],
        "geometric",
    );
    assert_eq!(
        stored.metadata["location"]["$bicdb_typed"]["value"]["value"]["kind"],
        "point",
    );

    db.close().unwrap();
    let mut reopened = BicDb::open(root.path()).unwrap();
    assert_eq!(
        SqlSession::new(&mut reopened)
            .execute("SELECT location FROM point_values WHERE id = 'unbounded'")
            .unwrap()
            .rows
            .with_geometry_display(),
        vec![vec![SqlValue::String("(1000,-1000)".to_string())]],
    );
}

#[test]
fn scalar_geometry_preserves_bits_in_eval_storage_and_binary_value() {
    use bicdb_sql::PgGeometric;

    let directory = tempfile::tempdir().unwrap();
    let x = 1.0000000000000002_f64;
    let mut db = BicDb::open(directory.path()).unwrap();
    {
        let mut sql = SqlSession::new(&mut db);
        sql.execute("SET extra_float_digits = 0").unwrap();
        let calculated = sql
            .execute("SELECT point(1.0000000000000002::float8, 0) <-> point(1, 0)")
            .unwrap();
        assert_eq!(calculated.rows, vec![vec![SqlValue::Float(x - 1.0)]]);
        sql.execute("CREATE TABLE precise_point (id text PRIMARY KEY, p point)")
            .unwrap();
        sql.execute("INSERT INTO precise_point VALUES ('row', '(1.0000000000000002,-0)'::point)")
            .unwrap();
    }
    let record = db.get("precise_point", "row").unwrap().unwrap();
    let envelope = &record.metadata["p"]["$bicdb_typed"];
    let value: bicdb_sql::PgCanonicalValue =
        serde_json::from_value(envelope["value"].clone()).unwrap();
    let bicdb_sql::PgCanonicalValue::Geometric(PgGeometric::Point(point)) = value else {
        panic!("missing canonical point");
    };
    assert_eq!(point.x.bits(), x.to_bits());
    assert_eq!(point.y.bits(), (-0.0_f64).to_bits());
    assert_eq!(envelope["text"], "(1,-0)");
    db.close().unwrap();

    let mut db = BicDb::open(directory.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("SET extra_float_digits = 0").unwrap();
    let result = sql
        .execute("SELECT p, p::text, p <-> point(1,0), to_json(p) FROM precise_point")
        .unwrap();
    let row = &result.rows[0];
    let SqlValue::PgGeometric(point) = &row[0] else {
        panic!("point was serialized before SQL evaluation");
    };
    let PgGeometric::Point(point) = point.as_ref() else {
        panic!("unexpected geometric type");
    };
    assert_eq!(point.x.bits(), x.to_bits());
    assert_eq!(point.y.bits(), (-0.0_f64).to_bits());
    assert_eq!(row[1], SqlValue::String("(1,-0)".into()));
    assert_eq!(row[2], SqlValue::Float(x - 1.0));
    assert_eq!(row[3].to_cell(), "\"(1,-0)\"");
    assert_eq!(serde_json::to_value(&row[0]).unwrap(), "(1,-0)");
    sql.execute("SET extra_float_digits = 1").unwrap();
    assert_eq!(
        sql.execute("SELECT p::text FROM precise_point")
            .unwrap()
            .rows,
        vec![vec![SqlValue::String("(1.0000000000000002,-0)".into())]],
    );
}

#[test]
fn geometric_send_uses_the_canonical_value_and_produces_bytea() {
    let directory = tempfile::tempdir().unwrap();
    let mut db = BicDb::open(directory.path()).unwrap();
    let mut sql = SqlSession::new(&mut db);
    sql.execute("CREATE TABLE send_points (p point)").unwrap();
    sql.execute("SET extra_float_digits = 0").unwrap();
    sql.execute("INSERT INTO send_points VALUES ('(1.0000000000000002,-0)'), (NULL)")
        .unwrap();
    let result = sql
        .execute(
            "SELECT p::text, pg_catalog.point_send(p), encode(point_send(p), 'hex')\
             FROM send_points ORDER BY p IS NULL",
        )
        .unwrap();
    assert_eq!(result.column_types[1].as_deref(), Some("bytea"));
    assert_eq!(
        result.rows,
        vec![
            vec![
                SqlValue::String("(1,-0)".into()),
                SqlValue::String("\\x3ff00000000000018000000000000000".into()),
                SqlValue::String("3ff00000000000018000000000000000".into()),
            ],
            vec![SqlValue::Null, SqlValue::Null, SqlValue::Null],
        ],
    );
    assert_eq!(
        sql.execute(
            "SELECT encode(path_send('[(1,-0),(2,3)]'::path), 'hex'),\
                    encode(poly_send('((1,-0),(2,3),(4,5))'::polygon), 'hex')",
        )
        .unwrap()
        .rows,
        vec![vec![
            SqlValue::String("00000000023ff0000000000000800000000000000040000000000000004008000000000000".into()),
            SqlValue::String("000000033ff000000000000080000000000000004000000000000000400800000000000040100000000000004014000000000000".into()),
        ]],
    );
    assert_eq!(
        sql.execute(
            "SELECT encode(line_send('{1,2,3}'::line), 'hex'),
                    encode(lseg_send('[(1,2),(3,4)]'::lseg), 'hex'),
                    encode(box_send('((3,4),(1,2))'::box), 'hex'),
                    encode(circle_send('<(1,2),3>'::circle), 'hex')",
        )
        .unwrap()
        .rows,
        vec![vec![
            SqlValue::String("3ff000000000000040000000000000004008000000000000".into()),
            SqlValue::String(
                "3ff0000000000000400000000000000040080000000000004010000000000000".into()
            ),
            SqlValue::String(
                "400800000000000040100000000000003ff00000000000004000000000000000".into()
            ),
            SqlValue::String("3ff000000000000040000000000000004008000000000000".into()),
        ]],
    );
}
