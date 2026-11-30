use bicdb_core::{BicDb, DbConfig, StorageMode};
use bicdb_sql::{SqlSession, SqlValue};

fn repeat_columns<T: Clone>(columns: &[T], count: usize) -> Vec<T> {
    columns
        .iter()
        .cloned()
        .cycle()
        .take(columns.len() * count)
        .collect()
}

#[test]
fn update_returning_row_images_uses_changed_rows_and_target_metadata() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        let dir = tempfile::tempdir().unwrap();
        let mut db =
            BicDb::open_with_config(dir.path(), DbConfig::default().with_storage_mode(mode))
                .unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute(
                "CREATE TABLE returning_images (id int PRIMARY KEY, n int, note varchar(12));
                 INSERT INTO returning_images VALUES (1,NULL,'x'),(2,20,NULL)",
            )
            .unwrap();
        let result = session
            .execute(
                "UPDATE returning_images AS t SET n = coalesce(t.n,0)+5
                 RETURNING OLD.*, NEW.*, t.*, *",
            )
            .unwrap();
        let metadata = session
            .execute("SELECT * FROM returning_images LIMIT 0")
            .unwrap()
            .column_metadata;
        assert_eq!(result.columns, ["id", "n", "note"].repeat(4));
        assert_eq!(
            result.column_types,
            repeat_columns(
                &[
                    Some(String::from("int4")),
                    Some(String::from("int4")),
                    Some(String::from("varchar"))
                ],
                4,
            ),
        );
        assert_eq!(result.column_metadata, repeat_columns(&metadata, 4));
        assert!(result.column_metadata[0].table_oid > 0);
        assert_eq!(result.column_metadata[2].type_modifier, 16);
        assert_eq!(result.command_tag.as_deref(), Some("UPDATE 2"));
        let first_before = vec![
            SqlValue::Int(1),
            SqlValue::Null,
            SqlValue::String("x".into()),
        ];
        let first_after = vec![
            SqlValue::Int(1),
            SqlValue::Int(5),
            SqlValue::String("x".into()),
        ];
        let second_before = vec![SqlValue::Int(2), SqlValue::Int(20), SqlValue::Null];
        let second_after = vec![SqlValue::Int(2), SqlValue::Int(25), SqlValue::Null];
        assert!(result
            .rows
            .contains(&[first_before, repeat_columns(&first_after, 3)].concat()));
        assert!(result
            .rows
            .contains(&[second_before, repeat_columns(&second_after, 3)].concat()));

        let shadowed = session
            .execute(
                "UPDATE returning_images AS old SET n = n+5 WHERE id=1
                 RETURNING OLD.*, NEW.*",
            )
            .unwrap();
        let after = [
            SqlValue::Int(1),
            SqlValue::Int(10),
            SqlValue::String("x".into()),
        ];
        assert_eq!(shadowed.rows, [repeat_columns(&after, 2)]);
        let quoted = session
            .execute(
                "UPDATE returning_images AS \"OLD\" SET n = n+5 WHERE id=1
                 RETURNING old.*, \"OLD\".*, new.*",
            )
            .unwrap();
        let latest = [
            SqlValue::Int(1),
            SqlValue::Int(15),
            SqlValue::String("x".into()),
        ];
        assert_eq!(
            quoted.rows,
            [[after.to_vec(), repeat_columns(&latest, 2)].concat()]
        );

        let empty = session
            .execute("UPDATE returning_images SET n = n+5 WHERE id = -1 RETURNING old.*, new.*")
            .unwrap();
        assert!(empty.rows.is_empty());
        assert_eq!(empty.command_tag.as_deref(), Some("UPDATE 0"));
        assert_eq!(empty.column_metadata, repeat_columns(&metadata, 2));

        session
            .execute(
                "CREATE ROLE row_image_writer;
                 GRANT UPDATE (n), SELECT (id,n) ON returning_images TO row_image_writer;
                 SET ROLE row_image_writer",
            )
            .unwrap();
        assert_eq!(
            session
                .execute("UPDATE returning_images SET n = n+5 WHERE id=1 RETURNING old.*, new.*")
                .unwrap_err()
                .sqlstate(),
            "42501",
        );
        let ordinary = session
            .execute("UPDATE returning_images SET n = n+5 WHERE id=1 RETURNING n")
            .unwrap();
        assert_eq!(ordinary.rows, [[SqlValue::Int(20)]]);
    }
}
