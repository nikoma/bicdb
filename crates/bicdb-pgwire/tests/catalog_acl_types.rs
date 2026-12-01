//! Catalog ACLs must describe and render their actual PostgreSQL array type.
use bicdb_core::{BicDb, DbConfig, StorageMode};
use bicdb_pgwire::{PgWireConfig, PgWireServer};
use futures_util::FutureExt;
use parking_lot::RwLock;
use std::{net::TcpListener, panic::AssertUnwindSafe, sync::Arc, thread, time::Duration};
use tokio_postgres::{NoTls, SimpleQueryMessage};

fn rows(messages: Vec<SimpleQueryMessage>) -> Vec<Vec<Option<String>>> {
    messages
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|index| row.get(index).map(str::to_string))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_catalog_acl_describe_and_text_output_preserve_oid_and_permissions() {
    for mode in [StorageMode::EmbeddedMemory, StorageMode::ServerPaged] {
        for profile in ["postgres", "oracle-preview-v1"] {
            let root = tempfile::tempdir().unwrap();
            let mut db = BicDb::open_with_config(
                root.path(),
                DbConfig::default()
                    .with_fsync(true)
                    .with_storage_mode(mode.clone()),
            )
            .unwrap();
            bicdb_sql::oracle::ensure_database_profile(&mut db, profile).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let server = PgWireServer::open_with_shared(
                root.path(),
                PgWireConfig {
                    sql_profile: profile.into(),
                    fsync: true,
                    automatic_paged_checkpoint: false,
                    ..Default::default()
                },
                Arc::new(RwLock::new(db)),
            )
            .unwrap();
            let serving = Arc::clone(&server);
            let service =
                thread::spawn(move || bicdb_pgwire::serve_existing_listener(serving, listener));
            let (client, connection) = tokio_postgres::Config::new()
                .host("127.0.0.1")
                .port(address.port())
                .user("bicdb")
                .dbname("bicdb")
                .options(&format!("-c bicdb.sql_profile={profile}"))
                .connect_timeout(Duration::from_secs(10))
                .connect(NoTls)
                .await
                .unwrap();
            let connection = tokio::spawn(connection);
            let outcome = AssertUnwindSafe(async {
                tokio::time::timeout(Duration::from_secs(20), async {
                    // Oracle preview preserves PostgreSQL owner administration
                    // only at its existing single-command management boundary.
                    client.simple_query("CREATE ROLE acl_reader").await.unwrap();
                    client.simple_query("CREATE TABLE acl_items(id INT PRIMARY KEY,relacl TEXT); GRANT SELECT ON acl_items TO acl_reader").await.unwrap();
                    // Catalog transport does not advertise unimplemented ACL
                    // user-value storage or substitute string equality for it.
                    for ddl in ["CREATE TABLE acl_scalar_storage(value aclitem)", "CREATE TABLE acl_array_storage(value aclitem[])"] {
                        let error = client.simple_query(ddl).await.unwrap_err();
                        assert_eq!(error.as_db_error().unwrap().code().code(), "0A000");
                    }
                    // Table grants and column grants are distinct. A column
                    // grant that is revoked again leaves attacl null.
                    client.simple_query("GRANT SELECT(id) ON acl_items TO acl_reader").await.unwrap();
                    client.simple_query("REVOKE SELECT(id) ON acl_items FROM acl_reader").await.unwrap();
                    for (query, has_explicit_acl) in [
                        ("SELECT relacl FROM pg_catalog.pg_class WHERE relname IN ('acl_items','ACL_ITEMS')", true),
                        ("SELECT attacl FROM pg_catalog.pg_attribute WHERE attname IN ('id','ID') AND attrelid IN (SELECT oid FROM pg_catalog.pg_class WHERE relname IN ('acl_items','ACL_ITEMS'))", false),
                    ] {
                        let prepared = client.prepare(query).await.unwrap();
                        assert_eq!(prepared.columns()[0].type_().oid(), 1034, "{mode} {profile}: {query}");
                        let values = rows(client.simple_query(query).await.unwrap());
                        assert_eq!(values.len(), 1, "{mode} {profile}: {values:?}");
                        if has_explicit_acl {
                            let acl = values[0][0].as_deref().unwrap();
                            assert!(acl.starts_with('{') && acl.ends_with('}'), "{acl}");
                            assert!(acl.to_ascii_lowercase().contains("acl_reader=r/"), "{acl}");
                        } else {
                            assert_eq!(values[0][0], None);
                        }
                    }
                    if profile == "postgres" {
                        let ddl = "ALTER DEFAULT PRIVILEGES IN SCHEMA public FOR ROLE CURRENT_USER GRANT SELECT ON TABLES TO acl_reader";
                        let prepared = client.prepare(ddl).await.unwrap();
                        assert!(prepared.params().is_empty());
                        assert!(prepared.columns().is_empty());
                        assert_eq!(
                            rows(client.simple_query("SELECT count(*) FROM pg_catalog.pg_default_acl").await.unwrap()),
                            vec![vec![Some("0".into())]]
                        );
                        client.execute(&prepared, &[]).await.unwrap();
                        assert_eq!(
                            rows(client.simple_query("SELECT count(*) FROM pg_catalog.pg_default_acl").await.unwrap()),
                            vec![vec![Some("1".into())]]
                        );
                    }
                    // Null and empty catalogs still need the declared array OID.
                    for (catalog, column) in [
                        ("pg_class", "relacl"), ("pg_attribute", "attacl"),
                        ("pg_type", "typacl"), ("pg_namespace", "nspacl"),
                        ("pg_proc", "proacl"), ("pg_database", "datacl"),
                        ("pg_tablespace", "spcacl"), ("pg_language", "lanacl"),
                        ("pg_foreign_data_wrapper", "fdwacl"), ("pg_foreign_server", "srvacl"),
                        ("pg_default_acl", "defaclacl"), ("pg_largeobject_metadata", "lomacl"),
                    ] {
                        let query = format!("SELECT {column} AS permission_array FROM pg_catalog.{catalog} WHERE 1=0");
                        let prepared = client.prepare(&query).await.unwrap();
                        assert_eq!(prepared.columns()[0].type_().oid(), 1034, "{mode} {profile}: {query}");
                    }
                    // An empty definition catalog still describes SELECT *.
                    for (catalog, count, name, oid) in [
                        ("pg_enum", 4, "enumlabel", 19),
                        ("pg_trigger", 19, "tgargs", 17),
                    ] {
                        let query = format!("SELECT * FROM pg_catalog.{catalog} WHERE 1=0");
                        let prepared = client.prepare(&query).await.unwrap();
                        assert_eq!(prepared.columns().len(), count, "{mode} {profile}: {query}");
                        assert_eq!(prepared.columns().iter().find(|c| c.name()==name).unwrap().type_().oid(), oid);
                        assert_eq!(rows(client.simple_query(&query).await.unwrap()), Vec::<Vec<Option<String>>>::new());
                    }
                    let user_column = client.prepare("SELECT relacl FROM acl_items WHERE 1=0").await.unwrap();
                    assert_eq!(user_column.columns()[0].type_().oid(), 25);
                    let mixed_casts = client.prepare("SELECT id,NULL::aclitem AS scalar_acl,NULL::aclitem[] AS array_acl FROM acl_items LIMIT 0").await.unwrap();
                    assert_eq!(mixed_casts.columns().iter().map(|column| column.type_().oid()).collect::<Vec<_>>(), vec![23,1033,1034], "{mode} {profile}: table projection must preserve cast types even without rows");
                    let unavailable_codecs = rows(client.simple_query("SELECT typreceive,typsend FROM pg_catalog.pg_type WHERE oid=1033").await.unwrap());
                    assert_eq!(unavailable_codecs, vec![vec![Some("-".into()), Some("-".into())]]);
                    let metadata = rows(client.simple_query("SELECT typname,typlen,typalign,typreceive::oid,typsend::oid,typarray FROM pg_catalog.pg_type WHERE oid=1033").await.unwrap());
                    assert_eq!(metadata, vec![vec![Some("aclitem".into()),Some("16".into()),Some("d".into()),Some("0".into()),Some("0".into()),Some("1034".into())]]);
                    let error = client.query("SELECT relacl FROM pg_catalog.pg_class WHERE relname IN ('acl_items','ACL_ITEMS')", &[]).await.unwrap_err();
                    assert_eq!(error.as_db_error().unwrap().code().code(), "42883");
                    assert_eq!(rows(client.simple_query("SELECT 1").await.unwrap()), vec![vec![Some("1".into())]]);
                    client.simple_query("BEGIN").await.unwrap();
                    client.simple_query("INSERT INTO acl_items(id) VALUES(1)").await.unwrap();
                    let transactional = client.query("SELECT relacl FROM pg_catalog.pg_class WHERE relname IN ('acl_items','ACL_ITEMS')", &[]).await.unwrap_err();
                    assert_eq!(transactional.as_db_error().unwrap().code().code(), "42883");
                    // Output encoding runs after SQL execution. There is no
                    // SQL statement-rollback receipt, so neither profile may
                    // report recovery while pending writes remain in doubt.
                    let failed = client.simple_query("SELECT 1").await.unwrap_err();
                    assert_eq!(failed.as_db_error().unwrap().code().code(), "25P02");
                    client.simple_query("ROLLBACK").await.unwrap();
                    assert_eq!(rows(client.simple_query("SELECT 1").await.unwrap()), vec![vec![Some("1".into())]]);
                    assert_eq!(rows(client.simple_query("SELECT count(*) FROM acl_items WHERE id=1").await.unwrap()), vec![vec![Some("0".into())]]);
                }).await.expect("catalog metadata query exceeded its focused test bound");
            }).catch_unwind().await;
            drop(client);
            let _ = connection.await;
            server.request_shutdown();
            service.join().unwrap().unwrap();
            if let Err(panic) = outcome {
                std::panic::resume_unwind(panic);
            }
        }
    }
}
