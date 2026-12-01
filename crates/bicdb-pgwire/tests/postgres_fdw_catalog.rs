use bicdb_pgwire::{PgWireConfig, PgWireServer};
use std::{net::TcpListener, thread};
use tokio_postgres::{NoTls, SimpleQueryMessage};

const ORIGINAL_PROBE: &str =
    "CREATE EXTENSION IF NOT EXISTS postgres_fdw; CREATE SERVER fs FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'x')";

fn assert_single_value(messages: &[SimpleQueryMessage], expected: &str) {
    let values = messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row.get(0)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [Some(expected)]);
}

#[tokio::test]
async fn postgres_fdw_original_catalog_probe_is_one_local_transaction() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = PgWireServer::open(root.path(), PgWireConfig::default()).unwrap();
    let serving = server.clone();
    let task = thread::spawn(move || bicdb_pgwire::serve_existing_listener(serving, listener));
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=bicdb dbname=bicdb",
            address.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    let connection_task = tokio::spawn(connection);

    let failing = format!(
        "{ORIGINAL_PROBE}; CREATE SERVER fs FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'x')"
    );
    let error = client.simple_query(&failing).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42710");
    for sql in [
        "SELECT count(*) FROM pg_extension WHERE extname='postgres_fdw'",
        "SELECT count(*) FROM pg_foreign_data_wrapper WHERE fdwname='postgres_fdw'",
        "SELECT count(*) FROM pg_foreign_server WHERE srvname='fs'",
    ] {
        let rows = client.simple_query(sql).await.unwrap();
        assert_single_value(&rows, "0");
    }
    let results = client.simple_query(ORIGINAL_PROBE).await.unwrap();
    assert_eq!(
        results
            .iter()
            .filter(|msg| matches!(msg, SimpleQueryMessage::CommandComplete(_)))
            .count(),
        2,
    );
    let rows = client.simple_query(
        "SELECT srvname FROM pg_foreign_server s JOIN pg_foreign_data_wrapper w ON s.srvfdw=w.oid
         WHERE w.fdwname='postgres_fdw'",
    ).await.unwrap();
    assert_single_value(&rows, "fs");
    drop(client);
    connection_task.abort();
    server.request_shutdown();
    task.join().unwrap().unwrap();
}
