use bicdb_pgwire::{PgWireConfig, PgWireServer};
use std::{net::TcpListener, thread};
use tokio_postgres::{types::Type, NoTls};

#[tokio::test]
async fn postgres_ntile_describes_an_int4_and_binds_integer_arguments() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = PgWireServer::open(dir.path(), PgWireConfig::default()).unwrap();
    let serving = server.clone();
    let task = thread::spawn(move || bicdb_pgwire::serve_existing_listener(serving, listener));
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=bicdb dbname=bicdb"),
        NoTls,
    )
    .await
    .unwrap();
    let connection_task = tokio::spawn(async move {
        let _ = connection.await;
    });

    let sql = "SELECT ntile($1) OVER ()";
    let prepared = client.prepare(sql).await.unwrap();
    assert_eq!(prepared.params(), &[Type::INT4]);
    assert_eq!(prepared.columns()[0].type_(), &Type::INT4);
    let row = client.query_one(&prepared, &[&None::<i32>]).await.unwrap();
    assert_eq!(row.get::<_, Option<i32>>(0), None);
    let error = client.prepare_typed(sql, &[Type::INT8]).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42883");
    let error = client
        .prepare("SELECT ntile('bad') OVER () WHERE false")
        .await
        .unwrap_err();
    assert_eq!(error.code().unwrap().code(), "22P02");

    drop(client);
    connection_task.abort();
    server.request_shutdown();
    task.join().unwrap().unwrap();
}
