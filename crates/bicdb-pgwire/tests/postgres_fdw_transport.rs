use std::env;
use std::fs::File;
use std::io::BufReader;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::thread;

use bicdb_pgwire::postgres_fdw_transport::PgForeignRead;
use bicdb_pgwire::{AuthMethod, PgWireConfig, PgWireServer};
use rustls::RootCertStore;
use tokio_postgres::{NoTls, SimpleQueryMessage};

#[tokio::test]
#[ignore = "requires the disposable loopback PostgreSQL TLS/SCRAM fixture"]
async fn bounded_wire_scan_uses_effective_role_and_the_approved_loopback_peer() {
    let address: SocketAddr = env::var("BICDB_TEST_FDW_ADDRESS").unwrap().parse().unwrap();
    assert!(
        address.ip().is_loopback(),
        "fixture endpoint must be on loopback"
    );
    let tls_name = env::var("BICDB_TEST_FDW_TLS_NAME").unwrap();
    let ca = env::var("BICDB_TEST_FDW_CA").unwrap();
    let database = env::var("BICDB_TEST_FDW_DATABASE").unwrap();
    let user = env::var("BICDB_TEST_FDW_USER").unwrap();
    let password = env::var("BICDB_TEST_FDW_PASSWORD").unwrap();
    let mut roots = RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut BufReader::new(File::open(ca).unwrap())) {
        roots.add(cert.unwrap()).unwrap();
    }
    let endpoint = Arc::new(PgForeignRead::new(address, tls_name.clone(), roots).unwrap());
    let root = tempfile::tempdir().unwrap();
    bicdb_pgwire::create_user(root.path(), "bicdb", "disposable-local-login").unwrap();
    let server = PgWireServer::open_with_postgres_fdw(
        root.path(),
        PgWireConfig {
            require_auth: true,
            auth_method: AuthMethod::ScramSha256,
            ..PgWireConfig::default()
        },
        endpoint,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let serving = server.clone();
    let task = thread::spawn(move || bicdb_pgwire::serve_existing_listener(serving, listener));
    let mut config = tokio_postgres::Config::new();
    config
        .host("127.0.0.1")
        .port(port)
        .dbname("bicdb")
        .user("bicdb")
        .password("disposable-local-login");
    let (client, connection) = config.connect(NoTls).await.unwrap();
    let connection_task = tokio::spawn(connection);
    let literal = |s: &str| format!("'{}'", s.replace("'", "''"));

    client
        .batch_execute("CREATE EXTENSION postgres_fdw")
        .await
        .unwrap();
    client.batch_execute(&format!(
        "CREATE SERVER peer FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host {}, port '{}', dbname {}, sslmode 'verify-full')",
        literal(&tls_name), address.port(), literal(&database),
    )).await.unwrap();
    client
        .batch_execute("CREATE ROLE fdw_reader")
        .await
        .unwrap();
    client.batch_execute("GRANT USAGE ON FOREIGN SERVER peer TO fdw_reader; GRANT CREATE, USAGE ON SCHEMA public TO fdw_reader").await.unwrap();
    assert!(
        client
            .batch_execute(&format!(
                "CREATE USER MAPPING FOR PUBLIC SERVER peer OPTIONS (user {}, password {})",
                literal(&user),
                literal(&password),
            ))
            .await
            .is_ok(),
        "public fixture mapping could not be created"
    );
    client.batch_execute("SET ROLE fdw_reader").await.unwrap();
    client.batch_execute(
        r#"CREATE FOREIGN TABLE public.remote_rows ("Quoted""id" int, label text, active bool, negative_zero float8)
           SERVER peer OPTIONS (schema_name 'Foreign fixture', table_name 'Rows')"#,
    ).await.unwrap();
    let sql = "SELECT * FROM public.remote_rows";
    let read = |messages: Vec<SimpleQueryMessage>| {
        let mut rows: Vec<_> = messages
            .into_iter()
            .filter_map(|msg| match msg {
                SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|index| row.get(index).map(str::to_owned))
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            })
            .collect();
        rows.sort();
        rows
    };
    let rows = read(client.simple_query(sql).await.unwrap());
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert_eq!(rows[0][1].as_deref(), Some("é"));
    assert_eq!(rows[0][2].as_deref(), Some("t"));
    assert_eq!(
        rows[0][3]
            .as_deref()
            .unwrap()
            .parse::<f64>()
            .unwrap()
            .to_bits(),
        (-0.0f64).to_bits()
    );
    assert_eq!(
        rows[1],
        vec![Some("2".into()), None, Some("f".into()), None]
    );

    client.batch_execute(&format!(
        "CREATE USER MAPPING FOR CURRENT_USER SERVER peer OPTIONS (user {}, password 'invalid-exact-fixture-password')",
        literal(&user),
    )).await.unwrap();
    let refusal = client.simple_query(sql).await.unwrap_err();
    let message = refusal.as_db_error().unwrap().message();
    assert!(message.contains("connection or authentication failed"));
    assert!(!message.contains("invalid-exact-fixture-password"));
    assert!(
        client
            .batch_execute(&format!(
                "ALTER USER MAPPING FOR CURRENT_USER SERVER peer OPTIONS (SET password {})",
                literal(&password),
            ))
            .await
            .is_ok(),
        "effective role fixture mapping could not be changed"
    );
    assert_eq!(read(client.simple_query(sql).await.unwrap()).len(), 2);
    assert!(client.query(sql, &[]).await.is_err());
    assert!(client
        .simple_query("SELECT * FROM public.remote_rows WHERE FALSE")
        .await
        .is_err());
    client.batch_execute("BEGIN").await.unwrap();
    assert!(client.simple_query(sql).await.is_err());
    client.batch_execute("ROLLBACK").await.unwrap();

    for (name, target, pg_type, expected) in [
        ("oversized", "Oversized", "text", "result size limit"),
        ("too_many", "Too many rows", "text", "result size limit"),
        (
            "wrong_type",
            "Wrong type",
            "bigint",
            "unexpected column types",
        ),
    ] {
        client.batch_execute(&format!(
            "CREATE FOREIGN TABLE public.{name} (label {pg_type}) SERVER peer OPTIONS (schema_name 'Foreign fixture', table_name {})",
            literal(target),
        )).await.unwrap();
        let error = client
            .simple_query(&format!("SELECT * FROM public.{name}"))
            .await
            .unwrap_err();
        assert!(error.as_db_error().unwrap().message().contains(expected));
    }
    client.batch_execute(
        "CREATE FOREIGN TABLE public.slow_remote (label text) SERVER peer OPTIONS (schema_name 'Foreign fixture', table_name 'Slow')",
    ).await.unwrap();
    client
        .batch_execute("SET statement_timeout = '100ms'")
        .await
        .unwrap();
    let timeout = client
        .simple_query("SELECT * FROM public.slow_remote")
        .await
        .unwrap_err();
    assert_eq!(timeout.code().unwrap().code(), "57014");
    client
        .batch_execute("RESET statement_timeout; RESET ROLE; CREATE ROLE fdw_unprivileged")
        .await
        .unwrap();
    client
        .batch_execute("SET ROLE fdw_unprivileged")
        .await
        .unwrap();
    let unauthorized = client.simple_query(sql).await.unwrap_err();
    assert_eq!(unauthorized.code().unwrap().code(), "42501");

    drop(client);
    connection_task.abort();
    server.request_shutdown();
    task.join().unwrap().unwrap();
}
