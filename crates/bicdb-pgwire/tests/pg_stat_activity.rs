use std::net::TcpListener;
use std::thread;

use bicdb_pgwire::{PgWireCluster, PgWireConfig};
use tokio_postgres::{Client, Config, NoTls};

#[tokio::test]
async fn activity_reports_authenticated_backends_across_databases_and_redacts_before_filtering() {
    let directory = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let cluster = PgWireCluster::open(directory.path(), "bicdb", PgWireConfig::default()).unwrap();
    let server = cluster.default_server().unwrap();
    let serving = server.clone();
    let worker = thread::spawn(move || bicdb_pgwire::serve_existing_listener(serving, listener));

    async fn connect(
        port: u16,
        user: &str,
        database: &str,
    ) -> (Client, tokio::task::JoinHandle<()>) {
        let (client, connection) = Config::new()
            .host("127.0.0.1")
            .port(port)
            .user(user)
            .dbname(database)
            .connect(NoTls)
            .await
            .unwrap();
        let task = tokio::spawn(async move { connection.await.unwrap() });
        (client, task)
    }

    let (root, root_task) = connect(port, "bicdb", "bicdb").await;
    root.batch_execute("CREATE ROLE activity_reader LOGIN")
        .await
        .unwrap();
    root.batch_execute("CREATE DATABASE activity_db")
        .await
        .unwrap();
    root.batch_execute("SET application_name = 'activity admin'")
        .await
        .unwrap();
    let (reader, reader_task) = connect(port, "activity_reader", "activity_db").await;
    reader
        .batch_execute("SET application_name = 'activity client'")
        .await
        .unwrap();

    let description = reader
        .prepare("SELECT * FROM pg_catalog.pg_stat_activity WHERE false")
        .await
        .unwrap();
    assert_eq!(
        description
            .columns()
            .iter()
            .map(|column| (column.name(), column.type_().oid()))
            .collect::<Vec<_>>(),
        [
            ("datid", 26),
            ("datname", 19),
            ("pid", 23),
            ("leader_pid", 23),
            ("usesysid", 26),
            ("usename", 19),
            ("application_name", 25),
            ("client_addr", 869),
            ("client_hostname", 25),
            ("client_port", 23),
            ("backend_start", 1184),
            ("xact_start", 1184),
            ("query_start", 1184),
            ("state_change", 1184),
            ("wait_event_type", 25),
            ("wait_event", 25),
            ("state", 25),
            ("backend_xid", 28),
            ("backend_xmin", 28),
            ("query_id", 20),
            ("query", 25),
            ("backend_type", 25),
        ],
    );
    assert!(reader.query(&description, &[]).await.unwrap().is_empty());

    let own = reader
        .query_one(
            "SELECT pid, datname, usename, application_name, backend_type, state,
                query_start IS NOT NULL AS has_started
         FROM pg_stat_activity WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .unwrap();
    let reader_pid: i32 = own.get("pid");
    assert_eq!(own.get::<_, &str>("datname"), "activity_db");
    assert_eq!(own.get::<_, &str>("usename"), "activity_reader");
    assert_eq!(own.get::<_, &str>("application_name"), "activity client");
    assert_eq!(own.get::<_, &str>("backend_type"), "client backend");
    assert_eq!(own.get::<_, &str>("state"), "active");
    assert!(own.get::<_, bool>("has_started"));
    let root_pid: i32 = root
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    assert_ne!(reader_pid, root_pid);
    let admin = root.query_one(
        "SELECT a.datname, a.datid = d.oid AS matches_database, a.client_addr IS NOT NULL AS has_peer
         FROM pg_catalog.pg_stat_activity a JOIN pg_catalog.pg_database d ON d.datname = a.datname
         WHERE a.pid = $1",
        &[&reader_pid],
    ).await.unwrap();
    assert_eq!(admin.get::<_, &str>("datname"), "activity_db");
    assert!(admin.get::<_, bool>("matches_database"));
    assert!(admin.get::<_, bool>("has_peer"));

    for (command, expected) in [
        ("BEGIN", "idle in transaction"),
        ("SELECT 1 / 0", "idle in transaction (aborted)"),
        ("ROLLBACK", "idle"),
    ] {
        let result = reader.batch_execute(command).await;
        assert_eq!(result.is_err(), command == "SELECT 1 / 0");
        if let Err(error) = result {
            assert_eq!(error.code().unwrap().code(), "22012");
        }
        let mut observed = String::new();
        for _ in 0..50 {
            observed = root
                .query_one(
                    "SELECT state FROM pg_stat_activity WHERE pid = $1",
                    &[&reader_pid],
                )
                .await
                .unwrap()
                .get(0);
            if observed == expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(observed, expected);
    }

    let inspect = reader
        .prepare(
            "SELECT application_name, query, backend_type, backend_start IS NOT NULL AS has_start
         FROM pg_stat_activity WHERE pid = $1",
        )
        .await
        .unwrap();
    let other = reader.query_one(&inspect, &[&root_pid]).await.unwrap();
    assert_eq!(other.get::<_, &str>("application_name"), "activity admin");
    assert_eq!(other.get::<_, &str>("query"), "<insufficient privilege>");
    assert_eq!(other.get::<_, Option<&str>>("backend_type"), None);
    assert!(!other.get::<_, bool>("has_start"));
    let filter = reader
        .prepare("SELECT pid FROM pg_stat_activity WHERE pid = $1 AND client_addr IS NOT NULL")
        .await
        .unwrap();
    assert!(reader
        .query(&filter, &[&root_pid])
        .await
        .unwrap()
        .is_empty());

    // The effective SQL role controls visibility even for the connection's
    // own authenticated backend row.
    root.batch_execute("SET ROLE activity_reader")
        .await
        .unwrap();
    let restricted = root
        .query_one(
            "SELECT query, backend_start IS NOT NULL AS has_start
         FROM pg_stat_activity WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        restricted.get::<_, &str>("query"),
        "<insufficient privilege>"
    );
    assert!(!restricted.get::<_, bool>("has_start"));
    root.batch_execute("RESET ROLE").await.unwrap();

    root.batch_execute("GRANT pg_read_all_stats TO activity_reader")
        .await
        .unwrap();
    let monitored = reader.query_one(&inspect, &[&root_pid]).await.unwrap();
    assert_eq!(monitored.get::<_, Option<&str>>("query"), None);
    assert_eq!(monitored.get::<_, &str>("backend_type"), "client backend");
    assert!(monitored.get::<_, bool>("has_start"));
    assert_eq!(reader.query(&filter, &[&root_pid]).await.unwrap().len(), 1);

    drop(reader);
    drop(root);
    reader_task.await.unwrap();
    root_task.await.unwrap();
    server.request_shutdown();
    worker.join().unwrap().unwrap();
}

#[tokio::test]
async fn immediate_backend_termination_closes_the_registered_transport_and_checks_roles() {
    use std::time::Duration;

    let directory = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let cluster = PgWireCluster::open(directory.path(), "bicdb", PgWireConfig::default()).unwrap();
    let server = cluster.default_server().unwrap();
    let serving = server.clone();
    let worker = thread::spawn(move || bicdb_pgwire::serve_existing_listener(serving, listener));
    let connect = |user: &'static str, database: &'static str| async move {
        let (client, connection) = Config::new()
            .host("127.0.0.1")
            .port(port)
            .user(user)
            .dbname(database)
            .connect(NoTls)
            .await
            .unwrap();
        let task = tokio::spawn(connection);
        (client, task)
    };
    let (root, root_task) = connect("bicdb", "bicdb").await;
    root.batch_execute(
        "CREATE ROLE signal_target LOGIN; CREATE ROLE signal_member LOGIN;
         CREATE ROLE signal_outsider LOGIN; CREATE ROLE signal_operator LOGIN;
         GRANT signal_target TO signal_member;
         GRANT pg_signal_backend TO signal_operator",
    )
    .await
    .unwrap();
    root.batch_execute("CREATE DATABASE signal_site")
        .await
        .unwrap();
    let (target, target_task) = connect("signal_target", "signal_site").await;
    let (child_admin, child_admin_task) = connect("bicdb", "signal_site").await;
    child_admin
        .batch_execute("CREATE TABLE termination_probe (id int); GRANT INSERT ON termination_probe TO signal_target")
        .await
        .unwrap();
    let (member, member_task) = connect("signal_member", "signal_site").await;
    let (outsider, outsider_task) = connect("signal_outsider", "signal_site").await;
    let (operator, operator_task) = connect("signal_operator", "signal_site").await;
    let pid: i32 = target
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let root_pid: i32 = child_admin
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let outsider_pid: i32 = outsider
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let signal = "SELECT pg_catalog.pg_terminate_backend($1)";
    let error = outsider.query_one(signal, &[&pid]).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42501");
    child_admin
        .batch_execute("SET ROLE signal_outsider")
        .await
        .unwrap();
    let error = child_admin.query_one(signal, &[&pid]).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42501");
    child_admin.batch_execute("RESET ROLE").await.unwrap();
    let error = operator.query_one(signal, &[&root_pid]).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42501");
    let error = root
        .query_one("SELECT pg_terminate_backend($1, -1)", &[&pid])
        .await
        .unwrap_err();
    assert_eq!(error.code().unwrap().code(), "22003");
    assert_eq!(
        error.as_db_error().unwrap().message(),
        "\"timeout\" must not be negative"
    );
    let error = root
        .query_one("SELECT pg_terminate_backend($1, 1)", &[&pid])
        .await
        .unwrap_err();
    assert_eq!(error.code().unwrap().code(), "0A000");
    assert!(!root
        .query_one(signal, &[&-1i32])
        .await
        .unwrap()
        .get::<_, bool>(0));

    let terminate = member
        .prepare("SELECT pg_terminate_backend(pid, 0) FROM pg_stat_activity WHERE pid = $1")
        .await
        .unwrap();
    assert_eq!(terminate.columns()[0].type_().oid(), 16);
    // Parse and Describe cannot cause the side effect.
    target.query_one("SELECT 1", &[]).await.unwrap();
    child_admin
        .batch_execute("SELECT pg_advisory_lock(91902)")
        .await
        .unwrap();
    let pipelined = tokio::spawn(async move {
        tokio::join!(
            target.batch_execute("SELECT pg_advisory_lock(91902)"),
            target.batch_execute("INSERT INTO termination_probe VALUES (1)")
        )
    });
    // Activity keeps the statement shape and redacts its literal lock key.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let active = root
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1
                                 AND state = 'active' AND query = 'SELECT pg_advisory_lock([REDACTED])')",
                    &[&pid],
                )
                .await
                .unwrap()
                .get::<_, bool>(0);
            if active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(member
        .query_one(&terminate, &[&pid])
        .await
        .unwrap()
        .get::<_, bool>(0));
    let (blocked, queued) = tokio::time::timeout(Duration::from_secs(5), pipelined)
        .await
        .unwrap()
        .unwrap();
    assert!(blocked.is_err() && queued.is_err());
    assert_eq!(
        child_admin
            .query_one("SELECT count(*) FROM termination_probe", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    assert!(!member
        .query_one(signal, &[&pid])
        .await
        .unwrap()
        .get::<_, bool>(0));

    assert!(operator
        .query_one(signal, &[&outsider_pid])
        .await
        .unwrap()
        .get::<_, bool>(0));
    let _ = tokio::time::timeout(Duration::from_secs(5), outsider_task)
        .await
        .unwrap()
        .unwrap()
        .ok();
    let _ = tokio::time::timeout(Duration::from_secs(5), target_task)
        .await
        .unwrap()
        .unwrap()
        .ok();
    let (site_cleanup, cleanup_task) = connect("signal_target", "signal_site").await;
    let cleanup_pid: i32 = site_cleanup
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(root.query_one(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'signal_site' AND pid = $1",
        &[&cleanup_pid],
    ).await.unwrap().get::<_, bool>(0));
    let _ = tokio::time::timeout(Duration::from_secs(5), cleanup_task)
        .await
        .unwrap()
        .unwrap();
    drop(site_cleanup);
    drop(outsider);
    drop(child_admin);
    drop(operator);
    drop(member);
    drop(root);
    child_admin_task.await.unwrap().unwrap();
    operator_task.await.unwrap().unwrap();
    member_task.await.unwrap().unwrap();
    root_task.await.unwrap().unwrap();
    server.request_shutdown();
    worker.join().unwrap().unwrap();
}
