//! COPY options: implemented as PostgreSQL does, or refused before COPY mode.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn send_message(stream: &mut TcpStream, tag: u8, payload: &[u8]) {
    stream.write_all(&[tag]).unwrap();
    stream
        .write_all(&((payload.len() as i32) + 4).to_be_bytes())
        .unwrap();
    stream.write_all(payload).unwrap();
}

fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut tag = [0_u8; 1];
    stream.read_exact(&mut tag).unwrap();
    let mut len = [0_u8; 4];
    stream.read_exact(&mut len).unwrap();
    let len = i32::from_be_bytes(len);
    let mut payload = vec![0_u8; (len - 4) as usize];
    stream.read_exact(&mut payload).unwrap();
    (tag[0], payload)
}

fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut messages = Vec::new();
    loop {
        let (tag, payload) = read_message(stream);
        if tag == b'Z' {
            return messages;
        }
        messages.push((tag, payload));
    }
}

fn startup(stream: &mut TcpStream) {
    let mut payload = Vec::new();
    payload.extend_from_slice(&196_608_i32.to_be_bytes());
    for part in ["user", "bicdb"] {
        payload.extend_from_slice(part.as_bytes());
        payload.push(0);
    }
    payload.push(0);
    stream
        .write_all(&((payload.len() as i32) + 4).to_be_bytes())
        .unwrap();
    stream.write_all(&payload).unwrap();
    read_until_ready(stream);
}

fn cstr(text: &str) -> Vec<u8> {
    let mut bytes = text.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

fn send_query(stream: &mut TcpStream, query: &str) {
    send_message(stream, b'Q', &cstr(query));
}

fn simple(stream: &mut TcpStream, query: &str) -> Vec<(u8, Vec<u8>)> {
    send_query(stream, query);
    read_until_ready(stream)
}

fn error_field(messages: &[(u8, Vec<u8>)], code: char) -> Option<String> {
    let (_, payload) = messages.iter().find(|(tag, _)| *tag == b'E')?;
    String::from_utf8_lossy(payload)
        .split('\0')
        .find_map(|field| field.strip_prefix(code).map(str::to_string))
}

fn copy_out(messages: &[(u8, Vec<u8>)]) -> String {
    messages
        .iter()
        .filter(|(tag, _)| *tag == b'd')
        .map(|(_, payload)| String::from_utf8_lossy(payload).to_string())
        .collect()
}

fn rows(messages: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, payload)| {
            let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
            let mut idx = 2;
            let mut row = Vec::new();
            for _ in 0..count {
                let len = i32::from_be_bytes(payload[idx..idx + 4].try_into().unwrap());
                idx += 4;
                if len < 0 {
                    row.push(None);
                } else {
                    let len = len as usize;
                    row.push(Some(
                        String::from_utf8_lossy(&payload[idx..idx + len]).to_string(),
                    ));
                    idx += len;
                }
            }
            row
        })
        .collect()
}

fn serve() -> (TcpStream, thread::JoinHandle<()>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let path = dir.path().to_path_buf();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        bicdb_pgwire::handle_client(stream, path).unwrap();
    });
    let mut client = TcpStream::connect(address).unwrap();
    startup(&mut client);
    (client, server, dir)
}

fn finish(mut client: TcpStream, server: thread::JoinHandle<()>) {
    client.write_all(b"X\0\0\0\x04").unwrap();
    server.join().unwrap();
}

fn assert_alive(client: &mut TcpStream) {
    assert_eq!(
        rows(&simple(client, "SELECT 41 + 1")),
        vec![vec![Some("42".to_string())]]
    );
}

fn copy_in(client: &mut TcpStream, sql: &str, data: &[u8]) -> Vec<(u8, Vec<u8>)> {
    copy_in_chunks(client, sql, &[data])
}

fn copy_in_chunks(client: &mut TcpStream, sql: &str, chunks: &[&[u8]]) -> Vec<(u8, Vec<u8>)> {
    send_query(client, sql);
    let (tag, payload) = read_message(client);
    if tag != b'G' {
        let mut messages = vec![(tag, payload)];
        messages.extend(read_until_ready(client));
        return messages;
    }
    for chunk in chunks {
        send_message(client, b'd', chunk);
    }
    send_message(client, b'c', &[]);
    read_until_ready(client)
}

fn copy_bytes(messages: &[(u8, Vec<u8>)]) -> Vec<u8> {
    messages
        .iter()
        .filter(|(tag, _)| *tag == b'd')
        .flat_map(|(_, payload)| payload.clone())
        .collect()
}

#[test]
fn unimplemented_options_are_refused_before_copy_mode() {
    let (mut client, server, _dir) = serve();
    simple(&mut client, "CREATE TABLE t(a int, b text)");
    for (sql, message) in [
        (
            "COPY t FROM STDIN (FORMAT binary, ENCODING 'EUC_JP')",
            "COPY ENCODING EUC_JP requires text or CSV mode",
        ),
        (
            "COPY t TO '/tmp/copy-euc-jp' (ENCODING 'EUC_JP')",
            "COPY ENCODING EUC_JP requires STDIN or STDOUT",
        ),
        (
            "COPY t TO STDOUT (ENCODING 'WIN1252')",
            "COPY ENCODING other than UTF8, LATIN1 and EUC_JP is not supported",
        ),
    ] {
        let messages = simple(&mut client, sql);
        assert!(
            messages.iter().all(|(tag, _)| *tag != b'G' && *tag != b'H'),
            "{sql} entered COPY mode"
        );
        assert_eq!(
            error_field(&messages, 'C').as_deref(),
            Some("0A000"),
            "{sql}"
        );
        assert_eq!(
            error_field(&messages, 'M').as_deref(),
            Some(message),
            "{sql}"
        );
        assert_alive(&mut client);
    }
    // PostgreSQL's own validation comes first.
    let messages = simple(&mut client, "COPY t TO STDOUT (FREEZE)");
    assert_eq!(
        error_field(&messages, 'M').as_deref(),
        Some("COPY FREEZE cannot be used with COPY TO")
    );
    let messages = simple(&mut client, "COPY t FROM STDIN (DELIMITER '||')");
    assert_eq!(
        error_field(&messages, 'M').as_deref(),
        Some("COPY delimiter must be a single one-byte character")
    );
    let messages = simple(&mut client, "COPY t TO STDOUT (FORMAT xml)");
    assert_eq!(error_field(&messages, 'P').as_deref(), Some("19"));
    // Options PostgreSQL accepts with no effect here are accepted.
    let messages = copy_in(
        &mut client,
        "COPY t FROM STDIN (FREEZE false, ON_ERROR stop, LOG_VERBOSITY verbose, ENCODING 'utf-8')",
        b"1\tx\n",
    );
    assert!(error_field(&messages, 'M').is_none(), "{messages:?}");
    finish(client, server);
}

#[test]
fn text_and_csv_options_shape_the_data() {
    let (mut client, server, _dir) = serve();
    simple(&mut client, "CREATE TABLE t(a int, b text, c text)");
    let messages = copy_in(
        &mut client,
        "COPY t FROM STDIN WITH DELIMITER '|' NULL AS 'nil'",
        b"1|x\\|y|nil\n2|\\x41\\101\\b|\n",
    );
    assert!(error_field(&messages, 'M').is_none(), "{messages:?}");
    assert_eq!(
        rows(&simple(&mut client, "SELECT a, b, c FROM t ORDER BY a")),
        vec![
            vec![Some("1".into()), Some("x|y".into()), None],
            vec![
                Some("2".into()),
                Some("AA\u{8}".into()),
                Some(String::new())
            ],
        ]
    );
    assert_eq!(
        String::from_utf8(copy_bytes(&simple(
            &mut client,
            "COPY t TO STDOUT (DELIMITER '|', NULL 'nil')"
        )))
        .unwrap(),
        "1|x\\|y|nil\n2|AA\\b|\n"
    );
    simple(&mut client, "TRUNCATE t");
    let messages = copy_in(
        &mut client,
        "COPY t FROM STDIN (FORMAT csv, DELIMITER ';', QUOTE '''', ESCAPE '\\', \
         FORCE_NOT_NULL (b), FORCE_NULL (c))",
        b"1;;''\n2;'it\\'s';'a;\nb'\n",
    );
    assert!(error_field(&messages, 'M').is_none(), "{messages:?}");
    assert_eq!(
        rows(&simple(&mut client, "SELECT a, b, c FROM t ORDER BY a")),
        vec![
            vec![Some("1".into()), Some(String::new()), None],
            vec![Some("2".into()), Some("it's".into()), Some("a;\nb".into())],
        ]
    );
    assert_eq!(
        String::from_utf8(copy_bytes(&simple(
            &mut client,
            "COPY t TO STDOUT (FORMAT csv, QUOTE '''', ESCAPE '\\', FORCE_QUOTE (a), NULL 'N')"
        )))
        .unwrap(),
        "'1',,N\n'2','it\\'s','a;\nb'\n"
    );
    // FORCE_QUOTE must name a column COPY writes.
    let messages = simple(
        &mut client,
        "COPY t (a) TO STDOUT (FORMAT csv, FORCE_QUOTE (b))",
    );
    assert_eq!(error_field(&messages, 'C').as_deref(), Some("42P10"));
    assert_eq!(
        error_field(&messages, 'M').as_deref(),
        Some("FORCE_QUOTE column \"b\" not referenced by COPY")
    );
    let messages = simple(
        &mut client,
        "COPY t FROM STDIN (FORMAT csv, FORCE_NULL (zz))",
    );
    assert!(messages.iter().all(|(tag, _)| *tag != b'G'));
    assert_eq!(error_field(&messages, 'C').as_deref(), Some("42703"));
    assert_alive(&mut client);
    finish(client, server);
}

#[test]
fn copy_encoding_checks_the_raw_name_byte_limit_before_normalization() {
    let (mut client, server, _dir) = serve();
    let sql = |name: &str| format!("COPY (SELECT 'café') TO STDOUT (ENCODING '{name}')");

    let at_limit = format!("UTF8{}", "-".repeat(59));
    let messages = simple(&mut client, &sql(&at_limit));
    assert!(error_field(&messages, 'C').is_none(), "{messages:?}");
    assert_eq!(copy_bytes(&messages), "café\n".as_bytes());

    for name in [format!("{at_limit}-"), format!("UTF8{}", "·".repeat(30))] {
        assert_eq!(name.len(), 64);
        let messages = simple(&mut client, &sql(&name));
        assert!(
            messages.iter().all(|(tag, _)| *tag != b'H'),
            "{name:?} entered COPY mode"
        );
        assert_eq!(error_field(&messages, 'C').as_deref(), Some("22023"));
        assert_eq!(
            error_field(&messages, 'M').as_deref(),
            Some("argument to option \"encoding\" must be a valid encoding name")
        );
    }
    assert_alive(&mut client);
    finish(client, server);
}

#[test]
fn latin1_encoding_converts_both_ways() {
    let (mut client, server, _dir) = serve();
    simple(&mut client, "CREATE TABLE t(s text)");
    let messages = copy_in(
        &mut client,
        "COPY t FROM STDIN (ENCODING 'LATIN1')",
        b"caf\xe9\n",
    );
    assert!(error_field(&messages, 'M').is_none(), "{messages:?}");
    assert_eq!(
        rows(&simple(&mut client, "SELECT s FROM t")),
        vec![vec![Some("café".into())]]
    );
    assert_eq!(
        copy_bytes(&simple(&mut client, "COPY t TO STDOUT (ENCODING 'latin1')")),
        b"caf\xe9\n".to_vec()
    );
    simple(&mut client, "INSERT INTO t VALUES ('€')");
    let messages = simple(&mut client, "COPY t TO STDOUT (ENCODING 'LATIN1')");
    assert_eq!(error_field(&messages, 'C').as_deref(), Some("22P05"));
    assert_eq!(
        error_field(&messages, 'M').as_deref(),
        Some(
            "character with byte sequence 0xe2 0x82 0xac in encoding \"UTF8\" \
             has no equivalent in encoding \"LATIN1\""
        )
    );
    assert_alive(&mut client);
    // UTF8 input that is not UTF-8.
    let messages = copy_in(&mut client, "COPY t FROM STDIN", b"caf\xe9\n");
    assert_eq!(error_field(&messages, 'C').as_deref(), Some("22021"));
    assert_alive(&mut client);
    finish(client, server);
}

#[test]
fn explicit_euc_jp_copy_uses_postgres_mappings_across_copy_data_frames() {
    let (mut client, server, _dir) = serve();
    simple(&mut client, "CREATE TABLE t(s text, n int)");
    let messages = copy_in_chunks(
        &mut client,
        "COPY t FROM STDIN (FORMAT csv, HEADER MATCH, ENCODING 'EUC_JP')",
        &[
            b"s,n\n\xa4",
            b"\xa2,1\n\x8f",
            b"\xf4",
            b"\xaf,2\n\xa1\xc1,3\n\x8f\xa2\xc3,5\n",
        ],
    );
    assert!(error_field(&messages, 'M').is_none(), "{messages:?}");
    assert_eq!(
        rows(&simple(&mut client, "SELECT s FROM t ORDER BY n")),
        vec![
            vec![Some("あ".into())],
            vec![Some("仼".into())],
            vec![Some("～".into())],
            vec![Some("￤".into())],
        ],
    );
    let messages = simple(
        &mut client,
        "COPY (SELECT s, n FROM t ORDER BY n) TO STDOUT (FORMAT csv, HEADER, ENCODING 'euc-jp')",
    );
    assert_eq!(
        copy_bytes(&messages).as_slice(),
        b"s,n\n\xa4\xa2,1\n\x8f\xf4\xaf,2\n\xa1\xc1,3\n\x8f\xa2\xc3,5\n"
    );
    // Both U+00A6 and U+FFE4 encode to 8fa2c3. Only U+FFE4 decodes from it.
    assert_eq!(
        copy_bytes(&simple(
            &mut client,
            "COPY (SELECT '¦') TO STDOUT (ENCODING 'EUC_JP')",
        ))
        .as_slice(),
        b"\x8f\xa2\xc3\n"
    );

    // Text escape bytes use the server encoding after source conversion.
    // The end marker precedes the malformed data in the same CopyData frame.
    let messages = copy_in(
        &mut client,
        "COPY t FROM STDIN (ENCODING 'EUC_JP')",
        b"\\343\\201\\202\t4\n\\.\n\xe3\x81\x82",
    );
    assert!(error_field(&messages, 'M').is_none(), "{messages:?}");
    assert_eq!(
        copy_bytes(&simple(
            &mut client,
            "COPY (SELECT s FROM t WHERE n = 4) TO STDOUT (ENCODING 'EUC_JP')"
        ))
        .as_slice(),
        b"\xa4\xa2\n"
    );
    finish(client, server);
}

#[test]
fn explicit_euc_jp_copy_reports_postgres_encoding_errors() {
    let (mut client, server, _dir) = serve();
    simple(&mut client, "CREATE TABLE t(s text, n int)");
    let sql = "COPY t FROM STDIN (FORMAT csv, ENCODING 'EUC_JP')";
    for (chunks, state, expected) in [
        (
            &[&b"\xe3"[..], &b"\x81\x82,1\n"[..]][..],
            "22021",
            "invalid byte sequence for encoding \"EUC_JP\": 0xe3 0x81",
        ),
        (
            &[&b"\x8f\xa4"[..]][..],
            "22021",
            "invalid byte sequence for encoding \"EUC_JP\": 0x8f 0xa4",
        ),
        (
            &[&b"\xfe\xfe,1\n"[..]][..],
            "22P05",
            "character with byte sequence 0xfe 0xfe in encoding \"EUC_JP\" has no equivalent in encoding \"UTF8\"",
        ),
    ] {
        let messages = copy_in_chunks(&mut client, sql, chunks);
        assert_eq!(error_field(&messages, 'C').as_deref(), Some(state));
        assert_eq!(error_field(&messages, 'M').as_deref(), Some(expected));
        assert_eq!(error_field(&messages, 'W').as_deref(), Some("COPY t, line 1"));
        assert_alive(&mut client);
    }

    let messages = copy_in(&mut client, sql, b"valid,bad-int\n\xe3\x81\x82,2\n");
    assert_eq!(error_field(&messages, 'C').as_deref(), Some("22P02"));
    assert!(rows(&simple(&mut client, "SELECT * FROM t")).is_empty());
    let messages = simple(
        &mut client,
        "COPY (SELECT '😀') TO STDOUT (FORMAT csv, ENCODING 'EUC_JP')",
    );
    assert_eq!(error_field(&messages, 'C').as_deref(), Some("22P05"));
    assert_eq!(
        error_field(&messages, 'M').as_deref(),
        Some("character with byte sequence 0xf0 0x9f 0x98 0x80 in encoding \"UTF8\" has no equivalent in encoding \"EUC_JP\""),
    );
    assert_alive(&mut client);
    finish(client, server);
}
