//! S1-L1：Stream Load 写入 PRIMARY KEY / UNIQUE KEY 行表，语义与 SQL INSERT 一致。
//!
//! 通过 `ferrolapd` 子进程（HTTP Stream Load + MySQL 协议）做端到端验证，
//! 分别覆盖 `backend = "local"` 与 `backend = "memory"`。两者都通过带 `data_dir`
//! 的配置启动 `ferrolapd`，走的都是生产行存，只是对象存储分别落盘或在内存中；
//! 嵌入式 `Engine::open()` 的 MemEngine 由 `ferrolap-http` 中的
//! `s1l1_mem_tests` 覆盖。

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ferrolap-s1l1-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("data")).unwrap();
        fs::create_dir_all(dir.join("files")).unwrap();
        Self(dir)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Server {
    child: Child,
    http: String,
    mysql: String,
    _logs: Arc<Mutex<String>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.child.try_wait().unwrap().is_none() {
            if Instant::now() > deadline {
                let _ = self.child.kill();
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.child.wait();
    }
}

fn start(dir: &ScratchDir, backend: &str) -> Server {
    let config = dir.0.join("ferrolap.toml");
    fs::write(
        &config,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nport = 0\n\
             [storage]\ndata_dir = \"{}\"\nbackend = \"{backend}\"\n\
             files_allowed_dirs = [\"{}\"]\n",
            dir.0.join("data").display(),
            dir.0.join("files").display()
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_ferrolapd"))
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let logs = Arc::new(Mutex::new(String::new()));
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let sink = Arc::clone(&logs);
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            sink.lock().unwrap().push_str(&line);
            sink.lock().unwrap().push('\n');
        }
    });
    let sink = Arc::clone(&logs);
    let mut http = None;
    let mut mysql = None;
    let mut ready = false;
    let mut stdout = BufReader::new(stdout);
    for line in stdout.by_ref().lines().map_while(Result::ok) {
        if let Some(addr) = line.strip_prefix("http listening ") {
            http = Some(addr.trim().to_owned());
        }
        if let Some(addr) = line.strip_prefix("mysql listening ") {
            mysql = Some(addr.trim().to_owned());
        }
        let done = line.contains("ferrolapd ready");
        sink.lock().unwrap().push_str(&line);
        sink.lock().unwrap().push('\n');
        if done {
            ready = true;
            break;
        }
    }
    // 继续排空 stdout，避免子进程因管道写满而阻塞。
    let sink = Arc::clone(&logs);
    std::thread::spawn(move || {
        let mut buf = String::new();
        let _ = stdout.read_to_string(&mut buf);
        sink.lock().unwrap().push_str(&buf);
    });
    assert!(ready, "ferrolapd did not start: {}", logs.lock().unwrap());
    Server {
        child,
        http: http.expect("http address"),
        mysql: mysql.expect("mysql address"),
        _logs: logs,
    }
}
// ---- 最小 MySQL 文本协议客户端（root，空口令）----

#[allow(dead_code)]
#[derive(Debug)]
enum SqlResult {
    Ok(()),
    Rows(Vec<Vec<Option<String>>>),
    Err {
        code: u16,
        state: String,
        message: String,
    },
}

struct MySql {
    stream: TcpStream,
}

fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).unwrap();
    (header[3], body)
}

fn write_packet(stream: &mut TcpStream, seq: u8, body: &[u8]) {
    let len = (body.len() as u32).to_le_bytes();
    let mut packet = vec![len[0], len[1], len[2], seq];
    packet.extend_from_slice(body);
    stream.write_all(&packet).unwrap();
}

fn lenenc(body: &[u8], i: &mut usize) -> u64 {
    let first = body[*i];
    match first {
        0xfc => {
            let v = u16::from_le_bytes([body[*i + 1], body[*i + 2]]) as u64;
            *i += 3;
            v
        }
        0xfd => {
            let v = u32::from_le_bytes([body[*i + 1], body[*i + 2], body[*i + 3], 0]) as u64;
            *i += 4;
            v
        }
        0xfe => {
            let v = u64::from_le_bytes(body[*i + 1..*i + 9].try_into().unwrap());
            *i += 9;
            v
        }
        _ => {
            *i += 1;
            u64::from(first)
        }
    }
}

fn lenenc_str(body: &[u8], i: &mut usize) -> Option<String> {
    if body[*i] == 0xfb {
        *i += 1;
        return None;
    }
    let n = lenenc(body, i) as usize;
    let s = String::from_utf8_lossy(&body[*i..*i + n]).into_owned();
    *i += n;
    Some(s)
}

impl MySql {
    fn connect(addr: &str) -> Self {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        read_packet(&mut stream);
        let caps: u32 = 0x1 | 0x8 | 0x200 | 0x8000 | 0x2_0000 | 0x8_0000 | 0x20_0000;
        let mut body = Vec::new();
        body.extend_from_slice(&caps.to_le_bytes());
        body.extend_from_slice(&(1u32 << 24).to_le_bytes());
        body.push(45);
        body.extend_from_slice(&[0u8; 23]);
        body.extend_from_slice(b"root\0");
        body.push(0);
        write_packet(&mut stream, 1, &body);
        let (seq, reply) = read_packet(&mut stream);
        let reply = if reply[0] == 0xfe {
            write_packet(&mut stream, seq + 1, b"");
            read_packet(&mut stream).1
        } else {
            reply
        };
        assert_eq!(reply[0], 0x00, "mysql login failed: {reply:?}");
        Self { stream }
    }

    fn query(&mut self, sql: &str) -> SqlResult {
        let mut body = vec![0x03];
        body.extend_from_slice(sql.as_bytes());
        write_packet(&mut self.stream, 0, &body);
        let (_, first) = read_packet(&mut self.stream);
        if first[0] == 0xff {
            return sql_error(&first);
        }
        if first[0] == 0x00 {
            let mut i = 1;
            let _ = lenenc(&first, &mut i);
            return SqlResult::Ok(());
        }
        let mut i = 0;
        let columns = lenenc(&first, &mut i);
        for _ in 0..columns {
            read_packet(&mut self.stream);
        }
        let (_, marker) = read_packet(&mut self.stream);
        assert_eq!(marker[0], 0xfe, "expected EOF after columns");
        let mut rows = Vec::new();
        loop {
            let (_, row) = read_packet(&mut self.stream);
            if row[0] == 0xfe && row.len() < 9 {
                break;
            }
            if row[0] == 0xff {
                return sql_error(&row);
            }
            let mut i = 0;
            rows.push((0..columns).map(|_| lenenc_str(&row, &mut i)).collect());
        }
        SqlResult::Rows(rows)
    }

    fn rows(&mut self, sql: &str) -> Vec<Vec<String>> {
        match self.query(sql) {
            SqlResult::Rows(rows) => rows
                .into_iter()
                .map(|row| {
                    row.into_iter()
                        .map(|v| v.unwrap_or_else(|| "NULL".into()))
                        .collect()
                })
                .collect(),
            other => panic!("{sql}: {other:?}"),
        }
    }

    fn exec(&mut self, sql: &str) {
        match self.query(sql) {
            SqlResult::Ok(_) => {}
            other => panic!("{sql}: {other:?}"),
        }
    }
}

fn sql_error(body: &[u8]) -> SqlResult {
    SqlResult::Err {
        code: u16::from_le_bytes([body[1], body[2]]),
        state: String::from_utf8_lossy(&body[4..9]).into_owned(),
        message: String::from_utf8_lossy(&body[9..]).into_owned(),
    }
}

// ---- HTTP Stream Load ----

fn stream_load(addr: &str, table: &str, headers: &[(&str, &str)], body: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut request = format!(
        "PUT /api/s1l1/{table}/_stream_load HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: Basic cm9vdDo=\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let json = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or(response.clone());
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    json
}

fn status(json: &str) -> String {
    let key = "\"Status\":\"";
    let start = json.find(key).expect(json) + key.len();
    json[start..].split('"').next().unwrap().to_owned()
}

fn assert_success(json: &str) {
    assert_eq!(status(json), "Success", "{json}");
}

fn assert_duplicate_failure(json: &str) {
    assert_eq!(status(json), "Fail", "{json}");
    assert!(json.contains("Duplicate entry"), "{json}");
}

const CSV_FIRST: &str = "1\ta\n2\tb\n3\tc\n";
const JSON_MORE: &str = "{\"id\":4,\"name\":\"d\"}\n{\"id\":5,\"name\":\"e\"}\n";
const CSV_EXISTING_DUP: &str = "6\tf\n2\tzz\n";
const CSV_BATCH_DUP: &str = "7\tg\n7\th\n";
const CSV_REINSERT: &str = "2\treborn\n";

fn create_pair(db: &mut MySql, key_clause: &str) {
    for name in ["sl", "ins"] {
        db.exec(&format!(
            "CREATE TABLE {name} (id BIGINT NOT NULL, name VARCHAR(16)) {key_clause} (id)"
        ));
    }
}

fn contents(db: &mut MySql, table: &str) -> Vec<Vec<String>> {
    db.rows(&format!("SELECT id, name FROM {table} ORDER BY id"))
}

fn assert_same(db: &mut MySql, context: &str) {
    assert_eq!(contents(db, "sl"), contents(db, "ins"), "{context}");
}

/// 在 Stream Load 表上执行导入，并在 INSERT 表上执行等价 SQL，断言结果一致。
fn exercise_key_model(backend: &str, key_clause: &str) {
    let dir = ScratchDir::new(&format!("{backend}-{}", key_clause.replace(' ', "-")));
    let server = start(&dir, backend);
    let mut db = MySql::connect(&server.mysql);
    db.exec("CREATE DATABASE s1l1");
    db.exec("USE s1l1");
    create_pair(&mut db, key_clause);

    // CSV 与 JSON 写入成功，点查与全表扫描可见。
    assert_success(&stream_load(
        &server.http,
        "sl",
        &[("label", "csv-1")],
        CSV_FIRST,
    ));
    db.exec("INSERT INTO ins VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    assert_same(&mut db, "csv load");
    assert_eq!(
        db.rows("SELECT name FROM sl WHERE id = 2"),
        [["b"]],
        "点查可见"
    );
    assert_success(&stream_load(
        &server.http,
        "sl",
        &[
            ("label", "json-1"),
            ("format", "json"),
            ("read_json_by_line", "true"),
        ],
        JSON_MORE,
    ));
    db.exec("INSERT INTO ins VALUES (4, 'd'), (5, 'e')");
    assert_same(&mut db, "json load");
    assert_eq!(contents(&mut db, "sl").len(), 5);

    // 与已有键冲突：整个导入失败，表内容不变，INSERT 同样 1062 / 23000。
    assert_duplicate_failure(&stream_load(
        &server.http,
        "sl",
        &[("label", "dup-existing")],
        CSV_EXISTING_DUP,
    ));
    match db.query("INSERT INTO ins VALUES (6, 'f'), (2, 'zz')") {
        SqlResult::Err { code, state, .. } => {
            assert_eq!(code, 1062);
            assert_eq!(state, "23000");
        }
        other => panic!("INSERT duplicate must fail: {other:?}"),
    }
    assert_same(&mut db, "existing duplicate");
    assert_eq!(contents(&mut db, "sl").len(), 5);

    // 同一导入内重复键。
    assert_duplicate_failure(&stream_load(
        &server.http,
        "sl",
        &[("label", "dup-batch")],
        CSV_BATCH_DUP,
    ));
    match db.query("INSERT INTO ins VALUES (7, 'g'), (7, 'h')") {
        SqlResult::Err { code, state, .. } => {
            assert_eq!(code, 1062);
            assert_eq!(state, "23000");
        }
        other => panic!("INSERT batch duplicate must fail: {other:?}"),
    }
    assert_same(&mut db, "batch duplicate");
    assert_eq!(contents(&mut db, "sl").len(), 5);

    // 失败的 label 可以复用：同一 label 重新导入不冲突的数据成功。
    assert_success(&stream_load(
        &server.http,
        "sl",
        &[("label", "dup-batch")],
        "8\th\n",
    ));
    db.exec("INSERT INTO ins VALUES (8, 'h')");
    assert_same(&mut db, "label reuse after failure");

    // 已提交 label 重复提交按既有幂等规则：Label Already Exists，不重复写入。
    let replay = stream_load(&server.http, "sl", &[("label", "csv-1")], "9\ti\n");
    assert_eq!(status(&replay), "Label Already Exists", "{replay}");
    assert!(replay.contains("FINISHED"), "{replay}");
    assert_same(&mut db, "label replay");

    // 已删除（墓碑）的键可以重新导入。
    db.exec("DELETE FROM sl WHERE id = 2");
    db.exec("DELETE FROM ins WHERE id = 2");
    assert!(db.rows("SELECT id FROM sl WHERE id = 2").is_empty());
    assert_success(&stream_load(
        &server.http,
        "sl",
        &[("label", "reinsert")],
        CSV_REINSERT,
    ));
    db.exec("INSERT INTO ins VALUES (2, 'reborn')");
    assert_same(&mut db, "reinsert tombstoned key");
    assert_eq!(db.rows("SELECT name FROM sl WHERE id = 2"), [["reborn"]]);

    // two_phase_commit 继续 Unsupported。
    let two_phase = stream_load(
        &server.http,
        "sl",
        &[("two_phase_commit", "true")],
        "10\tj\n",
    );
    assert_eq!(status(&two_phase), "Fail", "{two_phase}");
    assert!(two_phase.contains("two_phase_commit"), "{two_phase}");
    assert_same(&mut db, "two phase commit");
}

fn exercise_rejected_models(backend: &str) {
    let dir = ScratchDir::new(&format!("{backend}-rejected"));
    let server = start(&dir, backend);
    let mut db = MySql::connect(&server.mysql);
    db.exec("CREATE DATABASE s1l1");
    db.exec("USE s1l1");

    db.exec(
        "CREATE TABLE hy (id BIGINT NOT NULL, name VARCHAR(16)) PRIMARY KEY (id) \
         PROPERTIES ('orientation'='hybrid')",
    );
    let hybrid = stream_load(&server.http, "hy", &[], "1\ta\n");
    assert_eq!(status(&hybrid), "Fail", "{hybrid}");
    assert!(hybrid.contains("orientation=hybrid"), "{hybrid}");
    assert!(hybrid.contains("\"TxnId\":0"), "{hybrid}");

    for clause in ["PRIMARY KEY", "UNIQUE KEY"] {
        let table = format!("col_{}", clause.replace(' ', "_").to_lowercase());
        db.exec(&format!(
            "CREATE TABLE {table} (id BIGINT NOT NULL, name VARCHAR(16)) {clause} (id) \
             PROPERTIES ('orientation'='column')"
        ));
        let rejected = stream_load(&server.http, &table, &[], "1\ta\n");
        assert_eq!(status(&rejected), "Fail", "{rejected}");
        assert!(rejected.contains("column orientation"), "{rejected}");
        assert!(rejected.contains("\"TxnId\":0"), "{rejected}");
    }

    // Duplicate 列存表零回归：重复行照常追加。
    db.exec("CREATE TABLE dup (id BIGINT, name VARCHAR(16))");
    assert_success(&stream_load(&server.http, "dup", &[], "1\ta\n1\ta\n"));
    assert_eq!(db.rows("SELECT id, name FROM dup").len(), 2);
}

#[test]
fn s1l1_persistent_primary_key_stream_load_matches_insert() {
    exercise_key_model("local", "PRIMARY KEY");
}

#[test]
fn s1l1_persistent_unique_key_stream_load_matches_insert() {
    exercise_key_model("local", "UNIQUE KEY");
}

#[test]
fn s1l1_memory_backend_primary_key_stream_load_matches_insert() {
    exercise_key_model("memory", "PRIMARY KEY");
}

#[test]
fn s1l1_memory_backend_unique_key_stream_load_matches_insert() {
    exercise_key_model("memory", "UNIQUE KEY");
}

#[test]
fn s1l1_persistent_rejected_models_and_duplicate_regression() {
    exercise_rejected_models("local");
}

#[test]
fn s1l1_memory_backend_rejected_models_and_duplicate_regression() {
    exercise_rejected_models("memory");
}

fn exercise_files(backend: &str) {
    let dir = ScratchDir::new(&format!("{backend}-files"));
    let files = dir.0.join("files");
    fs::write(files.join("first.csv"), "1\talpha\n2\tbeta\n").unwrap();
    fs::write(files.join("second.csv"), "3\tgamma\n1\tdup\n").unwrap();
    fs::write(files.join("batch.csv"), "4\tdelta\n4\tdelta2\n").unwrap();
    fs::write(files.join("again.csv"), "1\tagain\n").unwrap();
    let server = start(&dir, backend);
    let mut db = MySql::connect(&server.mysql);
    db.exec("CREATE DATABASE s1l1");
    db.exec("USE s1l1");
    db.exec("CREATE TABLE pk (id INT NOT NULL, name VARCHAR(20)) PRIMARY KEY (id)");
    db.exec("CREATE TABLE uk (id INT NOT NULL, name VARCHAR(20)) UNIQUE KEY (id)");
    let load = |table: &str, file: &str| {
        format!(
            "INSERT INTO {table} SELECT * FROM FILES('path'='{}', 'format'='csv')",
            files.join(file).display()
        )
    };
    for table in ["pk", "uk"] {
        assert!(db.query(&load(table, "first.csv")).is_ok_rows());
        assert_eq!(
            contents_int(&mut db, table),
            [["1", "alpha"], ["2", "beta"]]
        );
        for file in ["second.csv", "batch.csv"] {
            match db.query(&load(table, file)) {
                SqlResult::Err { code, state, .. } => {
                    assert_eq!(code, 1062, "{table} {file}");
                    assert_eq!(state, "23000", "{table} {file}");
                }
                other => panic!("{table} {file}: duplicate must fail, got {other:?}"),
            }
            assert_eq!(
                contents_int(&mut db, table),
                [["1", "alpha"], ["2", "beta"]],
                "{table} {file}"
            );
        }
        db.exec(&format!("DELETE FROM {table} WHERE id = 1"));
        db.exec(&load(table, "again.csv"));
        assert_eq!(
            contents_int(&mut db, table),
            [["1", "again"], ["2", "beta"]]
        );
    }
}

fn contents_int(db: &mut MySql, table: &str) -> Vec<Vec<String>> {
    db.rows(&format!("SELECT id, name FROM {table} ORDER BY id"))
}

impl SqlResult {
    fn is_ok_rows(&self) -> bool {
        matches!(self, SqlResult::Ok(()) | SqlResult::Rows(_))
    }
}

#[test]
fn s1l1_persistent_files_insert_into_key_tables() {
    exercise_files("local");
}

#[test]
fn s1l1_memory_backend_files_insert_into_key_tables() {
    exercise_files("memory");
}
