//! S1-L4：Stream Load 加固的端到端验证（通过 ferrolapd 子进程）。
//!
//! 覆盖：非 identity 的 Content-Encoding 显式拒绝且不占用 label；identity、
//! IDENTITY 或缺失时正常导入；成功导入后 /metrics 中既有导入系列（job_kind
//! 标签）的阶段耗时与行数 / 字节数增量；enclose 与单字节 column_separator
//! 相同返回失败且不占用 label。

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ferrolap-s1l4-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("data")).unwrap();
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

fn start(dir: &ScratchDir) -> Server {
    let config = dir.0.join("ferrolap.toml");
    fs::write(
        &config,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nport = 0\n\
             [storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n",
            dir.0.join("data").display()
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
    let stderr = child.stderr.take().unwrap();
    let sink = Arc::clone(&logs);
    let writer = Arc::clone(&sink);
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            writer.lock().unwrap().push_str(&line);
            writer.lock().unwrap().push('\n');
        }
    });
    let stdout: ChildStdout = child.stdout.take().unwrap();
    let mut stdout = BufReader::new(stdout);
    let mut http = None;
    let mut mysql = None;
    let mut ready = false;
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

// ---- 最小 MySQL 文本协议客户端（root，空口令），只用于建库建表与查询 ----

fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).unwrap();
    body
}

fn write_packet(stream: &mut TcpStream, seq: u8, body: &[u8]) {
    let len = (body.len() as u32).to_le_bytes();
    let mut packet = vec![len[0], len[1], len[2], seq];
    packet.extend_from_slice(body);
    stream.write_all(&packet).unwrap();
}

struct MySql {
    stream: TcpStream,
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
        let reply = read_packet(&mut stream);
        let reply = if reply[0] == 0xfe {
            write_packet(&mut stream, 3, b"");
            read_packet(&mut stream)
        } else {
            reply
        };
        assert_eq!(reply[0], 0x00, "mysql login failed: {reply:?}");
        Self { stream }
    }

    /// 执行语句，返回首包类型字节（0x00 OK，0xff ERR）。
    fn exec(&mut self, sql: &str) {
        let mut body = vec![0x03];
        body.extend_from_slice(sql.as_bytes());
        write_packet(&mut self.stream, 0, &body);
        let first = read_packet(&mut self.stream);
        assert_ne!(
            first[0],
            0xff,
            "{sql}: {}",
            String::from_utf8_lossy(&first[9.min(first.len())..])
        );
        if first[0] != 0x00 {
            // 结果集：读到结束标记。
            loop {
                let packet = read_packet(&mut self.stream);
                if packet[0] == 0xfe && packet.len() < 9 {
                    // 列定义后的 EOF；继续读到行结束。
                    loop {
                        let row = read_packet(&mut self.stream);
                        if row[0] == 0xfe && row.len() < 9 {
                            break;
                        }
                    }
                    break;
                }
            }
        }
    }

    fn count(&mut self, table: &str) -> u64 {
        let mut body = vec![0x03];
        body.extend_from_slice(format!("SELECT COUNT(*) FROM {table}").as_bytes());
        write_packet(&mut self.stream, 0, &body);
        let first = read_packet(&mut self.stream);
        assert_ne!(first[0], 0xff, "count failed: {first:?}");
        read_packet(&mut self.stream);
        read_packet(&mut self.stream);
        let row = read_packet(&mut self.stream);
        let len = usize::from(row[0]);
        let value = String::from_utf8_lossy(&row[1..1 + len]).into_owned();
        let end = read_packet(&mut self.stream);
        assert_eq!(end[0], 0xfe, "{end:?}");
        value.parse().unwrap()
    }
}

// ---- HTTP ----

fn request(
    addr: &str,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (String, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut text = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDo=\r\n\
         Connection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        text.push_str(&format!("{name}: {value}\r\n"));
    }
    text.push_str("\r\n");
    text.push_str(body);
    stream.write_all(text.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response
        .split_once("\r\n\r\n")
        .map(|(head, body)| (head.to_owned(), body.to_owned()))
        .unwrap_or((response.clone(), String::new()));
    (head.lines().next().unwrap_or("").to_owned(), body)
}

fn stream_load(addr: &str, headers: &[(&str, &str)], body: &str) -> String {
    let (status, json) = request(addr, "PUT", "/api/s1l4/t/_stream_load", headers, body);
    assert!(status.contains(" 200"), "{status} {json}");
    json
}

fn metrics(addr: &str) -> String {
    let (status, body) = request(addr, "GET", "/metrics", &[], "");
    assert!(status.contains(" 200"), "{status}");
    body
}

fn field<'a>(json: &'a str, key: &str) -> &'a str {
    let key = format!("\"{key}\":");
    let start = json.find(&key).unwrap_or_else(|| panic!("{key} in {json}")) + key.len();
    let rest = &json[start..];
    if let Some(quoted) = rest.strip_prefix('"') {
        quoted.split('"').next().unwrap()
    } else {
        rest.split([',', '}']).next().unwrap().trim()
    }
}

fn number(json: &str, key: &str) -> u64 {
    field(json, key)
        .parse()
        .unwrap_or_else(|_| panic!("{key} in {json}"))
}

fn sample(text: &str, prefix: &str) -> u64 {
    let line = text
        .lines()
        .find(|line| line.starts_with(prefix))
        .unwrap_or_else(|| panic!("missing {prefix}\n{text}"));
    line[prefix.len()..].trim().parse().unwrap()
}

const ROWS: &str = "ferrolap_load_rows_total{job_kind=\"stream_load\"} ";
const FILTERED: &str = "ferrolap_load_filtered_rows_total{job_kind=\"stream_load\"} ";
const BYTES: &str = "ferrolap_load_bytes_total{job_kind=\"stream_load\"} ";

#[test]
fn s1l4_stream_load_hardening_end_to_end() {
    let dir = ScratchDir::new("e2e");
    let server = start(&dir);
    let http = server.http.as_str();
    let mut db = MySql::connect(&server.mysql);
    db.exec("CREATE DATABASE s1l4");
    db.exec("USE s1l4");
    db.exec("CREATE TABLE t (id BIGINT, name VARCHAR(16))");

    // 1. 非 identity 的 Content-Encoding：HTTP 200 Fail，不写数据，不占用 label。
    for (index, encoding) in ["gzip", "br", "gzip, identity"].iter().enumerate() {
        let label = format!("enc-{index}");
        let rows_before = db.count("t");
        let json = stream_load(
            http,
            &[("label", &label), ("Content-Encoding", encoding)],
            "1\ta\n",
        );
        assert_eq!(field(&json, "Status"), "Fail", "{json}");
        assert_eq!(
            field(&json, "Message"),
            format!("Content-Encoding '{encoding}' is not supported"),
            "{json}"
        );
        assert_eq!(
            db.count("t"),
            rows_before,
            "rejected body must not be written"
        );
        let retry = stream_load(
            http,
            &[("label", &label), ("Content-Encoding", "identity")],
            "1\ta\n",
        );
        assert_eq!(field(&retry, "Status"), "Success", "{retry}");
    }
    assert_eq!(db.count("t"), 3);

    // 2. 缺失、空值、IDENTITY 正常导入。
    for headers in [
        vec![("label", "plain")],
        vec![("label", "empty-encoding"), ("Content-Encoding", "")],
        vec![
            ("label", "upper-identity"),
            ("Content-Encoding", "IDENTITY"),
        ],
    ] {
        let json = stream_load(http, &headers, "2\tb\n");
        assert_eq!(field(&json, "Status"), "Success", "{json}");
    }
    assert_eq!(db.count("t"), 6);

    // 3. 成功导入（含 max_filter_ratio 内的过滤行）后检查 /metrics。
    let before = metrics(http);
    let body = "3\tc\n4\t5\textra\n6\td\n";
    let json = stream_load(
        http,
        &[("label", "metrics"), ("max_filter_ratio", "0.5")],
        body,
    );
    assert_eq!(field(&json, "Status"), "Success", "{json}");
    assert_eq!(number(&json, "NumberLoadedRows"), 2, "{json}");
    assert_eq!(number(&json, "NumberFilteredRows"), 1, "{json}");
    assert_eq!(number(&json, "LoadBytes"), body.len() as u64, "{json}");
    assert!(!json.contains("Duration"), "{json}");
    let after = metrics(http);
    for phase in ["read", "write", "commit"] {
        let key = format!(
            "ferrolap_load_duration_seconds_count{{job_kind=\"stream_load\",phase=\"{phase}\"}} "
        );
        assert!(sample(&after, &key) >= 1, "{phase}\n{after}");
    }
    assert_eq!(
        sample(&after, ROWS) - sample(&before, ROWS),
        number(&json, "NumberLoadedRows")
    );
    assert_eq!(
        sample(&after, FILTERED) - sample(&before, FILTERED),
        number(&json, "NumberFilteredRows")
    );
    assert_eq!(
        sample(&after, BYTES) - sample(&before, BYTES),
        number(&json, "LoadBytes")
    );
    let repeated = stream_load(
        http,
        &[("label", "metrics"), ("max_filter_ratio", "0.5")],
        body,
    );
    assert_eq!(
        field(&repeated, "Status"),
        "Label Already Exists",
        "{repeated}"
    );
    let later = metrics(http);
    assert_eq!(sample(&later, ROWS), sample(&after, ROWS));
    assert_eq!(sample(&later, FILTERED), sample(&after, FILTERED));
    assert_eq!(sample(&later, BYTES), sample(&after, BYTES));
    assert!(
        !later.contains("ferrolap_load_rows_loaded_total"),
        "{later}"
    );
    assert!(
        !later.contains("ferrolap_load_rows_filtered_total"),
        "{later}"
    );
    assert!(!later.contains("job=\""), "{later}");
    for name in [
        "ferrolap_load_rows_total",
        "ferrolap_load_filtered_rows_total",
        "ferrolap_load_bytes_total",
        "ferrolap_load_duration_seconds",
    ] {
        let declared = format!("# TYPE {name} ");
        assert_eq!(
            later
                .lines()
                .filter(|line| line.starts_with(&declared))
                .count(),
            1,
            "{name}\n{later}"
        );
    }

    // 4. enclose 与单字节 column_separator 相同：Fail，且不占用 label。
    let rows_before = db.count("t");
    for (label, extra) in [
        (
            "enc-comma",
            vec![("enclose", ","), ("column_separator", ",")],
        ),
        ("enc-tab", vec![("enclose", "\\t")]),
    ] {
        let mut headers = vec![("label", label)];
        headers.extend(extra);
        let json = stream_load(http, &headers, "7,e\n");
        assert_eq!(field(&json, "Status"), "Fail", "{json}");
        assert!(field(&json, "Message").contains("enclose"), "{json}");
        let retry = stream_load(http, &[("label", label)], "7\te\n");
        assert_eq!(field(&retry, "Status"), "Success", "{retry}");
    }
    assert_eq!(db.count("t"), rows_before + 2);
}
