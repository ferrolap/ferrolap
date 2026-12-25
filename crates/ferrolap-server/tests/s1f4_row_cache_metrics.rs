//! S1-F4：行存缓存指标经服务进程接入 OpsMetrics 并随 /metrics 输出。
//!
//! 设计依据：docs/design/phase1-batch7-slices.md §2.3 第 4 条。

use std::fs;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::Engine;
use futures::StreamExt;

const SERIES: [(&str, &str); 8] = [
    ("ferrolap_row_pk_index_cache_hits_total", "counter"),
    ("ferrolap_row_pk_index_cache_misses_total", "counter"),
    ("ferrolap_row_pk_index_cache_entries", "gauge"),
    ("ferrolap_row_pk_index_cache_capacity", "gauge"),
    ("ferrolap_row_page_cache_hits_total", "counter"),
    ("ferrolap_row_page_cache_misses_total", "counter"),
    ("ferrolap_row_page_cache_entries", "gauge"),
    ("ferrolap_row_page_cache_capacity", "gauge"),
];

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1f4-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn config(&self, listeners: &str) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n{listeners}",
                self.0.join("data").display()
            ),
        )
        .unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn sample(text: &str, name: &str) -> u64 {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("缺少 {name}\n{text}"))
        .trim()
        .parse()
        .unwrap()
}

fn assert_series(text: &str) {
    for (name, ty) in SERIES {
        assert!(
            text.lines().any(|l| l == format!("# TYPE {name} {ty}")),
            "缺少 # TYPE {name} {ty}\n{text}"
        );
        let _ = sample(text, name);
    }
}

async fn sql(engine: &Engine, statement: &str) {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS S1F4")
        .await
        .unwrap();
    session.execute_sql("USE S1F4").await.unwrap();
    match session.execute_sql(statement).await.unwrap() {
        QueryOutput::Rows { mut stream, .. } => {
            while let Some(batch) = stream.next().await {
                batch.unwrap();
            }
        }
        QueryOutput::Affected { .. } => {}
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn server_engine_publishes_row_cache_metrics_after_row_reads() {
    let dir = ScratchDir::new("engine");
    let config = dir.config("");
    let server: Arc<Server> = ferrolap_server::run_with(Some(&config)).expect("组装服务");
    let engine = server.engine_handle();
    let before = engine.ops_metrics().render();
    assert_series(&before);
    assert_eq!(
        sample(&before, "ferrolap_row_pk_index_cache_capacity"),
        ferrolap_storage_row::ROW_PK_INDEX_CACHE_ENTRIES as u64,
        "服务组装时应把行存缓存容量写入 gauge"
    );
    assert_eq!(
        sample(&before, "ferrolap_row_page_cache_capacity"),
        ferrolap_storage_row::ROW_PAGE_CACHE_ENTRIES as u64
    );

    sql(
        &engine,
        "CREATE TABLE T (Id INT NOT NULL, V BIGINT) PRIMARY KEY (Id)",
    )
    .await;
    sql(&engine, "INSERT INTO T VALUES (1, 10), (2, 20), (3, 30)").await;
    sql(&engine, "SELECT * FROM T").await;
    let mid = engine.ops_metrics().render();
    let pk_miss = sample(&mid, "ferrolap_row_pk_index_cache_misses_total");
    let page_miss = sample(&mid, "ferrolap_row_page_cache_misses_total");
    assert!(pk_miss >= 1, "{mid}");
    assert!(page_miss >= 1, "{mid}");
    assert!(sample(&mid, "ferrolap_row_pk_index_cache_entries") >= 1);
    assert!(sample(&mid, "ferrolap_row_page_cache_entries") >= 1);

    sql(&engine, "SELECT * FROM T").await;
    sql(&engine, "SELECT * FROM T WHERE Id = 2").await;
    let after = engine.ops_metrics().render();
    assert_series(&after);
    assert!(
        sample(&after, "ferrolap_row_pk_index_cache_hits_total")
            > sample(&mid, "ferrolap_row_pk_index_cache_hits_total"),
        "{after}"
    );
    assert!(
        sample(&after, "ferrolap_row_page_cache_hits_total")
            > sample(&mid, "ferrolap_row_page_cache_hits_total"),
        "{after}"
    );
    server.close();
}

fn http_get(addr: &str, path: &str) -> Option<String> {
    let mut stream = std::net::TcpStream::connect(addr).ok()?;
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .ok()?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut body = String::new();
    let _ = stream.read_to_string(&mut body);
    Some(body)
}

#[test]
fn metrics_endpoint_exposes_eight_row_cache_series() {
    let dir = ScratchDir::new("http");
    let config = dir.config("[mysql]\nport = 0\n[http]\nport = 0\n");
    let mut child = Command::new(env!("CARGO_BIN_EXE_ferrolapd"))
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let seen = Arc::new(std::sync::Mutex::new(String::new()));
    {
        let seen = Arc::clone(&seen);
        std::thread::spawn(move || {
            let mut stdout = stdout;
            let mut buf = [0u8; 1024];
            while let Ok(n) = stdout.read(&mut buf) {
                if n == 0 {
                    break;
                }
                seen.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        });
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let addr = loop {
        let text = seen.lock().unwrap().clone();
        if let Some(addr) = text
            .lines()
            .find_map(|line| line.strip_prefix("http listening "))
        {
            break addr.to_owned();
        }
        assert!(std::time::Instant::now() < deadline, "未就绪: {text}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let mut body = None;
    while std::time::Instant::now() < deadline {
        if let Some(text) = http_get(&addr, "/metrics")
            && text.contains("ferrolap_row_page_cache_capacity 4096")
        {
            body = Some(text);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let _ = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    let _ = child.wait();
    let body = body.expect("/metrics 应返回行存缓存系列");
    assert!(body.starts_with("HTTP/1.1 200"), "{body}");
    assert_series(&body);
    assert_eq!(
        sample(&body, "ferrolap_row_page_cache_capacity"),
        ferrolap_storage_row::ROW_PAGE_CACHE_ENTRIES as u64
    );
}
