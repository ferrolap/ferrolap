//! Runtime smoke tests derived from TPC-H at SF0.01.
//!
//! Results are unofficial, unaudited and cannot be compared with published TPC-H results.
//! Run the ignored smoke test with a cache containing the pinned SQL files. Set
//! `FERROLAP_BENCH_CACHE` to override `~/.cache/ferrolap-bench`. On a connected
//! machine, `FERROLAP_BENCH_FETCH=1` enables curl for missing files. SHA-256
//! verification uses `sha256sum`.

#[path = "tpch/data.rs"]
mod data;
#[path = "tpch/pins.rs"]
mod pins;

use std::env;
use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arrow::array::Int64Array;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::EmbeddedSession;
use ferrolap_testkit::{open_engine, open_session, prepare_runtime_generated_dir};
use futures::TryStreamExt;
use sqllogictest::{DefaultColumnType, Record, parse_file};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

fn cache_dir() -> TestResult<PathBuf> {
    if let Some(cache) = env::var_os("FERROLAP_BENCH_CACHE").filter(|path| !path.is_empty()) {
        return Ok(cache.into());
    }
    let home = env::home_dir().ok_or("home directory unavailable; set FERROLAP_BENCH_CACHE")?;
    Ok(home.join(".cache/ferrolap-bench"))
}

fn sha256(bytes: &[u8]) -> TestResult<String> {
    let mut child = Command::new("sha256sum")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let written = child.stdin.take().expect("piped stdin").write_all(bytes);
    let output = child.wait_with_output()?;
    written?;
    if !output.status.success() {
        return Err(format!("sha256sum failed with {}", output.status).into());
    }
    let output = String::from_utf8(output.stdout)?;
    Ok(output
        .split_whitespace()
        .next()
        .ok_or("empty sha256sum output")?
        .to_owned())
}

fn verified_query(
    path: &Path,
    expected: &str,
    fetch: impl FnOnce() -> TestResult<Vec<u8>>,
) -> TestResult<String> {
    let (bytes, missing) = match fs::read(path) {
        Ok(bytes) => (bytes, false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (fetch()?, true),
        Err(error) => return Err(format!("reading {}: {error}", path.display()).into()),
    };
    let checksum = sha256(&bytes)?;
    if checksum != expected {
        return Err(format!(
            "{}: SHA-256 mismatch (expected {expected}, got {checksum})",
            path.display()
        )
        .into());
    }
    let sql = String::from_utf8(bytes)?;
    if missing {
        let dir = path.parent().expect("cache directory");
        fs::create_dir_all(dir)?;
        let stage = unique_dir(dir)?;
        let pending = stage.join("download");
        let result = fs::write(&pending, &sql).and_then(|()| fs::rename(&pending, path));
        let cleanup = fs::remove_dir_all(stage);
        result?;
        cleanup?;
    }
    Ok(sql)
}

fn download_query(name: &str) -> TestResult<Vec<u8>> {
    if env::var("FERROLAP_BENCH_FETCH").as_deref() != Ok("1") {
        return Err(format!(
            "{name} missing from query cache (online fetch is opt-in via FERROLAP_BENCH_FETCH=1)"
        )
        .into());
    }
    let url = format!(
        "https://raw.githubusercontent.com/apache/datafusion/{}/benchmarks/queries/{name}",
        pins::COMMIT
    );
    let output = Command::new("curl")
        .args([
            "--fail",
            "--silent",
            "--show-error",
            "--max-time",
            "30",
            &url,
        ])
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "{name}: curl failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(output.stdout)
}

fn unique_dir(parent: &Path) -> io::Result<PathBuf> {
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?;
    let dir = parent.join(format!("{}-{}", std::process::id(), time.as_nanos()));
    fs::create_dir(&dir)?;
    Ok(dir)
}

fn smoke_slt(sql: &str) -> TestResult<String> {
    let mut slt = String::new();
    let mut terminated = true;
    // Each statement in the hash-pinned files ends with a semicolon at end of line.
    // SQLLogicTest uses blank lines to delimit records.
    for line in sql.lines().filter(|line| !line.trim().is_empty()) {
        if terminated {
            slt.push_str("statement ok\n");
        }
        writeln!(slt, "{line}")?;
        terminated = line.trim_end().ends_with(';');
        if terminated {
            slt.push('\n');
        }
    }
    if !terminated || slt.is_empty() {
        return Err("expected semicolon-terminated SQL".into());
    }
    Ok(slt)
}

fn generate_slt(cache: &Path, generated: &Path) -> TestResult<Vec<PathBuf>> {
    pins::SHA256
        .iter()
        .enumerate()
        .map(|(index, hash)| {
            let number = index + 1;
            let name = format!("q{number}.sql");
            let sql = verified_query(&cache.join(&name), hash, || download_query(&name))?;
            let path = generated.join(format!("q{number}.slt"));
            fs::write(&path, smoke_slt(&sql)?)?;
            Ok(path)
        })
        .collect()
}

async fn run_slt(session: &EmbeddedSession<'_>, path: &Path) -> TestResult<()> {
    for record in parse_file::<DefaultColumnType>(path)? {
        if let Record::Statement { sql, .. } = record
            && let QueryOutput::Rows { mut stream, .. } = session.execute_sql(&sql).await?
        {
            while stream.try_next().await?.is_some() {}
        }
    }
    Ok(())
}

#[test]
fn verified_query_cache_reuses_valid_bytes_and_rejects_tampering() -> TestResult<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let dir = unique_dir(&prepare_runtime_generated_dir(root)?)?;
    let path = dir.join("synthetic.sql");
    let sql = "SELECT 42;";
    let hash = sha256(sql.as_bytes())?;
    assert!(verified_query(&path, &hash, || Ok(b"other bytes".to_vec())).is_err());
    assert!(!path.exists());
    assert_eq!(
        verified_query(&path, &hash, || Ok(sql.as_bytes().to_vec()))?,
        sql
    );
    assert_eq!(
        verified_query(&path, &hash, || panic!("cache hit fetched"))?,
        sql
    );
    fs::write(&path, "changed")?;
    let error = verified_query(&path, &hash, || panic!("invalid cache entry fetched")).unwrap_err();
    assert!(error.to_string().contains("SHA-256 mismatch"));
    fs::remove_dir_all(dir)?;
    Ok(())
}

#[test]
fn smoke_slt_preserves_statement_order() -> TestResult<()> {
    let slt = smoke_slt("SELECT\n  42;\n\nSELECT 43;\n")?;
    let statements: Vec<_> = sqllogictest::parse::<DefaultColumnType>(&slt)?
        .into_iter()
        .filter_map(|record| match record {
            Record::Statement { sql, .. } => Some(sql),
            _ => None,
        })
        .collect();
    assert_eq!(statements, ["SELECT\n  42;", "SELECT 43;"]);
    assert!(smoke_slt("SELECT 42").is_err());
    Ok(())
}

#[test]
fn sf001_loads_eight_tables_under_row_budget() -> TestResult<()> {
    // The debug SF0.01 load needs more stack than the test harness thread provides.
    // A current-thread runtime polls the load future on this larger stack.
    thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| error.to_string())?;
            runtime
                .block_on(assert_sf001_table_counts())
                .map_err(|error| error.to_string())
        })?
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    Ok(())
}

async fn assert_sf001_table_counts() -> TestResult<()> {
    let engine = open_engine();
    let session = open_session(&engine);
    let tables = data::load_sf001(&session).await?;
    assert_eq!(tables.len(), 8);
    assert!(tables.iter().map(|(_, count)| count).sum::<usize>() <= 100_000);
    for (table, count) in tables {
        assert!(count > 0, "{table}");
        let QueryOutput::Rows { mut stream, .. } = session
            .execute_sql(&format!("SELECT count(*) FROM {table}"))
            .await?
        else {
            panic!("expected count from {table}")
        };
        let batch = stream.try_next().await?.expect("count result");
        let actual = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(actual, count as i64, "{table}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires the runtime query cache; execution smoke only, without reference result comparison"]
async fn sf001_pinned_query_smoke() -> TestResult<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let generated = prepare_runtime_generated_dir(root)?.join("tpch-sf0.01");
    fs::create_dir_all(&generated)?;
    let files = generate_slt(&cache_dir()?, &unique_dir(&generated)?)?;
    assert_eq!(files.len(), 22);

    let engine = open_engine();
    let session = open_session(&engine);
    data::load_sf001(&session).await?;
    let mut failures = Vec::new();
    for (index, path) in files.iter().enumerate() {
        let number = index + 1;
        let start = Instant::now();
        let result = run_slt(&session, path).await;
        eprintln!("q{number}: {:?}", start.elapsed());
        if let Err(error) = result {
            failures.push(format!("q{number}: {error}"));
        }
    }
    if !failures.is_empty() {
        return Err(failures.join("\n").into());
    }
    Ok(())
}
