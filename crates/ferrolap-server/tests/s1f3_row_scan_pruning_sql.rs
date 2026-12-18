//! S1-F3 行存扫描主键谓词裁剪、Hash 分桶裁剪与 `LIMIT` 早停的 SQL / `EXPLAIN` 端到端验收。
//!
//! 设计依据：docs/design/phase1-batch6-slices.md §2.4。

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::util::display::array_value_to_string;
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::Engine;
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, bucket_id};
use futures::StreamExt;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1f3-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn config(&self) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        let body = format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n",
            self.data().display()
        );
        fs::write(&path, body).unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start(config: &Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}

async fn sql(engine: &Engine, query: &str) -> Vec<Vec<String>> {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS S1F3")
        .await
        .unwrap();
    session.execute_sql("USE S1F3").await.unwrap();
    match session.execute_sql(query).await.unwrap() {
        QueryOutput::Affected { rows, .. } => vec![vec![rows.to_string()]],
        QueryOutput::Rows { mut stream, .. } => {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                for row in 0..batch.num_rows() {
                    rows.push(
                        batch
                            .columns()
                            .iter()
                            .map(|col| {
                                if col.is_null(row) {
                                    "NULL".to_owned()
                                } else {
                                    array_value_to_string(col, row).unwrap()
                                }
                            })
                            .collect(),
                    );
                }
            }
            rows
        }
    }
}

fn sample_values_per_bucket(buckets: u32) -> Vec<i64> {
    let mut found: BTreeMap<u32, i64> = BTreeMap::new();
    for v in 1i64..10_000 {
        let b = bucket_id(BUCKET_SCHEME_V1, &[BucketValue::Int64(v)], buckets).unwrap();
        found.entry(b).or_insert(v);
        if found.len() == buckets as usize {
            break;
        }
    }
    assert_eq!(found.len(), buckets as usize);
    (0..buckets).map(|b| found[&b]).collect()
}

#[tokio::test]
async fn sql_explain_bucket_pruning_pk_pushdown_and_limit_e2e() {
    let dir = ScratchDir::new("e2e");
    let config = dir.config();
    let server = start(&config);
    let engine = server.engine_handle();

    sql(
        &engine,
        "CREATE TABLE PkBucketT (pk BIGINT NOT NULL, tenant BIGINT NOT NULL, val BIGINT NOT NULL)          PRIMARY KEY (pk) DISTRIBUTED BY HASH (tenant) BUCKETS 4",
    )
    .await;

    let rep = sample_values_per_bucket(4);
    // 写入覆盖 4 个 bucket 的数据，每个 bucket 产生一个独立 RowSegment。
    let mut values_sql = Vec::new();
    for (b, &tenant) in rep.iter().enumerate() {
        for j in 0..5i64 {
            let pk = (b as i64) * 100 + j;
            let val = if b == 3 && j >= 2 { 99 } else { pk };
            values_sql.push(format!("({pk}, {tenant}, {val})"));
        }
    }
    sql(
        &engine,
        &format!("INSERT INTO PkBucketT VALUES {}", values_sql.join(", ")),
    )
    .await;

    // 1) EXPLAIN 分桶裁剪：WHERE tenant = rep[2] 应把 4 个段裁剪为 2 个（保留 bucket 0 与 bucket 2）。
    let explain_bucket = sql(
        &engine,
        &format!(
            "EXPLAIN SELECT pk, val FROM PkBucketT WHERE tenant = {}",
            rep[2]
        ),
    )
    .await
    .concat()
    .join(
        "
",
    );
    assert!(
        explain_bucket.contains("StorageScanExec"),
        "{explain_bucket}"
    );
    assert!(
        explain_bucket.contains("files=2/4"),
        "期望 EXPLAIN 显示 files=2/4（保留 bucket 0 与目标 bucket 2），实际:
{explain_bucket}"
    );
    let rows_b2 = sql(
        &engine,
        &format!(
            "SELECT pk, val FROM PkBucketT WHERE tenant = {} ORDER BY pk",
            rep[2]
        ),
    )
    .await;
    assert_eq!(
        rows_b2,
        vec![
            vec!["200", "200"],
            vec!["201", "201"],
            vec!["202", "202"],
            vec!["203", "203"],
            vec!["204", "204"],
        ]
    );

    // 2) EXPLAIN 单列主键范围下推：应回报 pushdown=[Inexact, Inexact] 并返回准确结果。
    let explain_pk = sql(
        &engine,
        "EXPLAIN SELECT pk, val FROM PkBucketT WHERE pk >= 100 AND pk <= 102",
    )
    .await
    .concat()
    .join(
        "
",
    );
    assert!(
        explain_pk.contains("Inexact"),
        "期望单列主键范围谓词回报 Inexact，实际:
{explain_pk}"
    );
    let rows_pk = sql(
        &engine,
        "SELECT pk, val FROM PkBucketT WHERE pk >= 100 AND pk <= 102 ORDER BY pk",
    )
    .await;
    assert_eq!(
        rows_pk,
        vec![vec!["100", "100"], vec!["101", "101"], vec!["102", "102"]]
    );

    // 3) 无谓词 LIMIT 3 与带非主键 WHERE val = 99 LIMIT 3 均返回正确行数。
    let lim_no_where = sql(&engine, "SELECT pk FROM PkBucketT LIMIT 3").await;
    assert_eq!(lim_no_where.len(), 3);

    let lim_with_where = sql(
        &engine,
        "SELECT pk, val FROM PkBucketT WHERE val = 99 ORDER BY pk LIMIT 3",
    )
    .await;
    assert_eq!(
        lim_with_where,
        vec![vec!["302", "99"], vec!["303", "99"], vec!["304", "99"]]
    );

    server.close();
}
