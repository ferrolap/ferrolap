//! S1-F5：HSAP v1 热缓存点查 SQL 端到端回归（经 EmbeddedSession）。
//!
//! 设计依据：docs/design/phase1-batch9-slices.md §2。
//! 默认引擎使用 memory 后端；本测试验证单点等值、IN 100、IN 1000
//! （含混合缺失键）的 EXPLAIN 均出现 PointLookupExec 且不出现全表
//! TableScan，返回行内容与确定性基线完全一致，并在预热后重复执行
//! 三档负载，校验结果稳定。绝对毫秒数不作为硬断言。

use std::collections::{HashMap, HashSet};

use std::time::Instant;

use arrow::array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{EmbeddedSession, Engine};
use futures::StreamExt;

// 默认 Engine::open() 使用 memory 后端，MemEngine 每个数据行占一个文件，
// 10,000 行加 1 个索引文件会超过 max_files_per_table = 10,000 而被拒绝写入，
// 因此 SQL 端到端无法写入 10,000 行；为控制 debug 构建下默认回归的耗时，SQL 端到端取 2,000 行。10,000 行口径由
// 存储层回归 crates/ferrolap-storage-row/tests/s1f5_point_lookup_hot_cache_slo.rs 覆盖。
const ROWS: i64 = 2_000;
const WORKING_SET: usize = 1_000;
// SQL 端到端每次请求都要经过解析、规划与执行，debug 构建下单次点查约
// 百毫秒量级，重复次数少于存储层回归的 1,000 / 50 / 20 次；三档负载、
// 混合缺失键与 EXPLAIN 校验都保留。完整请求次数由存储层回归执行。
const POINT_REQUESTS: usize = 20;
const IN100_REQUESTS: usize = 5;
const IN1000_REQUESTS: usize = 3;
const SEED: u64 = 0x5F5_2026_1225;

#[derive(Clone, Debug)]
struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

const STATUSES: [&str; 3] = ["O", "F", "P"];
const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];

/// 与存储层回归相同口径的窄行：(o_custkey, status, totalprice, priority, clerk, comment)。
#[derive(Clone, Debug, PartialEq)]
struct OrderRow {
    custkey: i64,
    status: &'static str,
    totalprice: f64,
    priority: &'static str,
    clerk: String,
    comment: String,
}

fn generate_orders(rows: i64) -> Vec<OrderRow> {
    (1..=rows)
        .map(|k| {
            let mut rng = Lcg::new(SEED ^ (k as u64).wrapping_mul(0xD1B5_4A32_D192_ED03));
            let custkey = 1 + rng.below(rows as u64 / 2 + 1) as i64;
            let status = STATUSES[rng.below(3) as usize];
            let totalprice = (1_000 + rng.below(40_000_000)) as f64 / 100.0;
            let _orderdate = rng.below(2_406);
            let priority = PRIORITIES[rng.below(5) as usize];
            let clerk = format!("Clerk#{:09}", 1 + rng.below(1_000));
            let comment = format!("c{:016x}{:08x}", rng.next_u64(), rng.below(1 << 32));
            OrderRow {
                custkey,
                status,
                totalprice,
                priority,
                clerk,
                comment,
            }
        })
        .collect()
}

fn working_set(rows: i64, size: usize, seed: u64) -> Vec<i64> {
    let mut all: Vec<i64> = (1..=rows).collect();
    let mut rng = Lcg::new(seed);
    for i in (1..all.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        all.swap(i, j);
    }
    all.truncate(size);
    all
}

/// 生成一次请求的键：无重复；批量请求前 99% 的位置取自工作集，
/// 其余位置放缺失键与工作集外的已存在键。
fn request_keys(
    rng: &mut Lcg,
    n: usize,
    rows: i64,
    working: &[i64],
    lookup: &HashSet<i64>,
) -> Vec<i64> {
    let mut seen = HashSet::with_capacity(n);
    let mut keys = Vec::with_capacity(n);
    let in_quota = if n == 1 { 1 } else { (n * 99).div_ceil(100) };
    while keys.len() < n {
        let slot = keys.len();
        let key = if n == 1 {
            if rng.below(1_000) < 990 {
                working[rng.below(working.len() as u64) as usize]
            } else {
                rows + 1 + rng.below(rows as u64) as i64
            }
        } else if slot < in_quota {
            working[rng.below(working.len() as u64) as usize]
        } else if (slot - in_quota) % 2 == 0 {
            rows + 1 + rng.below(rows as u64) as i64
        } else {
            loop {
                let k = 1 + rng.below(rows as u64) as i64;
                if !lookup.contains(&k) {
                    break k;
                }
            }
        };
        if seen.insert(key) {
            keys.push(key);
        }
    }
    keys
}

async fn batches(session: &EmbeddedSession<'_>, sql: &str) -> Vec<RecordBatch> {
    match session.execute_sql(sql).await.unwrap() {
        QueryOutput::Rows { mut stream, .. } => {
            let mut out = Vec::new();
            while let Some(batch) = stream.next().await {
                out.push(batch.unwrap());
            }
            out
        }
        QueryOutput::Affected { .. } => panic!("期望返回行：{sql}"),
    }
}

async fn explain_text(session: &EmbeddedSession<'_>, sql: &str) -> String {
    let result = batches(session, sql).await;
    let mut lines = Vec::new();
    for batch in &result {
        let kinds = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let plans = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..plans.len() {
            lines.push(format!("{}	{}", kinds.value(row), plans.value(row)));
        }
    }
    lines.join("\n")
}

/// 收集 SELECT 结果，按 o_orderkey 建映射。
async fn query_rows(
    session: &EmbeddedSession<'_>,
    sql: &str,
) -> HashMap<i64, (i64, String, f64, String, String, String)> {
    let mut out = HashMap::new();
    for batch in batches(session, sql).await {
        let key = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let cust = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let status = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let price = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let priority = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let clerk = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let comment = batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let prev = out.insert(
                key.value(i),
                (
                    cust.value(i),
                    status.value(i).to_owned(),
                    price.value(i),
                    priority.value(i).to_owned(),
                    clerk.value(i).to_owned(),
                    comment.value(i).to_owned(),
                ),
            );
            assert!(prev.is_none(), "主键 {} 重复返回", key.value(i));
        }
    }
    out
}

fn expected(
    baseline: &[OrderRow],
    keys: &[i64],
) -> HashMap<i64, (i64, String, f64, String, String, String)> {
    let mut out = HashMap::new();
    for &k in keys {
        if k >= 1 && k <= baseline.len() as i64 {
            let r = &baseline[(k - 1) as usize];
            out.insert(
                k,
                (
                    r.custkey,
                    r.status.to_owned(),
                    r.totalprice,
                    r.priority.to_owned(),
                    r.clerk.to_owned(),
                    r.comment.to_owned(),
                ),
            );
        }
    }
    out
}

const PROJECTION: &str =
    "o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderpriority, o_clerk, o_comment";

fn select_sql(keys: &[i64]) -> String {
    if keys.len() == 1 {
        format!(
            "SELECT {PROJECTION} FROM orders WHERE o_orderkey = {}",
            keys[0]
        )
    } else {
        let list = keys
            .iter()
            .map(|k| k.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        format!("SELECT {PROJECTION} FROM orders WHERE o_orderkey IN ({list})")
    }
}

/// EXPLAIN 同时输出 logical_plan 与 physical_plan 两行。logical_plan 是
/// 优化前的逻辑计划，其中的 TableScan 只是表引用节点；是否全表扫描要看
/// physical_plan。因此断言 physical_plan 含 PointLookupExec 且不含 TableScan。
fn assert_point_plan(plan: &str, sql: &str) {
    let physical: Vec<&str> = plan
        .lines()
        .skip_while(|l| !l.starts_with("physical_plan\t"))
        .collect();
    assert!(
        !physical.is_empty(),
        "{sql} 的 EXPLAIN 缺少 physical_plan：\n{plan}"
    );
    let physical = physical.join("\n");
    assert!(
        physical.contains("PointLookupExec"),
        "{sql} 应走 PointLookupExec，实际计划：\n{plan}"
    );
    assert!(
        !physical.contains("TableScan"),
        "{sql} 的物理计划不应出现全表 TableScan，实际计划：\n{plan}"
    );
}

async fn load(session: &EmbeddedSession<'_>, baseline: &[OrderRow]) {
    session.execute_sql("CREATE DATABASE s1f5").await.unwrap();
    session.execute_sql("USE s1f5").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (o_orderkey BIGINT NOT NULL, o_custkey BIGINT NOT NULL, \
             o_orderstatus VARCHAR(1) NOT NULL, o_totalprice DOUBLE NOT NULL, \
             o_orderdate DATE NOT NULL, o_orderpriority VARCHAR(15) NOT NULL, \
             o_clerk VARCHAR(15) NOT NULL, o_shippriority INT NOT NULL, \
             o_comment VARCHAR(79) NOT NULL) PRIMARY KEY (o_orderkey) \
             PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    for (chunk_idx, chunk) in baseline.chunks(10_000).enumerate() {
        let values = chunk
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let k = (chunk_idx * 10_000 + i) as i64 + 1;
                let day = 1 + (k % 28);
                format!(
                    "({k}, {}, '{}', {}, '1995-01-{day:02}', '{}', '{}', 0, '{}')",
                    r.custkey, r.status, r.totalprice, r.priority, r.clerk, r.comment
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        session
            .execute_sql(&format!("INSERT INTO orders VALUES {values}"))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_point_lookup_explain_and_results_match_baseline() {
    let started = Instant::now();
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let baseline = generate_orders(ROWS);
    load(&session, &baseline).await;

    let count = query_count(&session, "SELECT COUNT(*) FROM orders").await;
    assert_eq!(count, ROWS);

    let working = working_set(ROWS, WORKING_SET, SEED);
    let lookup: HashSet<i64> = working.iter().copied().collect();

    // 预热 serving 路径（memory 后端数据常驻内存，这里保证计划与执行路径已就绪）。
    for chunk in working.chunks(1_000) {
        let sql = select_sql(chunk);
        let got = query_rows(&session, &sql).await;
        assert_eq!(got, expected(&baseline, chunk));
    }

    let mut rng = Lcg::new(SEED ^ 11);
    let mut checked = 0usize;
    let mut saw_missing = [false; 3];
    for (idx, (n, requests)) in [
        (1usize, POINT_REQUESTS),
        (100, IN100_REQUESTS),
        (1000, IN1000_REQUESTS),
    ]
    .into_iter()
    .enumerate()
    {
        for i in 0..requests {
            let keys = request_keys(&mut rng, n, ROWS, &working, &lookup);
            assert_eq!(keys.iter().collect::<HashSet<_>>().len(), keys.len());
            if keys.iter().any(|k| *k > ROWS) {
                saw_missing[idx] = true;
            }
            let sql = select_sql(&keys);
            // EXPLAIN 只对每档前若干条执行，控制默认回归耗时。
            if i < 3 || (n == 1 && keys[0] > ROWS) {
                let plan = explain_text(&session, &format!("EXPLAIN {sql}")).await;
                assert_point_plan(&plan, &sql);
            }
            let got = query_rows(&session, &sql).await;
            assert_eq!(got, expected(&baseline, &keys), "{sql}");
            checked += 1;
        }
    }
    assert_eq!(checked, POINT_REQUESTS + IN100_REQUESTS + IN1000_REQUESTS);

    // 显式覆盖缺失键：单点缺失、IN 全部缺失、IN 混合缺失。
    let missing_point = vec![ROWS + 7];
    let sql = select_sql(&missing_point);
    assert_point_plan(
        &explain_text(&session, &format!("EXPLAIN {sql}")).await,
        &sql,
    );
    assert!(query_rows(&session, &sql).await.is_empty());

    let mut mixed: Vec<i64> = working[..50].to_vec();
    mixed.extend((0..50).map(|i| ROWS + 100 + i));
    let sql = select_sql(&mixed);
    assert_point_plan(
        &explain_text(&session, &format!("EXPLAIN {sql}")).await,
        &sql,
    );
    let got = query_rows(&session, &sql).await;
    assert_eq!(got.len(), 50);
    assert_eq!(got, expected(&baseline, &mixed));

    let mut mixed1000: Vec<i64> = working[..990].to_vec();
    mixed1000.extend((0..10).map(|i| ROWS + 500 + i));
    assert_eq!(mixed1000.len(), 1000);
    let sql = select_sql(&mixed1000);
    assert_point_plan(
        &explain_text(&session, &format!("EXPLAIN {sql}")).await,
        &sql,
    );
    let got = query_rows(&session, &sql).await;
    assert_eq!(got.len(), 990);
    assert_eq!(got, expected(&baseline, &mixed1000));

    let all_missing: Vec<i64> = (0..100).map(|i| ROWS + 1_000 + i).collect();
    let sql = select_sql(&all_missing);
    assert_point_plan(
        &explain_text(&session, &format!("EXPLAIN {sql}")).await,
        &sql,
    );
    assert!(query_rows(&session, &sql).await.is_empty());

    println!(
        "S1F5_E2E checked={checked} missing_seen={saw_missing:?} elapsed_ms={:.1}",
        started.elapsed().as_secs_f64() * 1e3
    );
}

async fn query_count(session: &EmbeddedSession<'_>, sql: &str) -> i64 {
    let result = batches(session, sql).await;
    result[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn sql_point_lookup_is_repeatable_after_warmup() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let baseline = generate_orders(1_000);
    load(&session, &baseline).await;
    let working = working_set(1_000, 200, SEED);
    for _ in 0..2 {
        for &k in &working {
            let sql = select_sql(&[k]);
            assert_eq!(query_rows(&session, &sql).await, expected(&baseline, &[k]));
        }
    }
    let plan = explain_text(&session, &format!("EXPLAIN {}", select_sql(&[working[0]]))).await;
    assert_point_plan(&plan, "repeat");
}
