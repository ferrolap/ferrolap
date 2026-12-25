//! DataFusion 55.3.0 的两条正确性回归。
//!
//! 数据和 SQL 都是本仓库自拟的。行数先按算术算出，再与大内存执行对照。

use std::panic::AssertUnwindSafe;
use std::time::Duration;

use arrow::array::Array;
use arrow::util::display::array_value_to_string;
use ferrolap_protocol::QueryOutput;
use futures::{FutureExt, StreamExt};

use super::{DataFusionExecutor, EmbeddedSession, Engine};

const AMPLE_BYTES: usize = 1 << 20;
const TIGHT_BYTES: usize = 8 << 10;
const PARTITIONS: usize = 4;

fn engine(bytes: usize) -> Engine {
    let mut engine = Engine::open();
    engine.executor =
        DataFusionExecutor::with_memory_limit(bytes).with_target_partitions(PARTITIONS);
    engine
}

enum Outcome {
    Rows { names: Vec<String>, body: String },
    Failed(String),
    Panic(String),
    TimedOut,
}

async fn run(bytes: usize, sql: &str) -> Outcome {
    let engine = engine(bytes);
    let session = engine.open_embedded_session();
    let fut = AssertUnwindSafe(session.execute_sql(sql)).catch_unwind();
    match tokio::time::timeout(Duration::from_secs(30), fut).await {
        Err(_) => Outcome::TimedOut,
        Ok(Err(payload)) => Outcome::Panic(panic_message(payload)),
        Ok(Ok(Err(error))) => Outcome::Failed(error.to_string()),
        Ok(Ok(Ok(output))) => outcome_rows(output).await,
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_owned();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "非字符串 panic".to_owned()
}

async fn outcome_rows(output: QueryOutput) -> Outcome {
    let QueryOutput::Rows { schema, mut stream } = output else {
        return Outcome::Failed("非结果集".to_owned());
    };
    let names = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut lines = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = match batch {
            Ok(batch) => batch,
            Err(error) => return Outcome::Failed(format!("流错误: {error}")),
        };
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| {
                    if column.is_null(row) {
                        "NULL".to_owned()
                    } else {
                        array_value_to_string(column, row).unwrap_or_else(|error| error.to_string())
                    }
                })
                .collect();
            lines.push(cells.join("\t"));
        }
    }
    Outcome::Rows {
        names,
        body: if lines.is_empty() {
            "(空)".to_owned()
        } else {
            lines.join("\n")
        },
    }
}

async fn rows_of(session: &EmbeddedSession<'_>, sql: &str) -> Outcome {
    match session.execute_sql(sql).await {
        Ok(output) => outcome_rows(output).await,
        Err(error) => Outcome::Failed(error.to_string()),
    }
}

fn body_of(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Rows { body, .. } => body.clone(),
        Outcome::Failed(message) => format!("ERR {message}"),
        Outcome::Panic(message) => format!("panic {message}"),
        Outcome::TimedOut => "超时".to_owned(),
    }
}

fn names_of(outcome: &Outcome) -> Vec<String> {
    match outcome {
        Outcome::Rows { names, .. } => names.clone(),
        _ => Vec::new(),
    }
}

/// 内连接匹配数、左连接总行数、未匹配左行数、匹配行上 `y` 的和。
fn inequality_join(xs: i64, ys: i64) -> (i64, i64, i64, i64) {
    let mut matched = 0i64;
    let mut y_sum = 0i64;
    let mut unmatched = 0i64;
    for x in 1..=xs {
        let mut hits = 0i64;
        for y in 1..=ys {
            if x < y {
                hits += 1;
                y_sum += y;
            }
        }
        if hits == 0 {
            unmatched += 1;
        }
        matched += hits;
    }
    (matched, matched + unmatched, unmatched, y_sum)
}

fn assert_rows(outcome: &Outcome, expected: &str, context: &str) {
    assert_eq!(body_of(outcome), expected, "{context}");
}

fn assert_exhausted(outcome: &Outcome, context: &str) {
    let Outcome::Failed(message) = outcome else {
        panic!("{context}: 应返回资源耗尽，实际 {}", body_of(outcome));
    };
    assert!(
        message.starts_with("resource exhausted: query memory limit exceeded"),
        "{context}: {message}"
    );
    assert!(
        !message.contains("NestedLoopJoin") && !message.contains("HashJoin"),
        "{context}: 错误信息不应包含算子名 {message}"
    );
}

fn leading_ws(line: &str) -> usize {
    line.chars().take_while(|c| c.is_whitespace()).count()
}

/// 每个 `NestedLoopJoinExec` 的左子节点必须是构建侧守卫。
/// 规则若被后续优化拆掉，或升级后不再套上，这里会失败。
fn assert_nlj_left_is_guard(plan: &str, context: &str) {
    let lines: Vec<&str> = plan
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let mut found = false;
    for (index, line) in lines.iter().enumerate() {
        if !line.contains("NestedLoopJoinExec") {
            continue;
        }
        found = true;
        let next = lines.get(index + 1).copied().unwrap_or("");
        assert!(
            leading_ws(next) > leading_ws(line) && next.contains("NljBuildExhaustionGuard"),
            "{context}: NestedLoopJoinExec 的左子节点应是 NljBuildExhaustionGuard\n{plan}"
        );
    }
    assert!(found, "{context}: 计划里没有 NestedLoopJoinExec\n{plan}");
}

async fn plan(sql: &str) -> String {
    body_of(&run(AMPLE_BYTES, &format!("EXPLAIN {sql}")).await)
}

#[tokio::test]
async fn order_by_alias_sorts_by_the_output_column() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // 输出 price = 12 - 输入 price。升序是 9→3，然后 4→8。
    // 子查询没有别名时，输入列保持未限定，55.3.0 会按输入 price 排序。
    let queries = [
        "SELECT price AS old_price, 12 - price AS price \
         FROM (SELECT 4 AS price UNION ALL SELECT 9) ORDER BY price",
        "SELECT price AS old_price, 12 - price AS price \
         FROM (SELECT 4 AS price UNION ALL SELECT 9) ORDER BY 2",
        "SELECT price AS old_price, 12 - price AS price \
         FROM (SELECT 4 AS price UNION ALL SELECT 9) t ORDER BY price",
        "SELECT price AS old_price, 12 - price AS price \
         FROM (SELECT 4 AS price UNION ALL SELECT 9) t ORDER BY 2",
    ];
    for sql in queries {
        let got = rows_of(&session, sql).await;
        assert_eq!(names_of(&got), ["old_price", "price"], "{sql}");
        assert_rows(&got, "9\t3\n4\t8", sql);
    }
}

#[tokio::test]
async fn group_by_order_by_alias_sorts_by_the_output_column() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // 输入 4 出现两次，分组后仍是两行。排序键是输出列 12 - price。
    let queries = [
        "SELECT price AS old_price, 12 - price AS price \
         FROM (SELECT 4 AS price UNION ALL SELECT 9 UNION ALL SELECT 4) \
         GROUP BY price ORDER BY price",
        "SELECT price AS old_price, 12 - price AS price \
         FROM (SELECT 4 AS price UNION ALL SELECT 9 UNION ALL SELECT 4) \
         GROUP BY price ORDER BY 2",
    ];
    for sql in queries {
        let got = rows_of(&session, sql).await;
        assert_eq!(names_of(&got), ["old_price", "price"], "{sql}");
        assert_rows(&got, "9\t3\n4\t8", sql);
    }
}

#[tokio::test]
async fn values_swapped_names_sort_by_the_output_column() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // 输出 column1 是原来的第二列 40、15、28。升序应为 15、28、40。
    let bare = "SELECT column1 AS column2, column2 AS column1 \
         FROM (VALUES (3, 40), (7, 15), (5, 28)) ORDER BY column1";
    let aliased = "SELECT column1 AS column2, column2 AS column1 \
         FROM (VALUES (3, 40), (7, 15), (5, 28)) v ORDER BY column1";
    for sql in [bare, aliased] {
        let got = rows_of(&session, sql).await;
        assert_eq!(names_of(&got), ["column2", "column1"], "{sql}");
        assert_rows(&got, "7\t15\n5\t28\n3\t40", sql);
    }
}

#[tokio::test]
async fn order_by_alias_on_a_join_does_not_fail_when_both_sides_share_the_name() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // 别名只是限定列，ORDER BY 也没用到它。两侧都有 name，不能报歧义。
    let qualified = "SELECT a.name AS name \
         FROM (SELECT 1 AS id, 'b' AS name UNION ALL SELECT 2, 'a') a \
         JOIN (SELECT 1 AS id, 'z' AS name UNION ALL SELECT 2, 'y') b \
         ON a.id = b.id ORDER BY a.id";
    let got = rows_of(&session, qualified).await;
    assert_eq!(names_of(&got), ["name"], "{qualified}");
    assert_rows(&got, "b\na", qualified);

    // ORDER BY 未限定输出名。连接键相等，行序按 id。
    let by_output = "SELECT a.id AS id, b.v AS v \
         FROM (SELECT 2 AS id, 1 AS v UNION ALL SELECT 1, 9) a \
         JOIN (SELECT 2 AS id, 7 AS v UNION ALL SELECT 1, 3) b \
         ON a.id = b.id ORDER BY id";
    let got = rows_of(&session, by_output).await;
    assert_eq!(names_of(&got), ["id", "v"], "{by_output}");
    assert_rows(&got, "1\t3\n2\t7", by_output);

    // 自连接：x.n AS n，两侧都有 n。按输出列 n 排序。
    let self_join = "SELECT x.n AS n, y.n AS other \
         FROM (SELECT 1 AS id, 10 AS n UNION ALL SELECT 2, 30) x \
         JOIN (SELECT 1 AS id, 20 AS n UNION ALL SELECT 2, 40) y \
         ON x.id = y.id ORDER BY n";
    let got = rows_of(&session, self_join).await;
    assert_eq!(
        names_of(&got),
        ["n", "other"],
        "{self_join}\n{}",
        body_of(&got)
    );
    assert_rows(&got, "10\t20\n30\t40", self_join);

    // 两侧都有 id，输出 id 是 10 - a.id。歧义也算遮蔽，应按输出列排序：8 然后 9。
    let shadowed = "SELECT 10 - a.id AS id, b.v AS v \
         FROM (SELECT 1 AS id UNION ALL SELECT 2) a \
         JOIN (SELECT 1 AS id, 3 AS v UNION ALL SELECT 2, 7) b \
         ON a.id = b.id ORDER BY id";
    let got = rows_of(&session, shadowed).await;
    assert_eq!(names_of(&got), ["id", "v"], "{shadowed}");
    assert_rows(&got, "8\t7\n9\t3", shadowed);
}

#[tokio::test]
async fn correlated_subquery_order_by_alias_limit_uses_the_output_column() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE order_alias_corr",
        "USE order_alias_corr",
        "CREATE TABLE t (id INT, v INT)",
        "INSERT INTO t VALUES (1, 4), (2, 9), (3, 8)",
    ] {
        session
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    // 子查询按输出 price 取 LIMIT 1，得到 3。关联条件 3 + v = 12 只留下 v = 9。
    // 若按输入 price 排序，LIMIT 1 得到 8，会留下 v = 4。
    let sql = "SELECT a.id AS id FROM t a WHERE EXISTS ( \
         SELECT 1 FROM ( \
           SELECT price AS old_price, 12 - price AS price \
           FROM (SELECT 4 AS price UNION ALL SELECT 9) s \
           ORDER BY price LIMIT 1 \
         ) ranked WHERE ranked.price + a.v = 12 \
       ) ORDER BY a.id";
    let got = rows_of(&session, sql).await;
    assert_eq!(names_of(&got), ["id"], "{sql}\n{}", body_of(&got));
    assert_rows(&got, "2", sql);
    let explained = body_of(&rows_of(&session, &format!("EXPLAIN {sql}")).await);
    assert!(
        explained.contains(ORDER_OUTPUT_ALIAS),
        "关联子查询应抬升 ORDER BY\n{explained}"
    );

    // 限定输入列，不抬升，按输入 price 取到 8，留下 id = 1。
    let qualified = "SELECT a.id AS id FROM t a WHERE EXISTS ( \
         SELECT 1 FROM ( \
           SELECT price AS old_price, 12 - price AS price \
           FROM (SELECT 4 AS price UNION ALL SELECT 9) s \
           ORDER BY s.price LIMIT 1 \
         ) ranked WHERE ranked.price + a.v = 12 \
       ) ORDER BY a.id";
    let got = rows_of(&session, qualified).await;
    assert_eq!(names_of(&got), ["id"], "{qualified}\n{}", body_of(&got));
    assert_rows(&got, "1", qualified);
    let explained = body_of(&rows_of(&session, &format!("EXPLAIN {qualified}")).await);
    assert!(
        !explained.contains(ORDER_OUTPUT_ALIAS),
        "限定 ORDER BY 不应抬升\n{explained}"
    );
}

#[tokio::test]
async fn order_by_does_not_lift_unless_the_key_is_only_output_columns() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // 这些查询都有同名别名，但不应包进 __ferrolap_order_out。
    let cases: &[(&str, &str, &str, &[&str])] = &[
        (
            "限定输入列",
            "SELECT price AS old_price, 12 - price AS price \
             FROM (SELECT 4 AS price UNION ALL SELECT 9) s ORDER BY s.price",
            "4\t8\n9\t3",
            &["old_price", "price"],
        ),
        (
            "函数",
            "SELECT price AS old_price, 12 - price AS price \
             FROM (SELECT 4 AS price UNION ALL SELECT 9) s ORDER BY abs(price)",
            "9\t3\n4\t8",
            &["old_price", "price"],
        ),
        (
            "输出里没有的输入列",
            "SELECT 12 - price AS price \
             FROM (SELECT 4 AS price, 2 AS extra UNION ALL SELECT 9, 1) s ORDER BY extra",
            "3\n8",
            &["price"],
        ),
        (
            "UNION",
            "SELECT price AS old_price, 12 - price AS price \
             FROM (SELECT 4 AS price UNION ALL SELECT 9) \
             UNION ALL SELECT 1 AS old_price, 2 AS price ORDER BY price",
            "1\t2\n9\t3\n4\t8",
            &["old_price", "price"],
        ),
        (
            "外层通配",
            "SELECT * FROM ( \
               SELECT price AS old_price, 12 - price AS price \
               FROM (SELECT 4 AS price UNION ALL SELECT 9) \
             ) t ORDER BY price",
            "9\t3\n4\t8",
            &["old_price", "price"],
        ),
    ];
    for (label, sql, body, names) in cases {
        let got = rows_of(&session, sql).await;
        let expected_names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(
            names_of(&got),
            expected_names,
            "{label}: {sql}\n{}",
            body_of(&got)
        );
        assert_rows(&got, body, label);
        let explained = plan(sql).await;
        assert!(
            !explained.contains(ORDER_OUTPUT_ALIAS),
            "{label} 不应抬升 ORDER BY\n{explained}"
        );
    }
    // 输出名重复时不能抬升。DataFusion 要求投影名唯一，查询应失败，且失败信息里没有抬升别名。
    let duplicate = "SELECT price AS a, 12 - price AS a \
         FROM (SELECT 4 AS price UNION ALL SELECT 9) ORDER BY 1";
    let message = body_of(&rows_of(&session, duplicate).await);
    assert!(
        message.contains("unique expression names"),
        "{duplicate}\n{message}"
    );
    assert!(
        !message.contains(ORDER_OUTPUT_ALIAS),
        "{duplicate}\n{message}"
    );
}

const ORDER_OUTPUT_ALIAS: &str = "__ferrolap_order_out";

#[tokio::test]
async fn nested_loop_join_under_tight_memory_does_not_change_row_counts() {
    let xs = 8_000i64;
    let ys = 4i64;
    let (inner, left_rows, unmatched, y_sum) = inequality_join(xs, ys);
    let cross_n = xs * ys;

    let cross = format!(
        "SELECT COUNT(*) AS n FROM generate_series(1, {xs}) AS a(x) \
         CROSS JOIN generate_series(1, {ys}) AS b(y)"
    );
    let theta = format!(
        "SELECT COUNT(*) AS n FROM generate_series(1, {xs}) AS a(x) \
         JOIN generate_series(1, {ys}) AS b(y) ON a.x < b.y"
    );
    let left = format!(
        "SELECT COUNT(*) AS rows, \
         SUM(CASE WHEN b.y IS NULL THEN 1 ELSE 0 END) AS unmatched, \
         SUM(CASE WHEN b.y IS NULL THEN 0 ELSE b.y END) AS y_sum \
         FROM generate_series(1, {xs}) AS a(x) \
         LEFT JOIN generate_series(1, {ys}) AS b(y) ON a.x < b.y"
    );

    let cross_plan = plan(&cross).await;
    let theta_plan = plan(&theta).await;
    let left_plan = plan(&left).await;
    // 55.3.0 把没有过滤条件的 CROSS JOIN 规划成 CrossJoinExec，不走 NestedLoopJoin 溢写。
    assert!(
        cross_plan.contains("CrossJoinExec"),
        "CROSS JOIN 应是 CrossJoinExec\n{cross_plan}"
    );
    assert!(
        !cross_plan.contains("NestedLoopJoinExec"),
        "CROSS JOIN 不应是 NestedLoopJoinExec\n{cross_plan}"
    );
    assert!(
        theta_plan.contains("NestedLoopJoinExec"),
        "不等值连接应是 NestedLoopJoinExec\n{theta_plan}"
    );
    assert!(
        left_plan.contains("NestedLoopJoinExec") && left_plan.contains("join_type=Left"),
        "左连接应是 NestedLoopJoinExec Left\n{left_plan}"
    );
    assert!(
        left_plan.contains("RoundRobinBatch(4)"),
        "左连接探测侧应分成 4 个分区\n{left_plan}"
    );
    assert_nlj_left_is_guard(&theta_plan, "不等值连接");
    assert_nlj_left_is_guard(&left_plan, "左连接");
    assert!(
        !cross_plan.contains("NljBuildExhaustionGuard"),
        "CROSS JOIN 不应套上嵌套循环守卫\n{cross_plan}"
    );

    let left_expected = format!("{left_rows}\t{unmatched}\t{y_sum}");
    assert_rows(
        &run(AMPLE_BYTES, &cross).await,
        &cross_n.to_string(),
        "大内存 CROSS JOIN",
    );
    assert_rows(
        &run(AMPLE_BYTES, &theta).await,
        &inner.to_string(),
        "大内存不等值连接",
    );
    assert_rows(
        &run(AMPLE_BYTES, &left).await,
        &left_expected,
        "大内存左连接",
    );

    // 构建侧约 64KB。8KB 池放不下。上游预约名是 NestedLoopJoinLoad[。
    // 若升级后这个名字变了，按前缀匹配的守卫会失效，左连接会返回行而不是资源耗尽。
    // 溢写被拒绝后应报资源耗尽；若溢写，左连接会多出未匹配行
    // （实测 31997 对 7997，匹配行的 y 之和仍是 20）。
    assert_rows(
        &run(TIGHT_BYTES, &cross).await,
        &cross_n.to_string(),
        "紧内存 CROSS JOIN",
    );
    assert_exhausted(&run(TIGHT_BYTES, &theta).await, "紧内存不等值连接");
    assert_exhausted(&run(TIGHT_BYTES, &left).await, "紧内存左连接");
}

#[tokio::test]
async fn right_nested_loop_join_under_tight_memory_is_exhausted() {
    let left_n = 8_000i64;
    let right_n = 4i64;
    let mut rows = 0i64;
    for y in 1..=right_n {
        let hits = (1..=left_n).filter(|x| *x < y).count() as i64;
        rows += if hits == 0 { 1 } else { hits };
    }
    let sql = format!(
        "SELECT COUNT(*) AS n FROM generate_series(1, {left_n}) AS a(x) \
         RIGHT JOIN generate_series(1, {right_n}) AS b(y) ON a.x < b.y"
    );
    let explained = plan(&sql).await;
    assert!(
        explained.contains("NestedLoopJoinExec") && explained.contains("join_type=Right"),
        "右连接应是 NestedLoopJoinExec Right\n{explained}"
    );
    assert_nlj_left_is_guard(&explained, "右连接");
    assert_rows(
        &run(AMPLE_BYTES, &sql).await,
        &rows.to_string(),
        "大内存右连接",
    );
    assert_exhausted(&run(TIGHT_BYTES, &sql).await, "紧内存右连接");
}

#[tokio::test]
async fn nested_loop_join_whose_left_is_a_hash_join_under_tight_memory_is_exhausted() {
    // 左子树是等值哈希连接，构建侧会自己预约内存。紧内存下应报资源耗尽，
    // 不能靠嵌套循环的溢写回退返回行。
    let sql = "SELECT COUNT(*) AS n \
         FROM ( \
           SELECT l.x AS x \
           FROM generate_series(1, 2000) AS l(x) \
           JOIN generate_series(1, 2000) AS r(x) ON l.x = r.x \
         ) AS a \
         JOIN generate_series(1, 4) AS b(y) ON a.x < b.y";
    let explained = plan(sql).await;
    assert_nlj_left_is_guard(&explained, "左子树为哈希连接");
    assert!(
        hash_join_is_under_guard(&explained),
        "守卫子树里应有 HashJoinExec\n{explained}"
    );
    let (inner, _, _, _) = inequality_join(2_000, 4);
    assert_rows(
        &run(AMPLE_BYTES, sql).await,
        &inner.to_string(),
        "大内存，左子树为哈希连接",
    );
    assert_exhausted(&run(TIGHT_BYTES, sql).await, "紧内存，左子树为哈希连接");
}

fn hash_join_is_under_guard(plan: &str) -> bool {
    let lines: Vec<&str> = plan
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let Some(nlj) = lines
        .iter()
        .position(|line| line.contains("NestedLoopJoinExec"))
    else {
        return false;
    };
    let guard = lines.get(nlj + 1).copied().unwrap_or("");
    if !guard.contains("NljBuildExhaustionGuard") {
        return false;
    }
    let guard_indent = leading_ws(guard);
    lines
        .iter()
        .skip(nlj + 2)
        .take_while(|line| leading_ws(line) > guard_indent)
        .any(|line| line.contains("HashJoinExec"))
}

/// 外表取 `1..=outer`，内表取 `1..=inner`，`holds(外值, 内值)` 为连接条件。
/// 返回有匹配的外表行数（半连接）和没有匹配的外表行数（反连接）。
fn semi_anti_counts(outer: i64, inner: i64, holds: impl Fn(i64, i64) -> bool) -> (i64, i64) {
    let mut semi = 0i64;
    let mut anti = 0i64;
    for o in 1..=outer {
        if (1..=inner).any(|i| holds(o, i)) {
            semi += 1;
        } else {
            anti += 1;
        }
    }
    (semi, anti)
}

/// 一个 `NOT EXISTS` / `EXISTS` 用例：外表是 `outer`，非等值相关条件 `x < y`。
struct SemiAntiCase {
    /// 计划里应出现的 `join_type`。
    join_type: &'static str,
    sql: String,
    expected: i64,
}

fn semi_anti_cases(big: i64, small: i64) -> Vec<SemiAntiCase> {
    // 外表是大表 a(x)：条件 a.x < b.y。
    let (big_semi, big_anti) = semi_anti_counts(big, small, |x, y| x < y);
    // 外表是小表 b(y)：条件 a.x < b.y，内表是大表。
    let (small_semi, small_anti) = semi_anti_counts(small, big, |y, x| x < y);
    let outer_big = |kind: &str| {
        format!(
            "SELECT COUNT(*) AS n FROM generate_series(1, {big}) AS a(x) \
             WHERE {kind} (SELECT 1 FROM generate_series(1, {small}) AS b(y) WHERE a.x < b.y)"
        )
    };
    let outer_small = |kind: &str| {
        format!(
            "SELECT COUNT(*) AS n FROM generate_series(1, {small}) AS b(y) \
             WHERE {kind} (SELECT 1 FROM generate_series(1, {big}) AS a(x) WHERE a.x < b.y)"
        )
    };
    vec![
        SemiAntiCase {
            join_type: "LeftAnti",
            sql: outer_big("NOT EXISTS"),
            expected: big_anti,
        },
        SemiAntiCase {
            join_type: "LeftSemi",
            sql: outer_big("EXISTS"),
            expected: big_semi,
        },
        SemiAntiCase {
            join_type: "LeftAnti",
            sql: outer_small("NOT EXISTS"),
            expected: small_anti,
        },
        SemiAntiCase {
            join_type: "LeftSemi",
            sql: outer_small("EXISTS"),
            expected: small_semi,
        },
    ]
}

#[tokio::test]
async fn semi_and_anti_nested_loop_join_under_tight_memory_is_exhausted() {
    // 非等值相关条件没有等值键，EXISTS / NOT EXISTS 规划成嵌套循环的半 / 反连接。
    // 两侧大小互换，覆盖构建侧是大表和小表两种情形。
    let cases = semi_anti_cases(8_000, 4);
    // 先确认数据本身有意义：半连接和反连接都不为空，且合起来是外表总行数。
    assert_eq!(cases[0].expected + cases[1].expected, 8_000);
    assert_eq!(cases[2].expected + cases[3].expected, 4);
    assert!(cases.iter().all(|case| case.expected > 0));
    for case in &cases {
        let explained = plan(&case.sql).await;
        assert!(
            explained.contains("NestedLoopJoinExec")
                && explained.contains(&format!("join_type={}", case.join_type)),
            "应是 NestedLoopJoinExec {}\n{explained}",
            case.join_type
        );
        assert_nlj_left_is_guard(&explained, case.join_type);
        assert_rows(
            &run(AMPLE_BYTES, &case.sql).await,
            &case.expected.to_string(),
            &format!("大内存 {}：{}", case.join_type, case.sql),
        );
        // 8KB 池放不下 8000 行的一侧。无论失败发生在构建侧还是探测侧，
        // 都必须是统一的资源耗尽，不能返回行。
        assert_exhausted(
            &run(TIGHT_BYTES, &case.sql).await,
            &format!("紧内存 {}：{}", case.join_type, case.sql),
        );
    }
}

#[tokio::test]
async fn hash_join_memory_exhaustion_uses_the_unified_message() {
    // 等值哈希连接的构建侧超限不经过嵌套循环守卫，也要是同一条消息。
    let sql = "SELECT COUNT(*) AS n \
         FROM generate_series(1, 4000) AS l(x) \
         JOIN generate_series(1, 4000) AS r(x) ON l.x = r.x";
    let explained = plan(sql).await;
    assert!(
        explained.contains("HashJoinExec") && !explained.contains("NestedLoopJoinExec"),
        "应是哈希连接\n{explained}"
    );
    assert_rows(&run(AMPLE_BYTES, sql).await, "4000", "大内存哈希连接");
    assert_exhausted(&run(TIGHT_BYTES, sql).await, "紧内存哈希连接");
}
