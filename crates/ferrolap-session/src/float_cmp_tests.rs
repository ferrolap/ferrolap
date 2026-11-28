//! 门禁 A：经 EmbeddedSession 的 FLOAT/DOUBLE IEEE 数值序（与 .slt 表同一组 SQL）。

use arrow::array::{Array, Int32Array};
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use super::{EmbeddedSession, Engine};

async fn ids(session: &EmbeddedSession<'_>, sql: &str) -> Vec<i32> {
    let result = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let QueryOutput::Rows { mut stream, .. } = result else {
        panic!("{sql}: expected rows");
    };
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        if batch.num_rows() == 0 {
            continue;
        }
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap_or_else(|| panic!("{sql}: {batch:?}"));
        for i in 0..col.len() {
            if !col.is_null(i) {
                out.push(col.value(i));
            }
        }
    }
    out
}

async fn exec(session: &EmbeddedSession<'_>, sql: &str) {
    session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

#[test]
fn embedded_session_float_cmp_matches_ieee_numeric_order() {
    // 本用例与 SLT 同表，单测函数体较大；默认测试线程栈（2MiB）会在进入
    // 异步状态机时溢出。生产查询没有这个超大 Future，这里只加大测试线程栈。
    std::thread::Builder::new()
        .name("ieee-float-cmp-session".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(embedded_session_float_cmp_matches_ieee_numeric_order_body())
        })
        .expect("启动浮点比较会话测试线程")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

async fn embedded_session_float_cmp_matches_ieee_numeric_order_body() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FloatCmp").await;
    exec(&session, "USE FloatCmp").await;
    exec(
        &session,
        "CREATE TABLE Specials (Id INT, D DOUBLE, F FLOAT) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO Specials VALUES
          (1, 0.0, 0.0),
          (2, CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT)),
          (3, CAST('Infinity' AS DOUBLE), CAST('Infinity' AS FLOAT)),
          (4, CAST('-Infinity' AS DOUBLE), CAST('-Infinity' AS FLOAT)),
          (5, CAST('NaN' AS DOUBLE), CAST('NaN' AS FLOAT)),
          (6, CAST('-NaN' AS DOUBLE), CAST('-NaN' AS FLOAT)),
          (7, CAST('4.9406564584124654e-324' AS DOUBLE), CAST('1.401298464324817e-45' AS FLOAT)),
          (8, NULL, NULL),
          (9, 1.0, 1.0),
          (10, -1.0, -1.0),
          (11, 2.0, 2.0)",
    )
    .await;

    assert!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D > CAST('Infinity' AS DOUBLE) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    assert!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D < CAST('-Infinity' AS DOUBLE) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    assert!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D = CAST('NaN' AS DOUBLE) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        ids(&session, "SELECT Id FROM Specials WHERE D = 0 ORDER BY Id").await,
        vec![1, 2]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D <> CAST('NaN' AS DOUBLE) ORDER BY Id"
        )
        .await,
        vec![1, 2, 3, 4, 5, 6, 7, 9, 10, 11]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE isnan(D) ORDER BY Id"
        )
        .await,
        vec![5, 6]
    );
    assert_eq!(
        ids(&session, "SELECT Id FROM Specials WHERE D = 1 ORDER BY Id").await,
        vec![9]
    );
    assert_eq!(
        ids(&session, "SELECT Id FROM Specials WHERE F = 1 ORDER BY Id").await,
        vec![9]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE F <> CAST('NaN' AS FLOAT) ORDER BY Id"
        )
        .await,
        vec![1, 2, 3, 4, 5, 6, 7, 9, 10, 11]
    );
    assert_eq!(
        ids(&session, "SELECT Id FROM Specials WHERE F < 0 ORDER BY Id").await,
        vec![4, 10]
    );
    assert_eq!(
        ids(&session, "SELECT Id FROM Specials WHERE F > 0 ORDER BY Id").await,
        vec![3, 7, 9, 11]
    );
    exec(
        &session,
        "CREATE TABLE Promotions (Id INT, F FLOAT, D DOUBLE) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO Promotions VALUES
          (1, CAST(0.1 AS FLOAT), CAST(0.1 AS DOUBLE)),
          (2, CAST(0.1 AS FLOAT), CAST(CAST(0.1 AS FLOAT) AS DOUBLE))",
    )
    .await;
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Promotions WHERE F = CAST(0.1 AS FLOAT) ORDER BY Id"
        )
        .await,
        vec![1, 2]
    );
    assert!(
        ids(
            &session,
            "SELECT Id FROM Promotions WHERE F = CAST(0.1 AS DOUBLE) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Promotions WHERE D = CAST(0.1 AS FLOAT) ORDER BY Id"
        )
        .await,
        vec![2]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Promotions WHERE D = CAST(0.1 AS DOUBLE) ORDER BY Id"
        )
        .await,
        vec![1]
    );
    exec(
        &session,
        "CREATE TABLE RightSide (Id INT, D DOUBLE) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO RightSide VALUES
          (1, 0.0),
          (5, CAST('NaN' AS DOUBLE)),
          (8, NULL),
          (9, 1.0)",
    )
    .await;
    assert!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D IN (SELECT D FROM RightSide WHERE Id = 5) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D IN (SELECT D FROM RightSide WHERE Id = 1) ORDER BY Id"
        )
        .await,
        vec![1, 2]
    );
    assert!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D NOT IN (SELECT D FROM RightSide WHERE Id IN (8, 9)) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    // 左侧 NULL 对非空右侧也是 UNKNOWN，不得因 NOT IN 而留下 Id=8。
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D NOT IN (SELECT D FROM RightSide WHERE Id = 9) ORDER BY Id"
        )
        .await,
        vec![1, 2, 3, 4, 5, 6, 7, 10, 11]
    );
    // 相关 IN 子查询带 OFFSET：右侧每个 Id 只有一行，OFFSET 1 后行集为空。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM Specials a WHERE a.D IN (SELECT b.D FROM RightSide b WHERE b.Id = a.Id LIMIT 1 OFFSET 1) ORDER BY Id"
        )
        .await
        .is_empty()
    );
    // OFFSET 0 时：Id=1 的异号零匹配，Id=9 的 1.0 匹配；同载荷 NaN（Id=5）仍不匹配。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM Specials a WHERE a.D IN (SELECT b.D FROM RightSide b WHERE b.Id = a.Id LIMIT 1 OFFSET 0) ORDER BY Id"
        )
        .await,
        vec![1, 9]
    );

    // 相关不等式 + ORDER BY + LIMIT：必须先过滤再编号。
    // 若先对全体内侧行编号，LIMIT 1 会先选中 (1, 10.0)，id=2 会漏掉。
    exec(
        &session,
        "CREATE TABLE InLimit (Id INT, D DOUBLE) DUPLICATE KEY (Id)",
    )
    .await;
    exec(&session, "INSERT INTO InLimit VALUES (1, 10.0), (2, 20.0)").await;
    exec(
        &session,
        "CREATE TABLE OnDup (Id INT, K INT, V DOUBLE) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO OnDup VALUES (1, 1, 10.0), (2, 1, 99.0)",
    )
    .await;
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id >= a.Id ORDER BY b.Id LIMIT 1) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // 相关过滤必须留在聚合之下：MAX 应按每个 Id 计算，而不是全体再过滤。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT MAX(b.D) FROM InLimit b WHERE b.Id = a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // 嵌套 OFFSET 作用在已 LIMIT 的行集上：LIMIT 1 后再 OFFSET 1，右侧为空。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN ((SELECT b.D FROM InLimit b ORDER BY b.Id LIMIT 1) OFFSET 1) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 简单 CASE 的隐式相等也走 IEEE：同载荷 NaN 不得为 TRUE；NULL 仍为 UNKNOWN。
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE CASE D WHEN D THEN TRUE ELSE FALSE END ORDER BY Id"
        )
        .await,
        vec![1, 2, 3, 4, 7, 9, 10, 11]
    );

    // 多分区回归：标志必须按外侧行的真实列接回，不能靠两次独立编号。
    // 若跨组错接，主键集合会偏离 {2, 4, 5}。
    exec(
        &session,
        "CREATE TABLE Parts (Id INT, G INT, D DOUBLE) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO Parts VALUES (1, 10, 1.0), (2, 10, 2.0), (3, 20, 3.0), (4, 20, 4.0), (5, 30, 5.0)",
    )
    .await;
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM Parts a WHERE a.D IN (SELECT MAX(b.D) FROM Parts b WHERE b.G = a.G) ORDER BY a.Id"
        )
        .await,
        vec![2, 4, 5]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM Parts a WHERE a.D IN (SELECT b.D FROM Parts b WHERE b.G = a.G ORDER BY b.Id DESC LIMIT 1) ORDER BY a.Id"
        )
        .await,
        vec![2, 4, 5]
    );

    // 相关过滤无匹配时不得丢掉外侧行：Id=2 的右侧为空，NOT IN 空集为 TRUE。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D NOT IN (SELECT b.D FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // OFFSET 耗尽后右侧为空，NOT IN 仍应留下全部外侧行。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D NOT IN ((SELECT b.D FROM InLimit b ORDER BY b.Id LIMIT 1) OFFSET 1) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // 右侧非空时，左侧 NULL 的 NOT IN 仍为 UNKNOWN，不得留下 Id=8。
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D NOT IN (SELECT D FROM RightSide WHERE Id = 9) ORDER BY Id"
        )
        .await,
        vec![1, 2, 3, 4, 5, 6, 7, 10, 11]
    );
    // 右侧为空时，左侧 NULL 的 NOT IN 为 TRUE，应留下 Id=8。
    assert_eq!(
        ids(
            &session,
            "SELECT Id FROM Specials WHERE D NOT IN (SELECT D FROM RightSide WHERE Id = 0) ORDER BY Id"
        )
        .await,
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]
    );

    // 嵌套排序 + LIMIT：内层按 Id 升序取 10.0，外层再降序仍只能得到 10.0。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN ((SELECT b.D FROM InLimit b ORDER BY b.Id ASC LIMIT 1) ORDER BY 1 DESC LIMIT 1) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );

    // 右侧计算表达式须保留列身份；b.D + 0 仍匹配 10.0 / 20.0。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D + CAST(0 AS DOUBLE) FROM InLimit b) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // 加偏移以辨别是否真的计算了右侧表达式：只有 20.0 = 10.0 + 10。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D + CAST(10 AS DOUBLE) FROM InLimit b) ORDER BY a.Id"
        )
        .await,
        vec![2]
    );
    // 外侧多表：两份 Id 不得冲突，相关引用须落到正确关系。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a JOIN InLimit c ON a.Id = c.Id WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id = c.Id) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // 两个外侧 Id 不同：若把 c.Id 误绑成 a.Id，会变成 10.0 IN (10.0) 而留下 Id=1。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a JOIN InLimit c ON a.Id = 1 AND c.Id = 2 WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id = c.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );

    // 无分组 MAX 在过滤后输入为空时仍产出一行 NULL：NOT IN 为 UNKNOWN，不得留下 Id=2。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D NOT IN (SELECT MAX(b.D) FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );

    // 窗口须在原右侧行集上计算：SUM(b.D) OVER () = 30.0，只有 10.0 + 20 匹配。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D + 20 IN (SELECT SUM(b.D) OVER () FROM InLimit b) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 相关过滤后的窗口不得混入其他外侧行的右侧副本：Id=1 得到 30.0，Id=2 得到 20.0。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT SUM(b.D) OVER () FROM InLimit b WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![2]
    );
    // 右侧输出与外侧列同名时，成员比较须用子查询输出，而不是 a.D。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D AS D FROM InLimit b WHERE b.Id = 2) ORDER BY a.Id"
        )
        .await,
        vec![2]
    );
    // 已被相关过滤淘汰的行不得进入窗口求值（否则 1/(b.Id-1) 会在 Id=1 上除零）。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE CAST(a.Id AS DOUBLE) IN (SELECT SUM(CAST(1 / (b.Id - 1) AS DOUBLE)) OVER () FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 相关投影的输出别名与右侧原列同名时，须用计算后的输出，而不是 b.D。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D + 10 AS D FROM InLimit b WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // LIMIT 排序键也不得对已淘汰行求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id > a.Id ORDER BY 1 / (b.Id - 1) LIMIT 1) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 相关 DISTINCT 仍须绑定过滤，并走 IEEE 成员比较。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT b.D FROM InLimit b WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // 淘汰行的排序键即使包了 COALESCE，也不得再求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id > a.Id ORDER BY 1 / (COALESCE(b.Id, 1) - 1) LIMIT 1) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // DISTINCT 后再 OFFSET 必须看到去重后的行集。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT CAST(10 AS DOUBLE) FROM InLimit b WHERE b.Id >= a.Id LIMIT 1 OFFSET 1) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 窗口参数同样不得在淘汰行上对 COALESCE 后的值求值。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE CAST(a.Id AS DOUBLE) IN (SELECT SUM(CAST(1 / (COALESCE(b.Id, 1) - 1) AS DOUBLE)) OVER () FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 用户分区键也不得在淘汰行上求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT SUM(b.D) OVER (PARTITION BY 1 / (COALESCE(b.Id, 1) - 1)) FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 需要字面量参数的窗口函数不得被门控包掉字面量。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT NTH_VALUE(b.D, 1) OVER (ORDER BY b.Id) FROM InLimit b WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
    // DISTINCT ON 后的 LIMIT 须沿用原排序方向。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT ON (b.Id) b.D FROM InLimit b WHERE b.Id >= a.Id ORDER BY b.Id DESC LIMIT 1) ORDER BY a.Id"
        )
        .await,
        vec![2]
    );
    // 重复去重键时组内排序决定保留哪一行。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT ON (t.K) t.V FROM OnDup t WHERE t.Id >= a.Id ORDER BY t.K, t.V DESC) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // DISTINCT ON 必须保留选择列表中的计算列与别名。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT ON (b.Id) b.D + 10 AS x FROM InLimit b WHERE b.Id <= a.Id ORDER BY b.Id) ORDER BY a.Id"
        )
        .await,
        vec![2]
    );
    // 去重窗口的组内排序键也不得在淘汰行上求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT ON (b.Id) b.D FROM InLimit b WHERE b.Id > a.Id ORDER BY b.Id, 1 / (COALESCE(b.Id, 1) - 1)) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // DISTINCT ON 的选择列表也不得在淘汰行上求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT DISTINCT ON (b.Id) CAST(1 / (COALESCE(b.Id, 1) - 1) AS DOUBLE) AS x FROM InLimit b WHERE b.Id > a.Id ORDER BY b.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 普通相关投影的选择列表也不得在淘汰行上求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT CAST(1 / (COALESCE(b.Id, 1) - 1) AS DOUBLE) AS x FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 聚合参数也不得在淘汰行上求值；空输入的无分组 MAX 仍产出一行 NULL。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT MAX(CAST(1 / (COALESCE(b.Id, 1) - 1) AS DOUBLE)) FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 分组键也不得在淘汰行上求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT CAST(1 / (COALESCE(b.Id, 1) - 1) AS DOUBLE) FROM InLimit b WHERE b.Id > a.Id GROUP BY CAST(1 / (COALESCE(b.Id, 1) - 1) AS DOUBLE)) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 聚合内部排序键也不得在淘汰行上求值。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT FIRST_VALUE(b.D ORDER BY 1 / (COALESCE(b.Id, 1) - 1)) FROM InLimit b WHERE b.Id > a.Id) ORDER BY a.Id"
        )
        .await
        .is_empty()
    );
    // 右侧连接里同名列须保留原限定身份：比较的是 c.D 而不是 b.D。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT c.D FROM InLimit b JOIN InLimit c ON b.Id = 2 AND c.Id = 1 WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 内部名不得把 b.x_d 与 b_x.d 编成同一标识；比较的是 b_x.d。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b_x.d FROM (SELECT Id, D AS x_d FROM InLimit) b JOIN (SELECT Id, D AS d FROM InLimit) b_x ON b.Id = 2 AND b_x.Id = 1 WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 用户列即使以内部前缀开头，也须保留限定身份：比较的是 c 侧列。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT c.__ferrolap_ieee_x FROM (SELECT Id, D AS __ferrolap_ieee_x FROM InLimit) b JOIN (SELECT Id, D AS __ferrolap_ieee_x FROM InLimit) c ON b.Id = 2 AND c.Id = 1 WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT c.__ferrolap_ieee_rcol_x FROM (SELECT Id, D AS __ferrolap_ieee_rcol_x FROM InLimit) b JOIN (SELECT Id, D AS __ferrolap_ieee_rcol_x FROM InLimit) c ON b.Id = 2 AND c.Id = 1 WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT c.__ferrolap_ieee_subq_out_x FROM (SELECT Id, D AS __ferrolap_ieee_subq_out_x FROM InLimit) b JOIN (SELECT Id, D AS __ferrolap_ieee_subq_out_x FROM InLimit) c ON b.Id = 2 AND c.Id = 1 WHERE b.Id >= a.Id) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 子查询输出名不得先命中外侧同名用户列。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM (SELECT Id, D, CAST(Id AS DOUBLE) AS __ferrolap_ieee_subq_out_0 FROM InLimit) a WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id = 1) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    // 生成的右侧别名也须避开外侧同名关系。
    assert_eq!(
        ids(
            &session,
            "SELECT __ferrolap_ieee_in_right_0.Id FROM (SELECT Id, D, CAST(Id AS DOUBLE) AS __ferrolap_ieee_subq_out_0 FROM InLimit) AS __ferrolap_ieee_in_right_0 WHERE __ferrolap_ieee_in_right_0.D IN (SELECT b.D FROM InLimit b WHERE b.Id = 1) ORDER BY __ferrolap_ieee_in_right_0.Id"
        )
        .await,
        vec![1]
    );
    // 连接辅助键不得按裸名删掉外侧同名用户列。
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM (SELECT Id, D AS __ferrolap_ieee_in_present_0_rk FROM InLimit) a WHERE a.__ferrolap_ieee_in_present_0_rk IN (SELECT b.D FROM InLimit b WHERE b.Id = 1) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM (SELECT Id, D AS __ferrolap_ieee_rn_1 FROM InLimit) a WHERE a.__ferrolap_ieee_rn_1 IN (SELECT b.D FROM InLimit b WHERE b.Id = a.Id AND b.Id < 2 ORDER BY b.Id LIMIT 1) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM (SELECT Id, D AS __ferrolap_ieee_dn_1 FROM InLimit) a WHERE a.__ferrolap_ieee_dn_1 IN (SELECT DISTINCT b.D FROM InLimit b WHERE b.Id = a.Id AND b.Id < 2) ORDER BY a.Id"
        )
        .await,
        vec![1]
    );
}

#[tokio::test]
async fn embedded_session_float_join_on_uses_ieee_numeric_order() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FloatJoinOn").await;
    exec(&session, "USE FloatJoinOn").await;
    exec(
        &session,
        "CREATE TABLE Specials (Id INT, D DOUBLE, F FLOAT) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO Specials VALUES
          (1, 0.0, 0.0),
          (2, CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT)),
          (3, CAST('Infinity' AS DOUBLE), CAST('Infinity' AS FLOAT)),
          (4, CAST('-Infinity' AS DOUBLE), CAST('-Infinity' AS FLOAT)),
          (5, CAST('NaN' AS DOUBLE), CAST('NaN' AS FLOAT)),
          (6, CAST('-NaN' AS DOUBLE), CAST('-NaN' AS FLOAT)),
          (7, CAST('4.9406564584124654e-324' AS DOUBLE), CAST('1.401298464324817e-45' AS FLOAT)),
          (8, NULL, NULL),
          (9, 1.0, 1.0),
          (10, -1.0, -1.0),
          (11, 2.0, 2.0)",
    )
    .await;
    exec(
        &session,
        "CREATE TABLE RightSide (Id INT, D DOUBLE) DUPLICATE KEY (Id)",
    )
    .await;
    exec(
        &session,
        "INSERT INTO RightSide VALUES
          (1, 0.0),
          (5, CAST('NaN' AS DOUBLE)),
          (8, NULL),
          (9, 1.0)",
    )
    .await;

    // 等值连接键改写为 IEEE 过滤：同载荷 NaN 不得匹配；异号零须匹配。
    assert!(
        ids(
            &session,
            "SELECT b.Id FROM Specials a JOIN Specials b ON a.D = b.D WHERE a.Id = 5 ORDER BY b.Id"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        ids(
            &session,
            "SELECT b.Id FROM Specials a JOIN Specials b ON a.D = b.D WHERE a.Id IN (1, 2) ORDER BY a.Id, b.Id"
        )
        .await,
        vec![1, 2, 1, 2]
    );
    // 非等值 JOIN ON 比较同样走 IEEE：+NaN > +Inf 不得为 TRUE。
    assert!(
        ids(
            &session,
            "SELECT b.Id FROM Specials a JOIN Specials b ON a.D > CAST('Infinity' AS DOUBLE) WHERE a.Id = 5"
        )
        .await
        .is_empty()
    );
    // INNER JOIN ON 中的 IN (SELECT) 不得按库的 NaN = NaN 交出行。
    assert!(
        ids(
            &session,
            "SELECT a.Id FROM Specials a JOIN RightSide b ON a.D IN (SELECT r.D FROM RightSide r WHERE r.Id = 5) ORDER BY a.Id, b.Id"
        )
        .await
        .is_empty()
    );
    // 投影中的 IN (SELECT) 真值为 FALSE，且无别名时仍保留原输出列名。
    let result = session
        .execute_sql(
            "SELECT q.* FROM (SELECT a.D IN (SELECT r.D FROM RightSide r WHERE r.Id = 5) FROM Specials a WHERE a.Id = 5) q",
        )
        .await
        .unwrap();
    let ferrolap_protocol::QueryOutput::Rows { schema, mut stream } = result else {
        panic!("expected rows");
    };
    assert_eq!(
        schema.field(0).name(),
        "a.D IN (SELECT r.D FROM RightSide r WHERE r.Id = 5)"
    );
    let mut got = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        for i in 0..col.len() {
            if col.is_null(i) {
                got.push(None);
            } else {
                got.push(Some(col.value(i)));
            }
        }
    }
    assert_eq!(got, vec![Some(false)]);
}
