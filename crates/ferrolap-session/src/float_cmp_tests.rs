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

#[tokio::test]
async fn embedded_session_float_cmp_matches_ieee_numeric_order() {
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
    assert_eq!(
        ids(
            &session,
            "SELECT a.Id FROM InLimit a WHERE a.D IN (SELECT b.D FROM InLimit b WHERE b.Id >= a.Id ORDER BY b.Id LIMIT 1) ORDER BY a.Id"
        )
        .await,
        vec![1, 2]
    );
}
