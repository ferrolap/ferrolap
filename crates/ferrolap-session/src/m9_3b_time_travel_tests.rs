//! M9-3B Iceberg external table time-travel read-only tests.

use std::fs;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_common::ErrorKind;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, write_manifest_avro, write_manifest_list_avro,
};
use parquet::arrow::ArrowWriter;

use crate::Engine;

fn write_parquet(path: &std::path::Path, ids: &[i64], names: &[&str]) {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("name", DataType::Utf8, true, 2),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .unwrap();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn data_file_entry(path: &std::path::Path, record_count: i64) -> DataFileEntry {
    let meta = fs::metadata(path).unwrap();
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: format!("file://{}", path.display()),
        file_format: IcebergFileFormat::Parquet,
        record_count,
        file_size_in_bytes: meta.len() as i64,
        sequence_number: 0,
        equality_ids: Vec::new(),
        partition: Default::default(),
        lower_bounds: Default::default(),
        upper_bounds: Default::default(),
        value_counts: Default::default(),
        null_value_counts: Default::default(),
    }
}

/// Build a two-snapshot Iceberg table:
/// - snapshot 10 @ ts 1000 → rows [1]
/// - snapshot 20 @ ts 2000 (current) → rows [1, 2]
fn write_two_snapshot_table(root: &std::path::Path) {
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(metadata_dir.join("..").join("data")).unwrap();
    fs::create_dir_all(&metadata_dir).unwrap();

    let file_v1 = root.join("data").join("v1.parquet");
    let file_v2 = root.join("data").join("v2.parquet");
    write_parquet(&file_v1, &[1], &["a"]);
    write_parquet(&file_v2, &[1, 2], &["a", "b"]);

    let m1_bytes = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: data_file_entry(&file_v1, 1),
    }])
    .unwrap();
    let m1_path = metadata_dir.join("snap10-m0.avro");
    fs::write(&m1_path, &m1_bytes).unwrap();
    let list1 = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("file://{}", m1_path.display()),
        manifest_length: m1_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: None,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }])
    .unwrap();
    let list1_path = metadata_dir.join("snap10-list.avro");
    fs::write(&list1_path, &list1).unwrap();

    let m2_bytes = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: data_file_entry(&file_v2, 2),
    }])
    .unwrap();
    let m2_path = metadata_dir.join("snap20-m0.avro");
    fs::write(&m2_path, &m2_bytes).unwrap();
    let list2 = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("file://{}", m2_path.display()),
        manifest_length: m2_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: None,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }])
    .unwrap();
    let list2_path = metadata_dir.join("snap20-list.avro");
    fs::write(&list2_path, &list2).unwrap();

    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "m9-3b",
          "location": "file://{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 20,
          "snapshots": [
            {{"snapshot-id": 10, "timestamp-ms": 1000, "manifest-list": "file://{}", "schema-id": 0}},
            {{"snapshot-id": 20, "timestamp-ms": 2000, "parent-snapshot-id": 10, "manifest-list": "file://{}", "schema-id": 0}}
          ],
          "snapshot-log": [
            {{"timestamp-ms": 1000, "snapshot-id": 10}},
            {{"timestamp-ms": 2000, "snapshot-id": 20}}
          ],
          "refs": {{
            "main": {{"snapshot-id": 20, "type": "branch"}}
          }}
        }}"#,
        root.display(),
        list1_path.display(),
        list2_path.display()
    );
    fs::write(metadata_dir.join("v1.metadata.json"), metadata).unwrap();
}

async fn column_i64(session: &crate::EmbeddedSession<'_>, sql: &str, column: &str) -> Vec<i64> {
    use ferrolap_protocol::QueryOutput;
    use futures::StreamExt;

    let output = session.execute_sql(sql).await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows for {sql}");
    };
    let mut values = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let idx = batch.schema().index_of(column).unwrap();
        let array = batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend(array.iter().map(|v| v.unwrap()));
    }
    values
}

async fn expect_err_kind(
    session: &crate::EmbeddedSession<'_>,
    sql: &str,
    kind: ErrorKind,
) -> String {
    match session.execute_sql(sql).await {
        Ok(_) => panic!("expected error for {sql}"),
        Err(err) => {
            assert_eq!(err.kind(), &kind, "{sql}: {err}");
            err.to_string()
        }
    }
}

#[tokio::test]
async fn m9_3b_version_and_system_time_as_of() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-tt-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    write_two_snapshot_table(&table_root);

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3b PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    // Current snapshot has both rows.
    let current = column_i64(&session, "SELECT id FROM ice3b.ns.t ORDER BY id", "id").await;
    assert_eq!(current, vec![1, 2]);

    // VERSION AS OF historical snapshot.
    let v10 = column_i64(
        &session,
        "SELECT id FROM ice3b.ns.t VERSION AS OF 10 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(v10, vec![1]);

    let v20 = column_i64(
        &session,
        "SELECT id FROM ice3b.ns.t VERSION AS OF 20 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(v20, vec![1, 2]);

    // SYSTEM_TIME: ts=1500 → snapshot 10; ts=2000 → snapshot 20.
    let by_time = column_i64(
        &session,
        "SELECT id FROM ice3b.ns.t FOR SYSTEM_TIME AS OF 1500 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(by_time, vec![1]);

    let by_time_now = column_i64(
        &session,
        "SELECT id FROM ice3b.ns.t FOR SYSTEM_TIME AS OF 2000 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(by_time_now, vec![1, 2]);

    // TIMESTAMP AS OF is an alias of FOR SYSTEM_TIME AS OF.
    let alias = column_i64(
        &session,
        "SELECT id FROM ice3b.ns.t TIMESTAMP AS OF 1500 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(alias, by_time);

    // String timestamp literal (epoch ms 1500 = 1970-01-01 00:00:01.500).
    let by_str = column_i64(
        &session,
        "SELECT id FROM ice3b.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500' ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(by_str, vec![1]);

    // 可常量折叠的时间戳表达式：字面量 cast、类型化字面量、括号与整数常量表达式。
    for sql in [
        "SELECT id FROM ice3b.ns.t FOR SYSTEM_TIME AS OF CAST('1970-01-01 00:00:01.500' AS TIMESTAMP) ORDER BY id",
        "SELECT id FROM ice3b.ns.t FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01 00:00:01.500' ORDER BY id",
        "SELECT id FROM ice3b.ns.t TIMESTAMP AS OF (1500) ORDER BY id",
        "SELECT id FROM ice3b.ns.t FOR SYSTEM_TIME AS OF 1000 + 500 ORDER BY id",
        "SELECT id FROM ice3b.ns.t VERSION AS OF 10 ORDER BY id",
    ] {
        assert_eq!(column_i64(&session, sql, "id").await, vec![1], "{sql}");
    }

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3b")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_3b_cache_does_not_mix_snapshots() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-cache-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    write_two_snapshot_table(&table_root);

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3bcache PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    // 先 current 填充 TableCacheKey 条目，再 AS OF：各自只反映所请求的快照。
    let current = column_i64(&session, "SELECT id FROM ice3bcache.ns.t ORDER BY id", "id").await;
    assert_eq!(current, vec![1, 2]);
    let as_of = column_i64(
        &session,
        "SELECT id FROM ice3bcache.ns.t VERSION AS OF 10 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(as_of, vec![1]);
    let by_time = column_i64(
        &session,
        "SELECT id FROM ice3bcache.ns.t FOR SYSTEM_TIME AS OF 1500 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(by_time, vec![1]);
    let current_again =
        column_i64(&session, "SELECT id FROM ice3bcache.ns.t ORDER BY id", "id").await;
    assert_eq!(current_again, vec![1, 2]);

    // 反向顺序：同一 catalog 上先 AS OF，再 current，不经过 DROP。
    let as_of_first = column_i64(
        &session,
        "SELECT id FROM ice3bcache.ns.t VERSION AS OF 10 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(as_of_first, vec![1]);
    let current_after =
        column_i64(&session, "SELECT id FROM ice3bcache.ns.t ORDER BY id", "id").await;
    assert_eq!(current_after, vec![1, 2]);
    let alias_after = column_i64(
        &session,
        "SELECT id FROM ice3bcache.ns.t TIMESTAMP AS OF 1500 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(alias_after, vec![1]);

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3bcache")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_3b_unsupported_and_error_paths() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-err-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    write_two_snapshot_table(&table_root);

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3e PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    // Missing snapshot-id.
    let msg = expect_err_kind(
        &session,
        "SELECT id FROM ice3e.ns.t VERSION AS OF 99",
        ErrorKind::InvalidArgument,
    )
    .await;
    assert!(msg.contains("99"), "{msg}");

    // Timestamp earlier than any snapshot-log entry.
    let msg = expect_err_kind(
        &session,
        "SELECT id FROM ice3e.ns.t FOR SYSTEM_TIME AS OF 1",
        ErrorKind::InvalidArgument,
    )
    .await;
    assert!(
        msg.contains("timestamp-ms") || msg.contains("snapshot-log"),
        "{msg}"
    );

    // Non-literal timestamp.
    let msg = expect_err_kind(
        &session,
        "SELECT id FROM ice3e.ns.t FOR SYSTEM_TIME AS OF id",
        ErrorKind::InvalidArgument,
    )
    .await;
    assert!(
        msg.contains("literal") || msg.contains("constant-folded") || msg.contains("fold"),
        "{msg}"
    );

    // Internal table with version clause.
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.t (id BIGINT)")
        .await
        .unwrap();
    let msg = expect_err_kind(
        &session,
        "SELECT id FROM app.t VERSION AS OF 1",
        ErrorKind::Unsupported,
    )
    .await;
    assert!(
        msg.contains("internal") || msg.contains("Unsupported") || msg.contains("unsupported"),
        "{msg}"
    );

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3e")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_3b_function_form_and_changes_unsupported() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-fn-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    write_two_snapshot_table(&warehouse.join("ns").join("t"));
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3f PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    for sql in [
        "SELECT id FROM ice3f.ns.t AT(TIMESTAMP => '1970-01-01 00:00:01.500')",
        "SELECT id FROM ice3f.ns.t BEFORE(STATEMENT => 's1')",
        "SELECT id FROM ice3f.ns.t CHANGES(INFORMATION => DEFAULT) AT(TIMESTAMP => '1970-01-01')",
    ] {
        let msg = expect_err_kind(&session, sql, ErrorKind::Unsupported).await;
        assert!(msg.to_lowercase().contains("unsupported"), "{sql}: {msg}");
    }

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3f")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_3b_timezone_offset_literals_converted_to_utc() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-tz-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    write_two_snapshot_table(&warehouse.join("ns").join("t"));
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3tz PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    // 对照：同墙钟无偏移、Z、+00:00 都选 snapshot 10，返回 [1]。
    for sql in [
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500Z' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500+00:00' ORDER BY id",
    ] {
        assert_eq!(column_i64(&session, sql, "id").await, vec![1], "{sql}");
    }

    // 评审复现 1：UTC 为 1969-12-31T16:00:01.500Z，早于任何 snapshot-log，应报错。
    for sql in [
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500+08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01 00:00:01.500+08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t TIMESTAMP AS OF '1970-01-01 00:00:01.500+08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF CAST('1970-01-01 00:00:01.500+08:00' AS TIMESTAMP) ORDER BY id",
    ] {
        let msg = expect_err_kind(&session, sql, ErrorKind::InvalidArgument).await;
        assert!(
            msg.contains("timestamp-ms") || msg.contains("snapshot-log"),
            "{sql}: {msg}"
        );
    }

    // 评审复现 2：UTC 为 1970-01-01T00:00:01.500Z，选 snapshot 10，返回 [1]；
    // 同墙钟无偏移 '1970-01-01 08:00:01.500' 则选 snapshot 20，返回 [1, 2]。
    for sql in [
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 08:00:01.500+08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01 08:00:01.500+08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t TIMESTAMP AS OF '1970-01-01 08:00:01.500+0800' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01T08:00:01.5+08' ORDER BY id",
    ] {
        assert_eq!(column_i64(&session, sql, "id").await, vec![1], "{sql}");
    }
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 08:00:01.500' ORDER BY id",
            "id",
        )
        .await,
        vec![1, 2]
    );

    // 评审复现 3：UTC 为 1970-01-01T08:00:01.500Z，选 snapshot 20，返回 [1, 2]；
    // 同墙钟无偏移只返回 [1]。
    for sql in [
        "SELECT id FROM ice3tz.ns.t TIMESTAMP AS OF '1970-01-01 00:00:01.500-08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:01.500-08:00' ORDER BY id",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500-0800' ORDER BY id",
    ] {
        assert_eq!(column_i64(&session, sql, "id").await, vec![1, 2], "{sql}");
    }

    // 非法偏移必须报错，不能截掉后按 UTC 解释。
    for sql in [
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500+8'",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500+24:00'",
        "SELECT id FROM ice3tz.ns.t FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01 00:00:01.500+08:60'",
    ] {
        let msg = expect_err_kind(&session, sql, ErrorKind::InvalidArgument).await;
        assert!(msg.contains("timezone offset"), "{sql}: {msg}");
    }

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3tz")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_3b_conflicting_versions_across_quoted_spellings() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-quote-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    write_two_snapshot_table(&warehouse.join("ns").join("t"));
    write_two_snapshot_table(&warehouse.join("ns").join("u"));
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3q PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    // 评审复现：不同引号写法 + 不同版本子句，必须报 conflicting version clauses。
    for sql in [
        // 同一拼写的对照。
        "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM ice3q.ns.t VERSION AS OF 20",
        // 未加引号 与 全部反引号，两种顺序。
        "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM `ice3q`.`ns`.`t` VERSION AS OF 20",
        "SELECT id FROM `ice3q`.`ns`.`t` VERSION AS OF 20 UNION ALL SELECT id FROM ice3q.ns.t VERSION AS OF 10",
        // 只给表名加引号，两种顺序。
        "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM ice3q.ns.`t` VERSION AS OF 20",
        "SELECT id FROM ice3q.ns.`t` VERSION AS OF 20 UNION ALL SELECT id FROM ice3q.ns.t VERSION AS OF 10",
        // JOIN 两侧不同写法。
        "SELECT a.id FROM ice3q.ns.t VERSION AS OF 10 a JOIN `ice3q`.`ns`.`t` VERSION AS OF 20 b ON a.id = b.id ORDER BY a.id",
        "SELECT a.id FROM `ice3q`.`ns`.`t` VERSION AS OF 20 a JOIN ice3q.ns.`t` VERSION AS OF 10 b ON a.id = b.id ORDER BY a.id",
        // 无版本子句（当前快照）与 VERSION AS OF 混用，两种顺序与写法。
        "SELECT id FROM ice3q.ns.t UNION ALL SELECT id FROM `ice3q`.`ns`.`t` VERSION AS OF 10",
        "SELECT id FROM `ice3q`.`ns`.`t` VERSION AS OF 10 UNION ALL SELECT id FROM ice3q.ns.t",
        "SELECT id FROM ice3q.ns.`t` UNION ALL SELECT id FROM ice3q.ns.t VERSION AS OF 10",
        "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM ice3q.ns.`t`",
        // 无版本子句与 SYSTEM_TIME 混用。
        "SELECT id FROM ice3q.ns.t UNION ALL SELECT id FROM `ice3q`.`ns`.`t` FOR SYSTEM_TIME AS OF 1500",
        // 子查询中的不同写法。
        "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM (SELECT id FROM `ice3q`.`ns`.`t` VERSION AS OF 20) x",
    ] {
        let msg = expect_err_kind(&session, sql, ErrorKind::InvalidArgument).await;
        assert!(msg.contains("conflicting version clauses"), "{sql}: {msg}");
    }

    // 不同写法但选择器相同：允许，且读到所请求的快照。
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM `ice3q`.`ns`.`t` VERSION AS OF 10 ORDER BY id",
            "id",
        )
        .await,
        vec![1, 1]
    );
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM ice3q.ns.t UNION ALL SELECT id FROM `ice3q`.`ns`.`t` ORDER BY id",
            "id",
        )
        .await,
        vec![1, 1, 2, 2]
    );

    // 不同物理表（t 与 u）即使写法与版本子句不同，也不算冲突。
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM ice3q.ns.t VERSION AS OF 10 UNION ALL SELECT id FROM `ice3q`.`ns`.`u` VERSION AS OF 20 ORDER BY id",
            "id",
        )
        .await,
        vec![1, 1, 2]
    );

    // 冲突报错后，后续单独查询仍各自读到正确快照。
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM ice3q.ns.t VERSION AS OF 10 ORDER BY id",
            "id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM `ice3q`.`ns`.`t` ORDER BY id",
            "id"
        )
        .await,
        vec![1, 2]
    );

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3q")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_3b_fractional_seconds_trailing_content_errors() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-3b-frac-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    write_two_snapshot_table(&warehouse.join("ns").join("t"));
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice3fr PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    // 复审复现：小数秒有 3 位及以上数字时，后面的命名时区、Unicode 减号、
    // 全角加号以及其他非数字内容都不能被截掉，必须明确报错。
    // 普通字符串、TIMESTAMP '...' 与 CAST('...' AS TIMESTAMP) 三种写法都覆盖。
    for literal in [
        "1970-01-01 08:00:01.500 Asia/Shanghai",
        "1970-01-01 08:00:01.500123 Asia/Shanghai",
        "1970-01-01 00:00:01.500\u{2212}08:00",
        "1970-01-01 00:00:01.500\u{ff0b}08:00",
        "1970-01-01 08:00:01.500abc",
        "1970-01-01 08:00:01.500 [Asia/Shanghai]",
        "1970-01-01 08:00:01.500.",
        // 对照：没有小数秒、小数不足 3 位时，命名时区同样报错。
        "1970-01-01 08:00:01 Asia/Shanghai",
        "1970-01-01 08:00:01.5 Asia/Shanghai",
    ] {
        for expr in [
            format!("'{literal}'"),
            format!("TIMESTAMP '{literal}'"),
            format!("CAST('{literal}' AS TIMESTAMP)"),
        ] {
            for clause in ["FOR SYSTEM_TIME AS OF", "TIMESTAMP AS OF"] {
                let sql = format!("SELECT id FROM ice3fr.ns.t {clause} {expr} ORDER BY id");
                expect_err_kind(&session, &sql, ErrorKind::InvalidArgument).await;
            }
        }
    }

    // 超过 3 位的纯数字小数秒仍按毫秒截断，成功选到快照。
    for sql in [
        "SELECT id FROM ice3fr.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:01.500999' ORDER BY id",
        "SELECT id FROM ice3fr.ns.t FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01 00:00:01.500999' ORDER BY id",
        "SELECT id FROM ice3fr.ns.t FOR SYSTEM_TIME AS OF CAST('1970-01-01 00:00:01.500999' AS TIMESTAMP) ORDER BY id",
        "SELECT id FROM ice3fr.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 08:00:01.500999+08:00' ORDER BY id",
    ] {
        assert_eq!(column_i64(&session, sql, "id").await, vec![1], "{sql}");
    }
    assert_eq!(
        column_i64(
            &session,
            "SELECT id FROM ice3fr.ns.t FOR SYSTEM_TIME AS OF '1970-01-01 00:00:02.000999' ORDER BY id",
            "id",
        )
        .await,
        vec![1, 2]
    );

    session
        .execute_sql("DROP EXTERNAL CATALOG ice3fr")
        .await
        .unwrap();
}

/// 测试夹具：构造带 `PARQUET:field_id` 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
fn fid(
    name: &str,
    dt: arrow::datatypes::DataType,
    nullable: bool,
    id: i32,
) -> arrow::datatypes::Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    arrow::datatypes::Field::new(name, dt, nullable).with_metadata(meta)
}
