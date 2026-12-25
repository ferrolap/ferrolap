//! S1-P2：`SHOW COMPUTE NODES`。

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::DataType;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, RoleSet};
use ferrolap_common::{Config, NodeId};
use ferrolap_protocol::QueryOutput;
use ferrolap_session::Engine;
use ferrolap_sql::{ParsedStatement, parse_statements};
use futures::StreamExt;

fn node(id: u64, roles: RoleSet) -> NodeInfo {
    NodeInfo::joining(
        NodeId(id),
        1_000 + id,
        roles,
        "default",
        NodeAddrs {
            rpc: format!("127.0.0.1:{}", 19000 + id),
            flight: format!("127.0.0.1:{}", 19100 + id),
            mysql: format!("127.0.0.1:{}", 9030 + id),
            http: format!("127.0.0.1:{}", 8030 + id),
        },
        NodeResources {
            cpu_cores: 8,
            memory_bytes: 16 << 30,
            cache_bytes: 4 << 30,
        },
        "az-a",
        BuildInfo {
            version: "0.1.0".into(),
            git_sha: "abc".into(),
        },
    )
}

async fn collect(output: QueryOutput) -> (Arc<arrow::datatypes::Schema>, Vec<RecordBatch>) {
    let QueryOutput::Rows { schema, mut stream } = output else {
        panic!("expected rows");
    };
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch.unwrap());
    }
    (schema, batches)
}

fn column_strings(batches: &[RecordBatch], index: usize) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        let array = batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..array.len() {
            out.push(array.value(row).to_owned());
        }
    }
    out
}

fn column_i64(batches: &[RecordBatch], index: usize) -> Vec<i64> {
    let mut out = Vec::new();
    for batch in batches {
        let array = batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..array.len() {
            out.push(array.value(row));
        }
    }
    out
}

fn column_i32(batches: &[RecordBatch], index: usize) -> Vec<i32> {
    let mut out = Vec::new();
    for batch in batches {
        let array = batch
            .column(index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..array.len() {
            out.push(array.value(row));
        }
    }
    out
}

#[test]
fn parses_show_compute_nodes_case_insensitively() {
    for sql in [
        "SHOW COMPUTE NODES",
        "show compute nodes",
        "Show Compute Nodes;",
    ] {
        let statements = parse_statements(sql).unwrap();
        assert_eq!(statements.len(), 1, "{sql}");
        assert!(
            matches!(statements[0], ParsedStatement::ShowComputeNodes),
            "{sql}"
        );
    }
    let trailing = parse_statements("SHOW COMPUTE NODES extra");
    assert!(trailing.is_err(), "{trailing:?}");
}

#[tokio::test]
async fn standalone_without_nodes_returns_empty_nine_columns() {
    let engine = Engine::open();
    let (schema, batches) = collect(engine.execute_sql("SHOW COMPUTE NODES").await.unwrap()).await;
    let names: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        names,
        [
            "NodeId",
            "State",
            "Roles",
            "RpcAddr",
            "FlightAddr",
            "MysqlAddr",
            "HttpAddr",
            "CpuCores",
            "MemoryBytes",
        ]
    );
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(7).data_type(), &DataType::Int32);
    assert_eq!(schema.field(8).data_type(), &DataType::Int64);
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn registered_nodes_are_listed_by_node_id_with_actual_states() {
    let meta = Arc::new(ferrolap_catalog::MemMetaStore::new());
    let engine =
        Engine::open_with_config_and_store(&Config::default(), Arc::clone(&meta) as Arc<_>)
            .unwrap();
    let registry = NodeRegistry::new(meta);

    let lease3 = registry
        .register(node(3, RoleSet::compute_only()), Duration::from_secs(600))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(3), 1_003, lease3.id)
        .await
        .unwrap();

    let lease1 = registry
        .register(node(1, RoleSet::all()), Duration::from_secs(600))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(1), 1_001, lease1.id)
        .await
        .unwrap();

    let lease2 = registry
        .register(node(2, RoleSet::all()), Duration::from_secs(600))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(2), 1_002, lease2.id)
        .await
        .unwrap();
    registry
        .begin_drain(NodeId(2), 1_002, lease2.id)
        .await
        .unwrap();

    registry
        .register(node(4, RoleSet::metadata_only()), Duration::from_secs(600))
        .await
        .unwrap();

    let lease5 = registry
        .register(node(5, RoleSet::all()), Duration::from_secs(600))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(5), 1_005, lease5.id)
        .await
        .unwrap();
    registry
        .begin_drain(NodeId(5), 1_005, lease5.id)
        .await
        .unwrap();
    registry
        .mark_decommissioned(NodeId(5), 1_005, lease5.id)
        .await
        .unwrap();

    let (_, batches) = collect(engine.execute_sql("show compute nodes").await.unwrap()).await;
    assert_eq!(column_i64(&batches, 0), vec![1, 2, 3, 4, 5]);
    assert_eq!(
        column_strings(&batches, 1),
        vec!["Active", "Draining", "Active", "Joining", "Decommissioned",]
    );
    assert_eq!(
        column_strings(&batches, 2),
        vec![
            "metadata,compute",
            "metadata,compute",
            "compute",
            "metadata",
            "metadata,compute",
        ]
    );
    assert_eq!(
        column_strings(&batches, 3),
        vec![
            "127.0.0.1:19001",
            "127.0.0.1:19002",
            "127.0.0.1:19003",
            "127.0.0.1:19004",
            "127.0.0.1:19005",
        ]
    );
    assert_eq!(column_strings(&batches, 4)[0], "127.0.0.1:19101");
    assert_eq!(column_strings(&batches, 5)[0], "127.0.0.1:9031");
    assert_eq!(column_strings(&batches, 6)[0], "127.0.0.1:8031");
    assert_eq!(column_i32(&batches, 7), vec![8, 8, 8, 8, 8]);
    assert_eq!(column_i64(&batches, 8), vec![16 << 30; 5]);
}
