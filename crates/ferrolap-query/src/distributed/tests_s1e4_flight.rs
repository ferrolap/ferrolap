//! Stage A unit & two-port loopback tests for S1-E4 Arrow Flight data-plane Exchange.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{Action, Criteria, Empty, FlightDescriptor, Ticket};
use datafusion::arrow::array::{BinaryArray, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{ErrorKind, NodeId, QueryId};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tonic::transport::Endpoint;

use crate::distributed::dispatcher::InstanceAssignment;
use crate::distributed::exchange::RecordBatchMessage;
use crate::distributed::flight_exchange::{
    ExchangeTicket, FlightExchangeBridge, FlightExchangeClient, FlightExchangeServer,
    FlightExchangeServerHandle, FlightExchangeService, build_flight_addr_map,
    resolve_instance_flight_addr, resolve_node_flight_addr,
};
use crate::distributed::fragment::{FragmentId, InstanceId};

fn loopback_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

fn sample_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]))
}

fn make_batch(start: i64, count: usize) -> RecordBatch {
    let ids: Vec<i64> = (start..start + count as i64).collect();
    let labels: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
    RecordBatch::try_new(
        sample_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .unwrap()
}

fn make_node(id: u64, state: NodeState, compute: bool, rpc: &str, flight: &str) -> NodeInfo {
    NodeInfo {
        format_version: 1,
        node_id: NodeId(id),
        roles: if compute {
            RoleSet::compute_only()
        } else {
            RoleSet::metadata_only()
        },
        compute_group: "default".to_string(),
        addrs: NodeAddrs {
            rpc: rpc.to_string(),
            flight: flight.to_string(),
            mysql: String::new(),
            http: String::new(),
        },
        resources: NodeResources::default(),
        zone: String::new(),
        build: BuildInfo::default(),
        state,
        started_ms: 1_000 + id,
    }
}

#[test]
fn ticket_roundtrip_and_invalid_rejected() {
    let ticket = ExchangeTicket::new(QueryId(42), FragmentId(7), 3, NodeId(9), 11);
    let wire_ticket = ticket.to_ticket().unwrap();
    let decoded_ticket = ExchangeTicket::from_ticket(&wire_ticket).unwrap();
    assert_eq!(decoded_ticket, ticket);

    let wire_desc = ticket.to_descriptor().unwrap();
    assert_eq!(wire_desc.r#type, DescriptorType::Cmd as i32);
    let decoded_desc = ExchangeTicket::from_descriptor(&wire_desc).unwrap();
    assert_eq!(decoded_desc, ticket);

    // Malformed JSON
    let err = ExchangeTicket::from_json_bytes(b"not-json").unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);

    // Missing field
    let err = ExchangeTicket::from_json_bytes(
        br#"{"query_id":1,"fragment_id":2,"partition_id":0,"sender_node":3}"#,
    )
    .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);

    // Extra unknown field
    let err = ExchangeTicket::from_json_bytes(
        br#"{"query_id":1,"fragment_id":2,"partition_id":0,"sender_node":3,"epoch":1,"extra":true}"#,
    )
    .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);

    // Wrong descriptor type (PATH instead of CMD)
    let path_desc = FlightDescriptor::new_path(vec!["a".to_string()]);
    let err = ExchangeTicket::from_descriptor(&path_desc).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
}

#[tokio::test]
async fn two_port_loopback_multi_partition_concurrent_put_get() {
    let server_a = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let server_b = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    assert_ne!(server_a.addr().port(), server_b.addr().port());

    let client = FlightExchangeClient::new();
    let query_id = QueryId(101);
    let fragment_id = FragmentId(2);
    let partitions = 4u32;

    let mut handles = Vec::new();
    for part in 0..partitions {
        let target_server = if part % 2 == 0 { &server_a } else { &server_b };
        let endpoint = target_server.endpoint();
        let cancel = CancellationToken::new();
        target_server
            .service()
            .register_channel_default(query_id, fragment_id, part, cancel.clone())
            .await
            .unwrap();

        let ticket = ExchangeTicket::new(query_id, fragment_id, part, NodeId(1), 1);
        let push_client = client.clone();
        let pull_client = client.clone();
        let push_endpoint = endpoint.clone();
        let pull_endpoint = endpoint.clone();
        let push_cancel = cancel.clone();
        let pull_cancel = cancel.clone();

        let h = tokio::spawn(async move {
            let (in_tx, in_rx) = mpsc::channel(4);
            let (out_tx, mut out_rx) = mpsc::channel(4);

            let base = i64::from(part) * 100;
            let expected_b1 = make_batch(base, 5);
            let expected_b2 = make_batch(base + 5, 7);

            let producer = tokio::spawn(async move {
                in_tx
                    .send(RecordBatchMessage::Batch(expected_b1))
                    .await
                    .unwrap();
                in_tx
                    .send(RecordBatchMessage::Batch(expected_b2))
                    .await
                    .unwrap();
                in_tx.send(RecordBatchMessage::Eos).await.unwrap();
            });

            let push_task = tokio::spawn(async move {
                push_client
                    .push(&push_endpoint, &ticket, in_rx, push_cancel)
                    .await
            });
            let pull_task = tokio::spawn(async move {
                pull_client
                    .pull(&pull_endpoint, &ticket, out_tx, pull_cancel)
                    .await
            });

            let mut received = Vec::new();
            let mut saw_eos = false;
            while let Some(msg) = out_rx.recv().await {
                match msg {
                    RecordBatchMessage::Batch(b) => received.push(b),
                    RecordBatchMessage::Eos => {
                        saw_eos = true;
                        break;
                    }
                }
            }

            producer.await.unwrap();
            push_task.await.unwrap().unwrap();
            pull_task.await.unwrap().unwrap();
            assert!(saw_eos);

            let total_rows: usize = received.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(total_rows, 12);
            let mut ids = Vec::new();
            let mut labels = Vec::new();
            for batch in received {
                let id_col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let lbl_col = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    ids.push(id_col.value(i));
                    labels.push(lbl_col.value(i).to_string());
                }
            }
            let expected_ids: Vec<i64> = (base..base + 12).collect();
            let expected_labels: Vec<String> =
                expected_ids.iter().map(|i| format!("row-{i}")).collect();
            assert_eq!(ids, expected_ids);
            assert_eq!(labels, expected_labels);
        });
        handles.push(h);
    }

    for h in handles {
        h.await.unwrap();
    }

    // Connection pool reuses one channel per server endpoint.
    assert_eq!(client.pooled_channel_count().await, 2);
    assert_eq!(server_a.service().pending_channel_count().await, 0);
    assert_eq!(server_b.service().pending_channel_count().await, 0);
    assert_eq!(server_a.service().active_stream_count().await, 0);
    assert_eq!(server_b.service().active_stream_count().await, 0);

    server_a.shutdown().await.unwrap();
    server_b.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_batch_preserves_schema_and_zero_batch_eos() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let client = FlightExchangeClient::new();

    // Case 1: empty 0-row RecordBatch preserves schema end-to-end.
    let q1 = QueryId(201);
    let f1 = FragmentId(1);
    let cancel1 = CancellationToken::new();
    server
        .service()
        .register_channel_default(q1, f1, 0, cancel1.clone())
        .await
        .unwrap();
    let ticket1 = ExchangeTicket::new(q1, f1, 0, NodeId(1), 1);

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, mut out_rx) = mpsc::channel(4);
    let empty_batch = RecordBatch::new_empty(sample_schema());
    in_tx
        .send(RecordBatchMessage::Batch(empty_batch))
        .await
        .unwrap();
    in_tx.send(RecordBatchMessage::Eos).await.unwrap();

    let ep = server.endpoint();
    let (push_res, pull_res) = tokio::join!(
        client.push(&ep, &ticket1, in_rx, cancel1.clone()),
        client.pull(&ep, &ticket1, out_tx, cancel1.clone()),
    );
    push_res.unwrap();
    pull_res.unwrap();

    let first = out_rx.recv().await.unwrap();
    match first {
        RecordBatchMessage::Batch(batch) => {
            assert_eq!(batch.num_rows(), 0);
            assert_eq!(batch.schema(), sample_schema());
        }
        RecordBatchMessage::Eos => panic!("expected empty batch before Eos"),
    }
    assert!(matches!(out_rx.recv().await, Some(RecordBatchMessage::Eos)));

    // Case 2: zero batches (immediate Eos) still completes cleanly.
    let q2 = QueryId(202);
    let cancel2 = CancellationToken::new();
    server
        .service()
        .register_channel_default(q2, f1, 0, cancel2.clone())
        .await
        .unwrap();
    let ticket2 = ExchangeTicket::new(q2, f1, 0, NodeId(1), 1);

    let (in_tx2, in_rx2) = mpsc::channel(4);
    let (out_tx2, mut out_rx2) = mpsc::channel(4);
    in_tx2.send(RecordBatchMessage::Eos).await.unwrap();

    let (push_res2, pull_res2) = tokio::join!(
        client.push(&ep, &ticket2, in_rx2, cancel2.clone()),
        client.pull(&ep, &ticket2, out_tx2, cancel2.clone()),
    );
    push_res2.unwrap();
    pull_res2.unwrap();
    assert!(matches!(
        out_rx2.recv().await,
        Some(RecordBatchMessage::Eos)
    ));

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn flight_exchange_bridge_sender_and_receiver_roundtrip() {
    let server_a = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let server_b = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());

    let query_id = QueryId(301);
    let fragment_id = FragmentId(4);
    let cancel = CancellationToken::new();
    server_b
        .service()
        .register_channel_default(query_id, fragment_id, 0, cancel.clone())
        .await
        .unwrap();

    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(10), 2);
    // Producer on node A sends via open_remote_sender to node B's Flight server.
    let sender_bridge =
        bridge.open_remote_sender(query_id, server_b.endpoint(), ticket, 4, cancel.clone());
    // Consumer pulls from node B's Flight server via open_remote_receiver.
    let receiver_bridge =
        bridge.open_remote_receiver(query_id, server_b.endpoint(), ticket, 4, cancel.clone());

    // Sender bridge has no local receiver.
    assert!(sender_bridge.handle.take_receiver().await.is_err());

    let mut local_rx = receiver_bridge.handle.take_receiver().await.unwrap();
    let producer = tokio::spawn(async move {
        sender_bridge
            .handle
            .send_batch(make_batch(10, 3))
            .await
            .unwrap();
        sender_bridge
            .handle
            .send_batch(make_batch(20, 4))
            .await
            .unwrap();
        sender_bridge.handle.send_eos().await.unwrap();
        sender_bridge.task.await.unwrap().unwrap();
    });

    let mut batches = Vec::new();
    let mut saw_eos = false;
    while let Some(msg) = receiver_bridge
        .handle
        .recv_message(&mut local_rx)
        .await
        .unwrap()
    {
        match msg {
            RecordBatchMessage::Batch(b) => batches.push(b),
            RecordBatchMessage::Eos => {
                saw_eos = true;
                break;
            }
        }
    }
    producer.await.unwrap();
    receiver_bridge.task.await.unwrap().unwrap();

    assert!(saw_eos);
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..b.num_rows()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ids, vec![10, 11, 12, 20, 21, 22, 23]);

    server_a.shutdown().await.unwrap();
    server_b.shutdown().await.unwrap();
}

#[tokio::test]
async fn large_payload_over_16mib_auto_splits_and_streams() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let client = FlightExchangeClient::new();
    let query_id = QueryId(401);
    let fragment_id = FragmentId(5);
    let cancel = CancellationToken::new();

    server
        .service()
        .register_channel_default(query_id, fragment_id, 0, cancel.clone())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);

    // 3 batches x 64 rows x 100 KiB = ~19.2 MiB (> 16 MiB total, > 6 MiB per batch,
    // well above tonic's default 4 MiB frame limit).
    let schema = Arc::new(Schema::new(vec![
        Field::new("seq", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]));
    let chunk = vec![0xABu8; 100 * 1024];
    let rows_per_batch = 64usize;
    let num_batches = 3usize;
    let expected_total_rows = rows_per_batch * num_batches;
    let expected_total_bytes = expected_total_rows * chunk.len();
    assert!(expected_total_bytes > 16 * 1024 * 1024);

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, mut out_rx) = mpsc::channel(4);

    let producer = tokio::spawn({
        let schema = schema.clone();
        async move {
            for b in 0..num_batches {
                let start = (b * rows_per_batch) as i64;
                let seqs: Vec<i64> = (start..start + rows_per_batch as i64).collect();
                let payloads: Vec<&[u8]> = vec![chunk.as_slice(); rows_per_batch];
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(seqs)),
                        Arc::new(BinaryArray::from(payloads)),
                    ],
                )
                .unwrap();
                in_tx.send(RecordBatchMessage::Batch(batch)).await.unwrap();
            }
            in_tx.send(RecordBatchMessage::Eos).await.unwrap();
        }
    });

    let ep = server.endpoint();
    let push_task = tokio::spawn({
        let client = client.clone();
        let ep = ep.clone();
        let cancel = cancel.clone();
        async move { client.push(&ep, &ticket, in_rx, cancel).await }
    });
    let pull_task = tokio::spawn({
        let client = client.clone();
        let ep = ep.clone();
        let cancel = cancel.clone();
        async move { client.pull(&ep, &ticket, out_tx, cancel).await }
    });

    let mut got_rows = 0usize;
    let mut got_bytes = 0usize;
    let mut saw_eos = false;
    while let Some(msg) = out_rx.recv().await {
        match msg {
            RecordBatchMessage::Batch(batch) => {
                let seqs = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let bins = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    assert_eq!(seqs.value(i), got_rows as i64);
                    got_bytes += bins.value(i).len();
                    got_rows += 1;
                }
            }
            RecordBatchMessage::Eos => {
                saw_eos = true;
                break;
            }
        }
    }

    producer.await.unwrap();
    push_task.await.unwrap().unwrap();
    pull_task.await.unwrap().unwrap();

    assert!(saw_eos);
    assert_eq!(got_rows, expected_total_rows);
    assert_eq!(got_bytes, expected_total_bytes);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn backpressure_blocks_sender_and_cancel_converges_within_1s() {
    let service = FlightExchangeService::new().with_default_capacity(2);
    let server = FlightExchangeServer::start(loopback_addr(), service)
        .await
        .unwrap();
    let client = FlightExchangeClient::new();

    let query_id = QueryId(501);
    let fragment_id = FragmentId(9);
    let cancel = CancellationToken::new();
    server
        .service()
        .register_channel(query_id, fragment_id, 0, 2, cancel.clone())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);

    let (in_tx, in_rx) = mpsc::channel(2);
    let push_task = tokio::spawn({
        let client = client.clone();
        let ep = server.endpoint();
        let cancel = cancel.clone();
        async move { client.push(&ep, &ticket, in_rx, cancel).await }
    });

    // Downstream never calls do_get; push enough batches to fill server bounded channel (cap=2)
    // and local mpsc channel (cap=2), proving backpressure blocks without unbounded buffering.
    let producer = tokio::spawn(async move {
        for i in 0..64i64 {
            if in_tx
                .send(RecordBatchMessage::Batch(make_batch(i * 10, 10)))
                .await
                .is_err()
            {
                return i;
            }
        }
        let _ = in_tx.send(RecordBatchMessage::Eos).await;
        64
    });

    // Wait briefly and verify push is still blocked (has not finished all 64 batches).
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !push_task.is_finished(),
        "do_put must block under backpressure"
    );

    let start = Instant::now();
    server.service().cancel_query(query_id).await;
    let push_res = tokio::time::timeout(Duration::from_secs(1), push_task)
        .await
        .expect("push did not converge within 1s")
        .unwrap();
    let elapsed = start.elapsed();
    assert!(elapsed < Duration::from_secs(1), "cancel took {elapsed:?}");

    let err = push_res.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Cancelled);

    let _ = tokio::time::timeout(Duration::from_secs(1), producer)
        .await
        .expect("producer did not exit after cancel");

    // Registry entries and active streams must be cleaned up.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(server.service().pending_channel_count().await, 0);
    assert_eq!(server.service().active_stream_count().await, 0);
    assert_eq!(server.service().tracked_query_count().await, 0);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn unknown_ticket_and_unimplemented_rpcs_rejected() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let client = FlightExchangeClient::new();
    let unknown_ticket = ExchangeTicket::new(QueryId(999), FragmentId(1), 0, NodeId(1), 1);

    // do_get with unknown ticket -> InvalidArgument (mapped from gRPC NOT_FOUND).
    let (out_tx, _out_rx) = mpsc::channel(2);
    let get_err = client
        .pull(
            &server.endpoint(),
            &unknown_ticket,
            out_tx,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(get_err.kind(), &ErrorKind::InvalidArgument);

    // do_put with unknown ticket -> InvalidArgument (mapped from gRPC NOT_FOUND).
    let (in_tx, in_rx) = mpsc::channel(2);
    in_tx.send(RecordBatchMessage::Eos).await.unwrap();
    let put_err = client
        .push(
            &server.endpoint(),
            &unknown_ticket,
            in_rx,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(put_err.kind(), &ErrorKind::InvalidArgument);

    // Unused FlightService RPCs return UNIMPLEMENTED.
    let channel = Endpoint::from_shared(format!("http://{}", server.endpoint()))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut raw = FlightServiceClient::new(channel);

    assert_eq!(
        raw.get_flight_info(FlightDescriptor::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        raw.poll_flight_info(FlightDescriptor::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        raw.get_schema(FlightDescriptor::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        raw.list_flights(Criteria::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        raw.do_action(Action::default()).await.unwrap_err().code(),
        Code::Unimplemented
    );
    assert_eq!(
        raw.list_actions(Empty::default()).await.unwrap_err().code(),
        Code::Unimplemented
    );
    // Invalid ticket JSON on do_get returns INVALID_ARGUMENT.
    assert_eq!(
        raw.do_get(Ticket::new("bad-json"))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    server.shutdown().await.unwrap();
}

#[test]
fn address_resolution_active_inactive_and_empty_flight() {
    let active_nodes = vec![
        make_node(
            1,
            NodeState::Active,
            true,
            "127.0.0.1:18001",
            "127.0.0.1:18101",
        ),
        make_node(2, NodeState::Active, true, "127.0.0.1:18002", ""),
        make_node(
            3,
            NodeState::Draining,
            true,
            "127.0.0.1:18003",
            "127.0.0.1:18103",
        ),
        make_node(
            4,
            NodeState::Active,
            false,
            "127.0.0.1:18004",
            "127.0.0.1:18104",
        ),
    ];

    let map = build_flight_addr_map(&active_nodes);
    assert_eq!(map.len(), 1);
    assert_eq!(
        map.get(&NodeId(1)).map(String::as_str),
        Some("127.0.0.1:18101")
    );

    let assignment = |node_id: u64| InstanceAssignment {
        instance: InstanceId {
            query: QueryId(1),
            fragment: FragmentId(0),
            index: 0,
        },
        node: NodeId(node_id),
        files: Vec::new(),
        row_visibility: None,
    };

    // Active compute node with flight addr -> succeeds.
    assert_eq!(
        resolve_instance_flight_addr(&assignment(1), &active_nodes).unwrap(),
        "127.0.0.1:18101"
    );

    // Active compute node with empty flight addr (even with rpc set) -> Unsupported (no fallback).
    let err = resolve_instance_flight_addr(&assignment(2), &active_nodes).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);

    // Draining node -> Unsupported.
    let err = resolve_instance_flight_addr(&assignment(3), &active_nodes).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);

    // Metadata-only node (compute=false) -> Unsupported.
    let err = resolve_instance_flight_addr(&assignment(4), &active_nodes).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);

    // Unknown node -> Unsupported.
    let err = resolve_node_flight_addr(NodeId(99), &active_nodes).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
}

#[tokio::test]
async fn bridge_cancels_local_handle_on_remote_error() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
    let query_id = QueryId(601);
    let unknown_ticket = ExchangeTicket::new(query_id, FragmentId(1), 0, NodeId(1), 1);

    // Receiver bridge targeting an unregistered ticket must cancel handle.cancel so local side unblocks.
    let cancel = CancellationToken::new();
    let recv_bridge = bridge.open_remote_receiver(
        query_id,
        server.endpoint(),
        unknown_ticket,
        2,
        cancel.clone(),
    );
    let mut rx = recv_bridge.handle.take_receiver().await.unwrap();

    let task_err = recv_bridge.task.await.unwrap().unwrap_err();
    assert_eq!(task_err.kind(), &ErrorKind::InvalidArgument);
    assert!(recv_bridge.handle.cancel.is_cancelled());

    let local_err = recv_bridge.handle.recv_message(&mut rx).await.unwrap_err();
    assert_eq!(local_err.kind(), &ErrorKind::Cancelled);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn address_resolution_from_node_registry_active_and_unsupported() {
    use crate::distributed::flight_exchange::resolve_assignment_flight_addr_from_registry;
    use ferrolap_catalog::{DEFAULT_NODE_LEASE_TTL, MemMetaStore, NodeRegistry};

    let store = Arc::new(MemMetaStore::new());
    let registry = NodeRegistry::new(Arc::clone(&store));

    // Node 1: Active compute node with flight address.
    let id1 = registry.allocate_node_id().await.unwrap();
    let mut info1 = make_node(
        id1.0,
        NodeState::Joining,
        true,
        "127.0.0.1:18201",
        "127.0.0.1:18301",
    );
    info1.node_id = id1;
    let lease1 = registry
        .register(info1.clone(), DEFAULT_NODE_LEASE_TTL)
        .await
        .unwrap();
    registry
        .mark_active(id1, info1.started_ms, lease1.id)
        .await
        .unwrap();

    // Node 2: Active compute node with empty flight address (rpc set, must not fall back).
    let id2 = registry.allocate_node_id().await.unwrap();
    let mut info2 = make_node(id2.0, NodeState::Joining, true, "127.0.0.1:18202", "");
    info2.node_id = id2;
    let lease2 = registry
        .register(info2.clone(), DEFAULT_NODE_LEASE_TTL)
        .await
        .unwrap();
    registry
        .mark_active(id2, info2.started_ms, lease2.id)
        .await
        .unwrap();

    // Node 3: Joining (not Active) compute node with flight address.
    let id3 = registry.allocate_node_id().await.unwrap();
    let mut info3 = make_node(
        id3.0,
        NodeState::Joining,
        true,
        "127.0.0.1:18203",
        "127.0.0.1:18303",
    );
    info3.node_id = id3;
    let _lease3 = registry
        .register(info3, DEFAULT_NODE_LEASE_TTL)
        .await
        .unwrap();

    let mk_assign = |node: NodeId| InstanceAssignment {
        instance: InstanceId {
            query: QueryId(77),
            fragment: FragmentId(1),
            index: 0,
        },
        node,
        files: Vec::new(),
        row_visibility: None,
    };

    assert_eq!(
        resolve_assignment_flight_addr_from_registry(&mk_assign(id1), &registry)
            .await
            .unwrap(),
        "127.0.0.1:18301"
    );

    let err_empty = resolve_assignment_flight_addr_from_registry(&mk_assign(id2), &registry)
        .await
        .unwrap_err();
    assert_eq!(err_empty.kind(), &ErrorKind::Unsupported);

    let err_joining = resolve_assignment_flight_addr_from_registry(&mk_assign(id3), &registry)
        .await
        .unwrap_err();
    assert_eq!(err_joining.kind(), &ErrorKind::Unsupported);

    let err_missing =
        resolve_assignment_flight_addr_from_registry(&mk_assign(NodeId(999)), &registry)
            .await
            .unwrap_err();
    assert_eq!(err_missing.kind(), &ErrorKind::Unsupported);
}

#[tokio::test]
async fn pull_cancel_converges_within_1s_and_cleans_registry() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let client = FlightExchangeClient::new();
    let query_id = QueryId(502);
    let fragment_id = FragmentId(3);
    let cancel = CancellationToken::new();

    server
        .service()
        .register_channel_default(query_id, fragment_id, 0, cancel.clone())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);

    let (out_tx, _out_rx) = mpsc::channel(4);
    let pull_task = tokio::spawn({
        let client = client.clone();
        let ep = server.endpoint();
        let cancel = cancel.clone();
        async move { client.pull(&ep, &ticket, out_tx, cancel).await }
    });

    // Give do_get time to attach and wait on rx.recv().
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!pull_task.is_finished());

    let start = Instant::now();
    server.service().cancel_query(query_id).await;
    let res = tokio::time::timeout(Duration::from_secs(1), pull_task)
        .await
        .expect("pull did not converge within 1s")
        .unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(res.unwrap_err().kind(), &ErrorKind::Cancelled);

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(server.service().pending_channel_count().await, 0);
    assert_eq!(server.service().active_stream_count().await, 0);
    assert_eq!(server.service().tracked_query_count().await, 0);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn sender_bridge_cancels_local_handle_on_remote_error() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
    let query_id = QueryId(602);
    let unknown_ticket = ExchangeTicket::new(query_id, FragmentId(2), 0, NodeId(1), 1);

    let cancel = CancellationToken::new();
    let sender_bridge =
        bridge.open_remote_sender(query_id, server.endpoint(), unknown_ticket, 2, cancel);
    sender_bridge.handle.send_eos().await.unwrap();

    let task_err = sender_bridge.task.await.unwrap().unwrap_err();
    assert_eq!(task_err.kind(), &ErrorKind::InvalidArgument);
    assert!(sender_bridge.handle.cancel.is_cancelled());

    let local_err = sender_bridge
        .handle
        .send_batch(make_batch(0, 1))
        .await
        .unwrap_err();
    assert_eq!(local_err.kind(), &ErrorKind::Cancelled);

    server.shutdown().await.unwrap();
}

/// Builds a batch whose column is a dictionary of dictionaries, which Arrow IPC
/// (and therefore the Flight encoder) refuses to encode.
fn make_unencodable_batch() -> RecordBatch {
    use datafusion::arrow::array::{Array, DictionaryArray, Int8Array};
    use datafusion::arrow::datatypes::Int8Type;

    let inner: DictionaryArray<Int8Type> = DictionaryArray::try_new(
        Int8Array::from(vec![0, 1]),
        Arc::new(StringArray::from(vec!["a", "b"])),
    )
    .unwrap();
    let outer: DictionaryArray<Int8Type> =
        DictionaryArray::try_new(Int8Array::from(vec![0, 1]), Arc::new(inner)).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "nested_dict",
        outer.data_type().clone(),
        true,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(outer)]).unwrap()
}

#[tokio::test]
async fn push_encoding_failure_is_reported_and_not_treated_as_success() {
    use datafusion::arrow::array::Array;

    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let client = FlightExchangeClient::new();
    let query_id = QueryId(701);
    let fragment_id = FragmentId(3);
    let cancel = CancellationToken::new();
    server
        .service()
        .register_channel_default(query_id, fragment_id, 0, cancel.clone())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);

    let bad = make_unencodable_batch();
    assert!(matches!(
        bad.column(0).data_type(),
        DataType::Dictionary(_, _)
    ));

    let (tx, rx) = mpsc::channel(4);
    tx.send(RecordBatchMessage::Batch(make_batch(0, 2)))
        .await
        .unwrap();
    tx.send(RecordBatchMessage::Batch(bad)).await.unwrap();
    tx.send(RecordBatchMessage::Batch(make_batch(10, 2)))
        .await
        .unwrap();
    tx.send(RecordBatchMessage::Eos).await.unwrap();
    drop(tx);

    let result = client.push(&server.endpoint(), &ticket, rx, cancel).await;
    let err = result.expect_err("encoding failure must not be reported as push success");
    assert_ne!(err.kind(), &ErrorKind::Cancelled);

    // 失败标记携带原始编码错误信息，do_get 应把它透出给协调端。
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
    let (_, outcome) = tokio::time::timeout(
        Duration::from_secs(10),
        drain_remote_receiver(
            &bridge,
            &server.endpoint(),
            query_id,
            ticket,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("do_get must not hang");
    let get_err = outcome.expect_err("encoding failure must make do_get fail");
    assert!(
        get_err.message().contains(err.message()),
        "do_get error {:?} should carry original encoding error {:?}",
        get_err.message(),
        err.message()
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn sender_bridge_cancels_local_handle_on_encoding_failure() {
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
    let query_id = QueryId(702);
    let fragment_id = FragmentId(3);
    let cancel = CancellationToken::new();
    server
        .service()
        .register_channel_default(query_id, fragment_id, 1, cancel.clone())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 1, NodeId(1), 1);

    let sender_bridge = bridge.open_remote_sender(query_id, server.endpoint(), ticket, 4, cancel);
    sender_bridge
        .handle
        .send_batch(make_batch(0, 2))
        .await
        .unwrap();
    sender_bridge
        .handle
        .send_batch(make_unencodable_batch())
        .await
        .unwrap();
    let _ = sender_bridge.handle.send_eos().await;

    let task_err = tokio::time::timeout(Duration::from_secs(10), sender_bridge.task)
        .await
        .expect("sender bridge task must finish")
        .unwrap()
        .expect_err("encoding failure must fail the sender bridge task");
    assert_ne!(task_err.kind(), &ErrorKind::Cancelled);
    assert!(sender_bridge.handle.cancel.is_cancelled());

    let local_err = sender_bridge
        .handle
        .send_batch(make_batch(20, 1))
        .await
        .unwrap_err();
    assert_eq!(local_err.kind(), &ErrorKind::Cancelled);

    server.shutdown().await.unwrap();
}

/// 通过桥接收端拉取，直到 Eos 或出错；返回 (收到的批次, 结束结果)。
async fn drain_remote_receiver(
    bridge: &FlightExchangeBridge,
    addr: &str,
    query_id: QueryId,
    ticket: ExchangeTicket,
    cancel: CancellationToken,
) -> (Vec<RecordBatch>, ferrolap_common::Result<()>) {
    let receiver = bridge.open_remote_receiver(query_id, addr.to_string(), ticket, 4, cancel);
    let mut local_rx = receiver.handle.take_receiver().await.unwrap();
    let mut batches = Vec::new();
    loop {
        match receiver.handle.recv_message(&mut local_rx).await {
            Ok(Some(RecordBatchMessage::Batch(b))) => batches.push(b),
            Ok(Some(RecordBatchMessage::Eos)) | Ok(None) => break,
            Err(err) => {
                // 拉取失败时桥接任务会取消本地句柄，recv_message 可能先看到取消；
                // 以拉取任务本身的结果为准，保留服务端返回的原始错误。
                let task = receiver.task.await.unwrap();
                return (batches, task.and(Err(err)));
            }
        }
    }
    let task = receiver.task.await.unwrap();
    (batches, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_sender_without_any_message_makes_do_get_fail() {
    // B1：取得发送句柄后不发送任何批次和 Eos，直接丢弃。do_get 必须以错误结束，
    // 不能把该分区当作正常的空分区。
    for i in 0..20u64 {
        let server = FlightExchangeServerHandle::bind(loopback_addr())
            .await
            .unwrap();
        let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
        let query_id = QueryId(800 + i);
        let fragment_id = FragmentId(1);
        let cancel = CancellationToken::new();
        server
            .service()
            .register_channel_default(query_id, fragment_id, 0, CancellationToken::new())
            .await
            .unwrap();
        let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);
        let sender =
            bridge.open_remote_sender(query_id, server.endpoint(), ticket, 4, cancel.clone());
        drop(sender.handle);
        let _ = tokio::time::timeout(Duration::from_secs(10), sender.task)
            .await
            .expect("push task must finish");

        let (batches, outcome) = tokio::time::timeout(
            Duration::from_secs(10),
            drain_remote_receiver(
                &bridge,
                &server.endpoint(),
                query_id,
                ticket,
                CancellationToken::new(),
            ),
        )
        .await
        .expect("do_get must not hang");
        let err = outcome.expect_err(&format!(
            "iteration {i}: dropped sender without Eos must make do_get fail, got {} batches",
            batches.len()
        ));
        assert_eq!(err.kind(), &ErrorKind::Internal, "iteration {i}: {err:?}");
        assert!(
            err.message()
                .contains("sender dropped before sending any batch or Eos"),
            "iteration {i}: {}",
            err.message()
        );
        assert!(batches.is_empty());
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_sender_after_batches_without_eos_makes_do_get_fail() {
    // 发送若干批次后不发 Eos 就丢弃句柄：do_get 必须以错误结束。
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
    let query_id = QueryId(830);
    let fragment_id = FragmentId(1);
    let cancel = CancellationToken::new();
    server
        .service()
        .register_channel_default(query_id, fragment_id, 0, CancellationToken::new())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);
    let sender = bridge.open_remote_sender(query_id, server.endpoint(), ticket, 4, cancel.clone());
    sender.handle.send_batch(make_batch(0, 3)).await.unwrap();
    drop(sender.handle);
    let _ = tokio::time::timeout(Duration::from_secs(10), sender.task)
        .await
        .expect("push task must finish");
    let (_, outcome) = tokio::time::timeout(
        Duration::from_secs(10),
        drain_remote_receiver(
            &bridge,
            &server.endpoint(),
            query_id,
            ticket,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("do_get must not hang");
    let err = outcome.expect_err("sender dropped without Eos must make do_get fail");
    assert_eq!(err.kind(), &ErrorKind::Internal, "{err:?}");
    assert!(
        err.message().contains("sender ended without sending Eos"),
        "{}",
        err.message()
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_do_put_without_end_marker_makes_do_get_fail() {
    // 原始 do_put 客户端发送描述符和数据后直接关闭请求流，不附加任何结束标记：
    // do_get 必须以错误结束。
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use futures::TryStreamExt;

    for with_data in [false, true] {
        let server = FlightExchangeServerHandle::bind(loopback_addr())
            .await
            .unwrap();
        let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
        let query_id = QueryId(if with_data { 841 } else { 840 });
        let fragment_id = FragmentId(1);
        server
            .service()
            .register_channel_default(query_id, fragment_id, 0, CancellationToken::new())
            .await
            .unwrap();
        let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);

        let channel = Endpoint::from_shared(format!("http://{}", server.endpoint()))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut raw = FlightServiceClient::new(channel);
        let descriptor = ticket.to_descriptor().unwrap();
        let outbound: Vec<arrow_flight::FlightData> = if with_data {
            FlightDataEncoderBuilder::new()
                .with_flight_descriptor(Some(descriptor))
                .build(futures::stream::iter(vec![Ok(make_batch(0, 3))]))
                .try_collect()
                .await
                .unwrap()
        } else {
            vec![arrow_flight::FlightData {
                flight_descriptor: Some(descriptor),
                ..Default::default()
            }]
        };
        let resp = raw.do_put(futures::stream::iter(outbound)).await;
        if let Ok(resp) = resp {
            let mut acks = resp.into_inner();
            while let Ok(Some(_)) = acks.message().await {}
        }

        let (_, outcome) = tokio::time::timeout(
            Duration::from_secs(10),
            drain_remote_receiver(
                &bridge,
                &server.endpoint(),
                query_id,
                ticket,
                CancellationToken::new(),
            ),
        )
        .await
        .expect("do_get must not hang");
        let err = outcome.expect_err(&format!(
            "with_data={with_data}: do_put stream without end marker must make do_get fail"
        ));
        assert_eq!(err.kind(), &ErrorKind::Internal, "{err:?}");
        assert!(
            err.message().contains("ended before its completion marker"),
            "with_data={with_data}: {}",
            err.message()
        );
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_eos_without_batches_is_a_normal_empty_stream() {
    // 正常空分区：显式发送 Eos，do_get 正常结束。
    let server = FlightExchangeServerHandle::bind(loopback_addr())
        .await
        .unwrap();
    let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
    let query_id = QueryId(850);
    let fragment_id = FragmentId(1);
    let cancel = CancellationToken::new();
    server
        .service()
        .register_channel_default(query_id, fragment_id, 0, CancellationToken::new())
        .await
        .unwrap();
    let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);
    let sender = bridge.open_remote_sender(query_id, server.endpoint(), ticket, 4, cancel.clone());
    sender.handle.send_eos().await.unwrap();
    sender.task.await.unwrap().unwrap();
    let (batches, outcome) = tokio::time::timeout(
        Duration::from_secs(10),
        drain_remote_receiver(
            &bridge,
            &server.endpoint(),
            query_id,
            ticket,
            CancellationToken::new(),
        ),
    )
    .await
    .expect("do_get must not hang");
    outcome.expect("explicit Eos must end do_get normally");
    assert!(batches.iter().all(|b| b.num_rows() == 0));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn do_get_after_fail_query_returns_recorded_failure() {
    // 发布侧推送失败后调用 fail_query，之后协调端才发起 do_get：
    // 必须得到 fail_query 记录的原始错误，而不是 unknown channel 或空结果。
    for i in 0..20u64 {
        let server = FlightExchangeServerHandle::bind(loopback_addr())
            .await
            .unwrap();
        let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
        let query_id = QueryId(900 + i);
        let fragment_id = FragmentId(1);
        server
            .service()
            .register_channel_default(query_id, fragment_id, 0, CancellationToken::new())
            .await
            .unwrap();
        let ticket = ExchangeTicket::new(query_id, fragment_id, 0, NodeId(1), 1);
        let cause = ferrolap_common::Error::internal(
            "connect flight endpoint 127.0.0.1:1 transport error (test)",
        );
        server.service().fail_query(query_id, &cause).await;
        let (batches, outcome) = tokio::time::timeout(
            Duration::from_secs(10),
            drain_remote_receiver(
                &bridge,
                &server.endpoint(),
                query_id,
                ticket,
                CancellationToken::new(),
            ),
        )
        .await
        .expect("do_get must not hang");
        let err = outcome.expect_err("do_get after fail_query must fail");
        assert_eq!(err.kind(), &ErrorKind::Internal, "iteration {i}: {err:?}");
        assert!(
            err.message().contains(cause.message()),
            "iteration {i}: {}",
            err.message()
        );
        assert!(batches.is_empty());
        server.shutdown().await.unwrap();
    }
}
