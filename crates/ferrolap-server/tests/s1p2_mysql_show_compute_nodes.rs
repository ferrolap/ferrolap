//! S1-P2：MySQL 协议端到端执行 `SHOW COMPUTE NODES`。

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use ferrolap_catalog::{
    BuildInfo, MemMetaStore, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, RoleSet,
};
use ferrolap_common::{Config, NodeId};
use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;
const LOGIN_CAPS: u32 =
    CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_DEPRECATE_EOF;

const TYPE_LONG: u8 = 3;
const TYPE_LONGLONG: u8 = 8;
const TYPE_VAR_STRING: u8 = 253;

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

async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(10), read_packet_inner(stream))
        .await
        .expect("timed out reading MySQL packet")
}

async fn read_packet_inner(stream: &mut TcpStream) -> Vec<u8> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await.unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.unwrap();
    payload
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    let mut header = (payload.len() as u32).to_le_bytes();
    header[3] = seq;
    stream.write_all(&header).await.unwrap();
    stream.write_all(payload).await.unwrap();
}

async fn raw_login(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let _greeting = read_packet(&mut stream).await;
    let mut body = Vec::new();
    body.extend_from_slice(&LOGIN_CAPS.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0);
    body.extend_from_slice(b"mysql_native_password\0");
    write_packet(&mut stream, 1, &body).await;
    let payload = read_packet(&mut stream).await;
    assert_eq!(payload[0], 0x00, "login failed: {payload:?}");
    stream
}

fn read_lenenc_int(buf: &[u8], index: &mut usize) -> u64 {
    let first = buf[*index];
    *index += 1;
    match first {
        0x00..=0xfa => u64::from(first),
        0xfc => {
            let value = u16::from_le_bytes([buf[*index], buf[*index + 1]]);
            *index += 2;
            u64::from(value)
        }
        0xfd => {
            let value = u32::from_le_bytes([buf[*index], buf[*index + 1], buf[*index + 2], 0]);
            *index += 3;
            u64::from(value)
        }
        0xfe => {
            let value = u64::from_le_bytes(buf[*index..*index + 8].try_into().unwrap());
            *index += 8;
            value
        }
        marker => panic!("unexpected length-encoded integer marker: {marker:#x}"),
    }
}

fn read_lenenc_bytes<'a>(buf: &'a [u8], index: &mut usize) -> &'a [u8] {
    let len = read_lenenc_int(buf, index) as usize;
    let bytes = &buf[*index..*index + len];
    *index += len;
    bytes
}

fn column_name_and_type(payload: &[u8]) -> (String, u8) {
    let mut index = 0;
    let _catalog = read_lenenc_bytes(payload, &mut index);
    let _schema = read_lenenc_bytes(payload, &mut index);
    let _table = read_lenenc_bytes(payload, &mut index);
    let _org_table = read_lenenc_bytes(payload, &mut index);
    let name = read_lenenc_bytes(payload, &mut index);
    let _org_name = read_lenenc_bytes(payload, &mut index);
    let _fixed = read_lenenc_int(payload, &mut index);
    index += 2 + 4;
    let type_code = payload[index];
    (String::from_utf8(name.to_vec()).unwrap(), type_code)
}

fn row_values(payload: &[u8], columns: usize) -> Vec<Option<String>> {
    let mut index = 0;
    let mut values = Vec::new();
    for _ in 0..columns {
        if payload[index] == 0xfb {
            index += 1;
            values.push(None);
        } else {
            let bytes = read_lenenc_bytes(payload, &mut index);
            values.push(Some(String::from_utf8(bytes.to_vec()).unwrap()));
        }
    }
    values
}

async fn start(engine: Arc<Engine>) -> MysqlServer {
    MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine)
        .await
        .unwrap()
}

#[tokio::test]
async fn mysql_show_compute_nodes_encodes_columns_and_rows() {
    let meta = Arc::new(MemMetaStore::new());
    let engine = Arc::new(
        Engine::open_with_config_and_store(&Config::default(), Arc::clone(&meta) as Arc<_>)
            .unwrap(),
    );
    let server = start(Arc::clone(&engine)).await;
    let mut stream = raw_login(server.local_addr()).await;

    let mut body = vec![0x03];
    body.extend_from_slice(b"SHOW COMPUTE NODES");
    write_packet(&mut stream, 0, &body).await;
    let count_payload = read_packet(&mut stream).await;
    let mut index = 0;
    assert_eq!(read_lenenc_int(&count_payload, &mut index), 9);
    let mut columns = Vec::new();
    for _ in 0..9 {
        columns.push(column_name_and_type(&read_packet(&mut stream).await));
    }
    assert_eq!(
        columns,
        vec![
            ("NodeId".to_owned(), TYPE_LONGLONG),
            ("State".to_owned(), TYPE_VAR_STRING),
            ("Roles".to_owned(), TYPE_VAR_STRING),
            ("RpcAddr".to_owned(), TYPE_VAR_STRING),
            ("FlightAddr".to_owned(), TYPE_VAR_STRING),
            ("MysqlAddr".to_owned(), TYPE_VAR_STRING),
            ("HttpAddr".to_owned(), TYPE_VAR_STRING),
            ("CpuCores".to_owned(), TYPE_LONG),
            ("MemoryBytes".to_owned(), TYPE_LONGLONG),
        ]
    );
    // CLIENT_DEPRECATE_EOF：列定义之后没有单独的 EOF，下一包就是行或结果结束包。
    let first = read_packet(&mut stream).await;
    assert!(
        first[0] == 0xfe && first.len() < 9,
        "standalone result should end right after columns: {first:?}"
    );

    let registry = NodeRegistry::new(meta);
    let lease1 = registry
        .register(node(1, RoleSet::all()), Duration::from_secs(600))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(1), 1_001, lease1.id)
        .await
        .unwrap();
    let lease2 = registry
        .register(node(2, RoleSet::compute_only()), Duration::from_secs(600))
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

    write_packet(&mut stream, 0, &body).await;
    let count_payload = read_packet(&mut stream).await;
    let mut index = 0;
    assert_eq!(read_lenenc_int(&count_payload, &mut index), 9);
    for _ in 0..9 {
        let _ = read_packet(&mut stream).await;
    }
    let mut rows = Vec::new();
    loop {
        let payload = read_packet(&mut stream).await;
        if payload[0] == 0xfe && payload.len() < 9 {
            break;
        }
        if payload[0] == 0x00 && payload.len() < 9 {
            break;
        }
        rows.push(row_values(&payload, 9));
    }
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert_eq!(rows[0][1].as_deref(), Some("Active"));
    assert_eq!(rows[0][2].as_deref(), Some("metadata,compute"));
    assert_eq!(rows[1][0].as_deref(), Some("2"));
    assert_eq!(rows[1][1].as_deref(), Some("Draining"));
    assert_eq!(rows[1][2].as_deref(), Some("compute"));
    assert_eq!(rows[1][7].as_deref(), Some("8"));
    assert_eq!(
        rows[1][8].as_deref(),
        Some((16u64 << 30).to_string().as_str())
    );
}
