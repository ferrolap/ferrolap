//! 经真实服务端路径读取 ColumnDefinition41，断言 P1 的 charset / decimals。

use std::net::SocketAddr;

use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::Engine;
use mysql_async::prelude::Queryable;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

const LOGIN_CAPS: u32 = CLIENT_PROTOCOL_41
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH
    | CLIENT_MULTI_RESULTS
    | CLIENT_DEPRECATE_EOF;

async fn start_engine() -> MysqlServer {
    let engine = Arc::new(Engine::open());
    MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine)
        .await
        .unwrap()
}

fn opts(server: &MysqlServer) -> mysql_async::OptsBuilder {
    mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some("root".to_owned()))
        .pass(Some("".to_owned()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800))
}

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await.unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.unwrap();
    (header[3], payload)
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    let mut header = (payload.len() as u32).to_le_bytes();
    header[3] = seq;
    stream.write_all(&header).await.unwrap();
    stream.write_all(payload).await.unwrap();
}

fn empty_root_handshake(capabilities: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0);
    body.extend_from_slice(b"mysql_native_password\0");
    body
}

async fn raw_login(addr: SocketAddr, capabilities: u32) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let (seq, _greeting) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    write_packet(&mut stream, 1, &empty_root_handshake(capabilities)).await;
    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    assert_eq!(
        payload[0], 0x00,
        "expected OK after empty-password login, got {payload:?}"
    );
    stream
}

fn read_lenenc_int(buf: &[u8], index: &mut usize) -> u64 {
    let first = buf[*index];
    *index += 1;
    match first {
        0x00..=0xfa => first as u64,
        0xfc => {
            let value = u16::from_le_bytes([buf[*index], buf[*index + 1]]) as u64;
            *index += 2;
            value
        }
        0xfd => {
            let value =
                u32::from_le_bytes([buf[*index], buf[*index + 1], buf[*index + 2], 0]) as u64;
            *index += 3;
            value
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

#[derive(Debug)]
struct ColumnDef<'a> {
    table: &'a [u8],
    trailing: &'a [u8],
    name: String,
    charset: u16,
    decimals: u8,
}

fn parse_column_definition41(payload: &[u8]) -> ColumnDef<'_> {
    let mut index = 0;
    assert_eq!(read_lenenc_bytes(payload, &mut index), b"def");
    let _schema = read_lenenc_bytes(payload, &mut index);
    let table = read_lenenc_bytes(payload, &mut index);
    let _org_table = read_lenenc_bytes(payload, &mut index);
    let name = read_lenenc_bytes(payload, &mut index);
    let _org_name = read_lenenc_bytes(payload, &mut index);
    let fixed_len = read_lenenc_int(payload, &mut index);
    assert_eq!(
        fixed_len, 0x0c,
        "expected 0x0c fixed fields, got {fixed_len}"
    );
    let charset = u16::from_le_bytes([payload[index], payload[index + 1]]);
    index += 2;
    index += 4; // 列长度
    let _type_code = payload[index];
    index += 1;
    index += 2; // 列标志
    let decimals = payload[index];
    ColumnDef {
        table,
        trailing: &payload[index + 3..],
        name: String::from_utf8(name.to_vec()).unwrap(),
        charset,
        decimals,
    }
}

#[tokio::test]
async fn column_definition41_carries_p1_charset_and_decimals() {
    let server = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    conn.query_drop("CREATE DATABASE colmeta").await.unwrap();
    conn.query_drop(
        "CREATE TABLE colmeta.t (\
            id INT, \
            v VARCHAR(16), \
            b VARBINARY, \
            f FLOAT, \
            d DOUBLE, \
            n DECIMAL(10,2), \
            t DATETIME\
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1",
    )
    .await
    .unwrap();
    drop(conn);

    let mut stream = raw_login(server.local_addr(), LOGIN_CAPS).await;
    let mut body = vec![0x03];
    body.extend_from_slice(b"SELECT v, b, f, d, n, t, id FROM colmeta.t");
    write_packet(&mut stream, 0, &body).await;

    let (_seq, count_payload) = read_packet(&mut stream).await;
    let mut index = 0;
    let count = read_lenenc_int(&count_payload, &mut index);
    assert_eq!(
        count, 7,
        "expected 7 columns, first payload {count_payload:?}"
    );
    assert_eq!(index, count_payload.len());

    let expected = [
        ("v", 45u16, 0u8),
        ("b", 63, 0),
        ("f", 63, 31),
        ("d", 63, 31),
        ("n", 63, 2),
        ("t", 63, 6),
        ("id", 63, 0),
    ];
    assert_eq!(count as usize, expected.len());
    for (name, charset, decimals) in expected {
        let (_seq, payload) = read_packet(&mut stream).await;
        let got = parse_column_definition41(&payload);
        assert_eq!(got.name, name);
        assert!(got.trailing.is_empty());
        assert!(got.table.is_empty());
        assert_eq!(
            (got.charset, got.decimals),
            (charset, decimals),
            "column {name}"
        );
    }
}

async fn request_field_list(stream: &mut TcpStream, table: &str, wildcard: &str) {
    let mut body = vec![0x04];
    body.extend_from_slice(table.as_bytes());
    body.push(0);
    body.extend_from_slice(wildcard.as_bytes());
    write_packet(stream, 0, &body).await;
}

#[tokio::test]
async fn 字段列表返回筛选后的列定义和协商的结束包() {
    let server = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    conn.query_drop("CREATE DATABASE fieldmeta").await.unwrap();
    conn.query_drop(
        r"CREATE TABLE fieldmeta.t (id INT, value_text VARCHAR(16), valueXtext VARCHAR(16),
          value_bin VARBINARY, n DECIMAL(10,2), f FLOAT, d DOUBLE, stamp DATETIME,
          `值列` INT, `尾\` INT)
          DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1",
    )
    .await
    .unwrap();
    drop(conn);

    let all = [
        ("id", 63, 0),
        ("value_text", 45, 0),
        ("valueXtext", 45, 0),
        ("value_bin", 63, 0),
        ("n", 63, 2),
        ("f", 63, 31),
        ("d", 63, 31),
        ("stamp", 63, 6),
        ("值列", 63, 0),
        ("尾\\", 63, 0),
    ];
    for (caps, terminator) in [
        (LOGIN_CAPS, &[0xfe, 0, 0, 0, 0, 0, 0][..]),
        (LOGIN_CAPS & !CLIENT_DEPRECATE_EOF, &[0xfe, 0, 0, 0, 0][..]),
    ] {
        let mut stream = raw_login(server.local_addr(), caps).await;
        for table in ["t", "fieldmeta.t"] {
            request_field_list(&mut stream, table, "").await;
            let (seq, error) = read_packet(&mut stream).await;
            assert_eq!(seq, 1);
            assert!(error.starts_with(b"\xff\x16\x04#3D000"), "{error:?}");
        }

        write_packet(&mut stream, 0, b"\x03USE fieldmeta").await;
        assert_eq!(read_packet(&mut stream).await.1[0], 0x00);

        for (table, wildcard, expected) in [
            ("t", "", &all[..]),
            ("t", "value%", &all[1..4]),
            ("t", "value_text", &all[1..3]),
            ("t", r"VALUE\_text", &all[1..2]),
            ("t", "_列", &[("值列", 63, 0)]),
            ("t", "尾\\", &[("尾\\", 63, 0)]),
            ("t", "missing%", &all[0..0]),
        ] {
            request_field_list(&mut stream, table, wildcard).await;
            let mut seq = 1;
            for &(name, charset, decimals) in expected {
                let (actual_seq, payload) = read_packet(&mut stream).await;
                assert_eq!(actual_seq, seq);
                seq += 1;
                let column = parse_column_definition41(&payload);
                assert_eq!(column.name, name);
                assert_eq!(column.table, b"t");
                assert_eq!((column.charset, column.decimals), (charset, decimals));
                assert_eq!(column.trailing, &[0xfb]);
            }
            assert_eq!(read_packet(&mut stream).await, (seq, terminator.to_vec()));
        }

        for table in ["missing", "", "T", "fieldmeta.t"] {
            request_field_list(&mut stream, table, "").await;
            let (seq, error) = read_packet(&mut stream).await;
            assert_eq!(seq, 1);
            assert!(error.starts_with(b"\xff\x7a\x04#42S02"), "{error:?}");
        }
    }
    server.shutdown().await.unwrap();
}
