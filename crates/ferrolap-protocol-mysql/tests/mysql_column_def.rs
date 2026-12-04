//! 经真实服务端路径读取 ColumnDefinition41，断言类型码、长度、charset 与 decimals。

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

const TYPE_TINY: u8 = 1;
const TYPE_LONG: u8 = 3;
const TYPE_FLOAT: u8 = 4;
const TYPE_DOUBLE: u8 = 5;
const TYPE_NULL: u8 = 6;
const TYPE_LONGLONG: u8 = 8;
const TYPE_DATE: u8 = 10;
const TYPE_DATETIME: u8 = 12;
const TYPE_JSON: u8 = 245;
const TYPE_NEWDECIMAL: u8 = 246;
const TYPE_BLOB: u8 = 252;
const TYPE_VAR_STRING: u8 = 253;

const NOT_NULL_FLAG: u16 = 1;
const UNSIGNED_FLAG: u16 = 32;
const BINARY_FLAG: u16 = 128;
/// fork 在 `collen == 0` 时把列长度写成 1024。NULL 列的逻辑长度是 0，线上因此是这个值。
const FORK_ZERO_LENGTH: u32 = 1024;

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
    length: u32,
    type_code: u8,
    flags: u16,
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
    let length = u32::from_le_bytes(payload[index..index + 4].try_into().unwrap());
    index += 4;
    let type_code = payload[index];
    index += 1;
    let flags = u16::from_le_bytes([payload[index], payload[index + 1]]);
    index += 2;
    let decimals = payload[index];
    ColumnDef {
        table,
        trailing: &payload[index + 3..],
        name: String::from_utf8(name.to_vec()).unwrap(),
        charset,
        length,
        type_code,
        flags,
        decimals,
    }
}

struct ExpectedColumn {
    name: &'static str,
    type_code: u8,
    charset: u16,
    length: u32,
    decimals: u8,
    flags: u16,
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
            t DATETIME, \
            j JSON, \
            c CHAR(4), \
            s STRING, \
            dt DATE, \
            flag BOOLEAN, \
            tiny TINYINT, \
            big BIGINT\
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1",
    )
    .await
    .unwrap();
    drop(conn);

    let mut stream = raw_login(server.local_addr(), LOGIN_CAPS).await;
    let mut body = vec![0x03];
    body.extend_from_slice(
        b"SELECT v, b, f, d, n, t, id, j, c, s, dt, flag, tiny, big, \
          connection_id() AS conn, IFNULL(NULL, NULL) AS nil \
          FROM colmeta.t",
    );
    write_packet(&mut stream, 0, &body).await;

    let (_seq, count_payload) = read_packet(&mut stream).await;
    let mut index = 0;
    let count = read_lenenc_int(&count_payload, &mut index);
    assert_eq!(
        count, 16,
        "expected 16 columns, first payload {count_payload:?}"
    );
    assert_eq!(index, count_payload.len());

    // fork 在 charset 为 0 时按列类型改写成 45 或 63，与这里的期望相同，
    // 单靠线上 charset 分不出「全传 0」。长度除 NULL 外都不是 1024，
    // collen 传 0 会被 fork 改写成 1024，因此过不了这些长度断言。
    // 交给 fork 之前 charset 已经非 0，由 serve 里的列定义测试锁住。
    let expected = [
        ExpectedColumn {
            name: "v",
            type_code: TYPE_VAR_STRING,
            charset: 45,
            length: 64,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "b",
            type_code: TYPE_BLOB,
            charset: 63,
            length: 65_535,
            decimals: 0,
            flags: BINARY_FLAG,
        },
        ExpectedColumn {
            name: "f",
            type_code: TYPE_FLOAT,
            charset: 63,
            length: 12,
            decimals: 31,
            flags: 0,
        },
        ExpectedColumn {
            name: "d",
            type_code: TYPE_DOUBLE,
            charset: 63,
            length: 22,
            decimals: 31,
            flags: 0,
        },
        ExpectedColumn {
            name: "n",
            type_code: TYPE_NEWDECIMAL,
            charset: 63,
            length: 10,
            decimals: 2,
            flags: 0,
        },
        ExpectedColumn {
            name: "t",
            type_code: TYPE_DATETIME,
            charset: 63,
            length: 26,
            decimals: 6,
            flags: 0,
        },
        ExpectedColumn {
            name: "id",
            type_code: TYPE_LONG,
            charset: 63,
            length: 11,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "j",
            type_code: TYPE_JSON,
            charset: 45,
            length: 65_535,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "c",
            type_code: TYPE_VAR_STRING,
            charset: 45,
            length: 16,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "s",
            type_code: TYPE_VAR_STRING,
            charset: 45,
            length: 65_535,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "dt",
            type_code: TYPE_DATE,
            charset: 63,
            length: 10,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "flag",
            type_code: TYPE_TINY,
            charset: 63,
            length: 1,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "tiny",
            type_code: TYPE_TINY,
            charset: 63,
            length: 4,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "big",
            type_code: TYPE_LONGLONG,
            charset: 63,
            length: 20,
            decimals: 0,
            flags: 0,
        },
        ExpectedColumn {
            name: "conn",
            type_code: TYPE_LONGLONG,
            charset: 63,
            length: 20,
            decimals: 0,
            flags: UNSIGNED_FLAG | NOT_NULL_FLAG,
        },
        ExpectedColumn {
            name: "nil",
            type_code: TYPE_NULL,
            charset: 63,
            length: FORK_ZERO_LENGTH,
            decimals: 0,
            flags: 0,
        },
    ];
    assert_eq!(count as usize, expected.len());
    for want in expected {
        let (_seq, payload) = read_packet(&mut stream).await;
        let got = parse_column_definition41(&payload);
        assert_eq!(got.name, want.name);
        assert!(got.trailing.is_empty(), "{}", want.name);
        assert!(got.table.is_empty(), "{}", want.name);
        assert_eq!(
            (
                got.type_code,
                got.charset,
                got.length,
                got.decimals,
                got.flags
            ),
            (
                want.type_code,
                want.charset,
                want.length,
                want.decimals,
                want.flags
            ),
            "column {}",
            want.name
        );
        if want.type_code != TYPE_NULL {
            assert_ne!(
                got.length, FORK_ZERO_LENGTH,
                "{} 的长度若为 1024，可能是 collen 0 被 fork 改写",
                want.name
            );
        }
    }

    let (_seq, end) = read_packet(&mut stream).await;
    assert_eq!(
        end,
        [0xfe, 0, 0, 2, 0, 0, 0],
        "expected the result-set end packet"
    );
    server.shutdown().await.unwrap();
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
        (LOGIN_CAPS, &[0xfe, 0, 0, 2, 0, 0, 0][..]),
        (LOGIN_CAPS & !CLIENT_DEPRECATE_EOF, &[0xfe, 0, 0, 2, 0][..]),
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
