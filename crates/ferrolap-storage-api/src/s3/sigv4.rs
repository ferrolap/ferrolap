//! AWS Signature Version 4 签名（S3，path-style）。
//!
//! 只实现本客户端用到的部分：规范请求、待签字符串、派生密钥与 `Authorization`
//! 头。签名与密钥都不写日志；[`Credentials`] 的 `Debug` 不输出密钥。

use std::fmt;

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

/// 空请求体的 SHA-256（十六进制）。
pub(crate) const EMPTY_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// S3 访问凭据。配置来源约定：服务进程只经 [`Credentials::from_env`] 从环境变量
/// `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 取得（存储设计 r3.24 §4.2），
/// 不进配置文件、不进日志；[`Credentials::new`] 供测试与该函数内部使用。
#[derive(Clone)]
pub struct Credentials {
    access_key: String,
    secret_key: String,
}

impl Credentials {
    /// 用给定的访问密钥构造（测试与环境变量读取共用）。
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Self {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
        }
    }

    /// 从 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 读取；任一缺失或为空返回 `None`。
    pub fn from_env() -> Option<Self> {
        let access = std::env::var("AWS_ACCESS_KEY_ID").ok()?;
        let secret = std::env::var("AWS_SECRET_ACCESS_KEY").ok()?;
        (!access.is_empty() && !secret.is_empty()).then(|| Self::new(access, secret))
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials(<redacted>)")
    }
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// 按 SigV4 规则做 URI 编码：保留 `A-Z a-z 0-9 - _ . ~`，其余字节编码为 `%XX`
/// （大写）。`keep_slash` 为真时保留 `/`（用于对象路径）。
pub(crate) fn uri_encode(input: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &byte in input.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            b'/' if keep_slash => out.push('/'),
            _ => {
                out.push('%');
                out.push_str(&format!("{byte:02X}"));
            }
        }
    }
    out
}

/// 规范查询串：键值各自编码后按键（再按值）排序，用 `&` 连接。
pub(crate) fn canonical_query(query: &[(String, String)]) -> String {
    let mut pairs: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (uri_encode(k, false), uri_encode(v, false)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// 一次签名的输入。`headers` 为要签入的请求头（名称小写、值已去首尾空白），
/// 必须包含 `host`、`x-amz-content-sha256` 与 `x-amz-date`。
pub(crate) struct SigningInput<'a> {
    pub method: &'a str,
    /// 已编码的规范 URI（以 `/` 开头）。
    pub canonical_uri: &'a str,
    /// 已排序编码的规范查询串。
    pub canonical_query: &'a str,
    pub headers: &'a [(String, String)],
    pub payload_sha256: &'a str,
    /// `YYYYMMDDTHHMMSSZ`。
    pub amz_date: &'a str,
    pub region: &'a str,
}

/// SigV4 头值规范化：去掉首尾空白，内部连续的 SP/HTAB 折叠为一个空格。
pub(crate) fn normalize_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for word in value.split([' ', '\t']).filter(|w| !w.is_empty()) {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
    }
    out
}

/// 计算 `Authorization` 头的值。
pub(crate) fn authorization(credentials: &Credentials, input: &SigningInput<'_>) -> String {
    let mut headers: Vec<(String, String)> = input
        .headers
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), normalize_value(v)))
        .collect();
    headers.sort();
    let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers = headers
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        input.method,
        input.canonical_uri,
        input.canonical_query,
        canonical_headers,
        signed_headers,
        input.payload_sha256
    );
    let date = &input.amz_date[..8];
    let scope = format!("{date}/{}/s3/aws4_request", input.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{scope}\n{}",
        input.amz_date,
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac(
        format!("AWS4{}", credentials.secret_key).as_bytes(),
        date.as_bytes(),
    );
    let k_region = hmac(&k_date, input.region.as_bytes());
    let k_service = hmac(&k_region, b"s3");
    let k_signing = hmac(&k_service, b"aws4_request");
    let signature = hex(&hmac(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AWS 文档「Signature Calculations for the Authorization Header」中的
    /// GET Object 示例（examplebucket / test.txt / Range bytes=0-9）。
    #[test]
    fn matches_published_get_object_example() {
        let credentials = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        let headers = vec![
            (
                "host".to_owned(),
                "examplebucket.s3.amazonaws.com".to_owned(),
            ),
            ("range".to_owned(), "bytes=0-9".to_owned()),
            ("x-amz-content-sha256".to_owned(), EMPTY_SHA256.to_owned()),
            ("x-amz-date".to_owned(), "20130524T000000Z".to_owned()),
        ];
        let value = authorization(
            &credentials,
            &SigningInput {
                method: "GET",
                canonical_uri: "/test.txt",
                canonical_query: "",
                headers: &headers,
                payload_sha256: EMPTY_SHA256,
                amz_date: "20130524T000000Z",
                region: "us-east-1",
            },
        );
        assert_eq!(
            value,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn uri_encoding_follows_sigv4_rules() {
        assert_eq!(uri_encode("a b/c~d_e.f-g", true), "a%20b/c~d_e.f-g");
        assert_eq!(uri_encode("a/b=c&d", false), "a%2Fb%3Dc%26d");
        assert_eq!(uri_encode("中", true), "%E4%B8%AD");
        assert_eq!(
            canonical_query(&[
                ("prefix".into(), "t/1/".into()),
                ("list-type".into(), "2".into()),
            ]),
            "list-type=2&prefix=t%2F1%2F"
        );
    }

    #[test]
    fn credentials_debug_is_redacted() {
        let text = format!("{:?}", Credentials::new("AKID", "SECRET"));
        assert!(!text.contains("AKID") && !text.contains("SECRET"), "{text}");
    }

    /// 头值内部连续空白按 SigV4 折叠后再签名。期望值按 SigV4 规范独立计算
    /// （规范头值为 `text/plain; charset=utf-8`）。
    #[test]
    fn header_values_collapse_internal_whitespace() {
        assert_eq!(normalize_value("  a \t  b\t\tc  "), "a b c");
        let credentials = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        let headers = vec![
            (
                "content-type".to_owned(),
                " text/plain;  \t charset=utf-8 ".to_owned(),
            ),
            (
                "host".to_owned(),
                "examplebucket.s3.amazonaws.com".to_owned(),
            ),
            ("range".to_owned(), "bytes=0-9".to_owned()),
            ("x-amz-content-sha256".to_owned(), EMPTY_SHA256.to_owned()),
            ("x-amz-date".to_owned(), "20130524T000000Z".to_owned()),
        ];
        let value = authorization(
            &credentials,
            &SigningInput {
                method: "GET",
                canonical_uri: "/test.txt",
                canonical_query: "",
                headers: &headers,
                payload_sha256: EMPTY_SHA256,
                amz_date: "20130524T000000Z",
                region: "us-east-1",
            },
        );
        assert!(
            value.ends_with(
                "SignedHeaders=content-type;host;range;x-amz-content-sha256;x-amz-date, \
             Signature=a59d0a4bb01e00dde7f9fae353063abf17b5bef59e8ef459950d25347ffb67ca"
            ),
            "{value}"
        );
    }
}
