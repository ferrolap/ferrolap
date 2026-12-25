//! Secret 信封加密与 `MetaStore` 持久化存储（S1-L6）。
//!
//! 键空间：`c/sec/{name}`。每次创建 Secret 都会使用 `aes_gcm::aead::Generate`
//! 生成随机 32 字节 DEK 与随机 12 字节 nonce，使用主密钥（KEK）经 AES-256-GCM
//! 加密 DEK，再用 DEK 经 AES-256-GCM 加密凭证载荷 JSON，AAD 绑定
//! `name || kind || format_version` 防止密文替换攻击。
//!
//! 所有密钥材料（主密钥、DEK、明文凭证与密文字段）在 `Debug` 输出、错误消息与
//! `SHOW SECRETS` 中均严格脱敏。

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use aes_gcm::aead::{Aead, Generate, KeyInit, Nonce, Payload};
use aes_gcm::{Aes256Gcm, Key};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use ferrolap_common::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

use crate::keys::{secret_key, secret_prefix};
use crate::{BatchOutcome, KeyRange, MetaError, MetaOp, MetaStore, ReadOptions};

/// Secret 记录序列化格式版本。
pub const SECRET_FORMAT_VERSION: u32 = 1;

/// 主密钥环境变量名。
pub const MASTER_KEY_ENV: &str = "FERROLAP_MASTER_KEY";

const DEK_LEN: usize = 32;
const NONCE_LEN: usize = 12;
const GCM_TAG_LEN: usize = 16;

/// 校验 Secret 名称：仅允许 ASCII 字母、数字、`_`、`-`，长度 1..=128。
pub fn validate_secret_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 128 {
        return Err(Error::invalid_argument(
            "secret name length must be between 1 and 128 bytes",
        ));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(Error::invalid_argument(
            "secret name may only contain ASCII letters, digits, '_', and '-'",
        ));
    }
    Ok(())
}

/// Secret 类型。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SecretKind {
    /// 对象存储 S3 凭据。
    S3,
    /// Kafka 凭据（供 S1-L7 Routine Load 引用与未来认证扩展）。
    Kafka,
}

impl SecretKind {
    /// 返回小写规范名称。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Kafka => "kafka",
        }
    }
}

impl fmt::Display for SecretKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// S3 Secret 明文载荷。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3SecretPayload {
    /// 访问密钥 ID。
    pub access_key: String,
    /// 访问密钥秘钥。
    pub secret_key: String,
    /// 可选临时会话令牌。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,
    /// 可选区域（默认在调用方回退 `us-east-1`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// 可选 S3 endpoint URL。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// 是否允许非回环地址使用明文 HTTP。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_http: Option<bool>,
}

impl fmt::Debug for S3SecretPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Kafka Secret 明文载荷（供 S1-L7 保存与校验引用，并为后续 SASL/SSL 认证预留结构）。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaSecretPayload {
    /// SASL 认证机制（如 `PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`）。
    pub sasl_mechanism: String,
    /// SASL 用户名。
    pub sasl_username: String,
    /// SASL 口令。
    pub sasl_password: String,
    /// 可选安全协议（如 `sasl_ssl`、`sasl_plaintext`、`ssl`、`plaintext`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_protocol: Option<String>,
}

impl fmt::Debug for KafkaSecretPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Secret 明文凭据载荷。手工实现 `Debug` 一律输出 `"[REDACTED]"`。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum SecretPayload {
    /// S3 凭据。
    S3(S3SecretPayload),
    /// Kafka 凭据。
    Kafka(KafkaSecretPayload),
}

impl fmt::Debug for SecretPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl SecretPayload {
    /// 返回载荷对应的 [`SecretKind`]。
    pub fn kind(&self) -> SecretKind {
        match self {
            Self::S3(_) => SecretKind::S3,
            Self::Kafka(_) => SecretKind::Kafka,
        }
    }

    /// 从 `CREATE SECRET` 属性键值对解析并校验载荷。
    ///
    /// 未知类型、缺失必填字段、多余未知字段或非法布尔值均返回 `ErrorKind::InvalidArgument`；
    /// 错误消息绝不回显凭据值。
    pub fn from_properties(properties: &BTreeMap<String, String>) -> Result<Self> {
        let raw_type = properties
            .get("type")
            .ok_or_else(|| Error::invalid_argument("CREATE SECRET requires property 'type'"))?;
        match raw_type.trim().to_ascii_lowercase().as_str() {
            "s3" => parse_s3_properties(properties),
            "kafka" => parse_kafka_properties(properties),
            _ => Err(Error::invalid_argument(
                "unsupported secret type; expected 's3' or 'kafka'",
            )),
        }
    }
}

fn parse_s3_properties(properties: &BTreeMap<String, String>) -> Result<SecretPayload> {
    const ALLOWED: &[&str] = &[
        "type",
        "access_key",
        "secret_key",
        "session_token",
        "region",
        "endpoint",
        "allow_http",
    ];
    for key in properties.keys() {
        if !ALLOWED.contains(&key.as_str()) {
            return Err(Error::invalid_argument(format!(
                "unsupported property '{key}' for s3 secret"
            )));
        }
    }
    let access_key = require_non_empty(properties, "access_key", "s3")?;
    let secret_key = require_non_empty(properties, "secret_key", "s3")?;
    let session_token = optional_non_empty(properties, "session_token")?;
    let region = optional_non_empty(properties, "region")?;
    let endpoint = optional_non_empty(properties, "endpoint")?;
    let allow_http = match properties.get("allow_http") {
        None => None,
        Some(raw) => Some(parse_bool_flag("allow_http", raw)?),
    };
    Ok(SecretPayload::S3(S3SecretPayload {
        access_key,
        secret_key,
        session_token,
        region,
        endpoint,
        allow_http,
    }))
}

fn parse_kafka_properties(properties: &BTreeMap<String, String>) -> Result<SecretPayload> {
    const ALLOWED: &[&str] = &[
        "type",
        "sasl_mechanism",
        "sasl_username",
        "sasl_password",
        "security_protocol",
    ];
    const ALLOWED_MECHANISMS: &[&str] = &[
        "PLAIN",
        "SCRAM-SHA-256",
        "SCRAM-SHA-512",
        "OAUTHBEARER",
        "GSSAPI",
    ];
    const ALLOWED_PROTOCOLS: &[&str] = &["plaintext", "ssl", "sasl_plaintext", "sasl_ssl"];
    for key in properties.keys() {
        if !ALLOWED.contains(&key.as_str()) {
            return Err(Error::invalid_argument(format!(
                "unsupported property '{key}' for kafka secret"
            )));
        }
    }
    let raw_mech = require_non_empty(properties, "sasl_mechanism", "kafka")?;
    let sasl_mechanism = raw_mech.trim().to_ascii_uppercase();
    if !ALLOWED_MECHANISMS.contains(&sasl_mechanism.as_str()) {
        return Err(Error::invalid_argument(format!(
            "unsupported kafka sasl_mechanism; expected one of PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, GSSAPI"
        )));
    }
    let sasl_username = require_non_empty(properties, "sasl_username", "kafka")?;
    let sasl_password = require_non_empty(properties, "sasl_password", "kafka")?;
    let security_protocol = match optional_non_empty(properties, "security_protocol")? {
        None => None,
        Some(raw) => {
            let lower = raw.trim().to_ascii_lowercase();
            if !ALLOWED_PROTOCOLS.contains(&lower.as_str()) {
                return Err(Error::invalid_argument(format!(
                    "unsupported kafka security_protocol; expected plaintext, ssl, sasl_plaintext, or sasl_ssl"
                )));
            }
            Some(lower)
        }
    };
    Ok(SecretPayload::Kafka(KafkaSecretPayload {
        sasl_mechanism,
        sasl_username,
        sasl_password,
        security_protocol,
    }))
}

fn require_non_empty(
    properties: &BTreeMap<String, String>,
    key: &str,
    kind: &str,
) -> Result<String> {
    match properties.get(key) {
        Some(v) if !v.is_empty() => Ok(v.clone()),
        Some(_) => Err(Error::invalid_argument(format!(
            "property '{key}' for {kind} secret must not be empty"
        ))),
        None => Err(Error::invalid_argument(format!(
            "missing required property '{key}' for {kind} secret"
        ))),
    }
}

fn optional_non_empty(properties: &BTreeMap<String, String>, key: &str) -> Result<Option<String>> {
    match properties.get(key) {
        None => Ok(None),
        Some(v) if v.is_empty() => Err(Error::invalid_argument(format!(
            "property '{key}' must not be empty when specified"
        ))),
        Some(v) => Ok(Some(v.clone())),
    }
}

fn parse_bool_flag(key: &str, raw: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(Error::invalid_argument(format!(
            "property '{key}' must be 'true' or 'false'"
        ))),
    }
}

/// 32 字节主密钥（KEK）及其版本标识。`Debug` 输出严格脱敏。
#[derive(Clone, PartialEq, Eq)]
pub struct MasterKey {
    key_id: String,
    bytes: [u8; DEK_LEN],
}

impl MasterKey {
    /// 由原始 32 字节与版本标识构造主密钥。
    pub fn new(key_id: impl Into<String>, bytes: [u8; DEK_LEN]) -> Self {
        Self {
            key_id: key_id.into(),
            bytes,
        }
    }

    /// 解析 64 位十六进制或 Base64 编码的 32 字节主密钥。错误消息绝不包含原始输入。
    pub fn parse(key_id: impl Into<String>, raw: &str) -> Result<Self> {
        let bytes = parse_master_key_bytes(raw)?;
        Ok(Self::new(key_id, bytes))
    }

    /// 返回主密钥版本标识（如 `"env-v1"`、`"file-v1"`）。
    pub fn key_id(&self) -> &str {
        &self.key_id
    }
}

impl Drop for MasterKey {
    fn drop(&mut self) {
        // 尽力而为：覆写本对象持有的主密钥字节，降低释放后残留在内存中的机会。
        // 编译器或密码库仍可能留下副本，这里不能保证所有副本都被清掉。
        wipe_secret_bytes(&mut self.bytes);
    }
}

/// 尽力而为地覆写密钥字节。先写成 0，再用 black_box 降低被优化掉的可能。
fn wipe_secret_bytes(bytes: &mut [u8]) {
    bytes.fill(0);
    std::hint::black_box(bytes);
}

impl fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MasterKey")
            .field("key_id", &self.key_id)
            .field("bytes", &"[REDACTED]")
            .finish()
    }
}

/// 解析 64 位十六进制或标准 Base64 编码的 32 字节主密钥。
fn parse_master_key_bytes(raw: &str) -> Result<[u8; DEK_LEN]> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::invalid_argument("master key must not be empty"));
    }
    if trimmed.len() == DEK_LEN * 2 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut out = [0u8; DEK_LEN];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&trimmed[i * 2..i * 2 + 2], 16)
                .map_err(|_| Error::invalid_argument("invalid hex-encoded master key"))?;
        }
        return Ok(out);
    }
    let decoded = BASE64_STANDARD.decode(trimmed).map_err(|_| {
        Error::invalid_argument(
            "master key must be 64 hex characters or Base64 encoding of 32 bytes",
        )
    })?;
    let bytes: [u8; DEK_LEN] = decoded
        .try_into()
        .map_err(|_| Error::invalid_argument("decoded master key must be exactly 32 bytes"))?;
    Ok(bytes)
}

/// 主密钥提供方抽象，预留后续对接外部 KMS 的扩展点。
pub trait MasterKeyProvider: Send + Sync {
    /// 读取当前有效主密钥；未配置或格式无效时返回 `ErrorKind::InvalidArgument`。
    fn load_master_key(&self) -> Result<MasterKey>;
}

/// 默认主密钥提供方：优先环境变量 `FERROLAP_MASTER_KEY`，其次 `[security] master_key_file`。
#[derive(Clone, Debug, Default)]
pub struct EnvAndFileMasterKeyProvider {
    master_key_file: Option<PathBuf>,
}

impl EnvAndFileMasterKeyProvider {
    /// 构造基于环境变量与可选本地密钥文件的主密钥提供方。
    pub fn new(master_key_file: Option<PathBuf>) -> Self {
        Self { master_key_file }
    }
}

impl MasterKeyProvider for EnvAndFileMasterKeyProvider {
    fn load_master_key(&self) -> Result<MasterKey> {
        if let Ok(env_val) = std::env::var(MASTER_KEY_ENV)
            && !env_val.trim().is_empty()
        {
            return MasterKey::parse("env-v1", &env_val);
        }
        if let Some(path) = &self.master_key_file
            && !path.as_os_str().is_empty()
        {
            let content = std::fs::read_to_string(path).map_err(|_| {
                Error::invalid_argument(format!(
                    "cannot read [security] master_key_file '{}'",
                    path.display()
                ))
            })?;
            return MasterKey::parse("file-v1", &content);
        }
        Err(Error::invalid_argument(
            "master key is not configured: set FERROLAP_MASTER_KEY or [security] master_key_file",
        ))
    }
}

/// 静态内存主密钥提供方（供单元测试与嵌入式场景注入，避免修改进程环境变量）。
#[derive(Clone, Debug)]
pub struct StaticMasterKeyProvider {
    key: Option<MasterKey>,
}

impl StaticMasterKeyProvider {
    /// 注入固定主密钥。
    pub fn new(key: MasterKey) -> Self {
        Self { key: Some(key) }
    }

    /// 构造未配置主密钥的提供方（用于验证缺失主密钥报错）。
    pub fn unconfigured() -> Self {
        Self { key: None }
    }
}

impl MasterKeyProvider for StaticMasterKeyProvider {
    fn load_master_key(&self) -> Result<MasterKey> {
        self.key.clone().ok_or_else(|| {
            Error::invalid_argument(
                "master key is not configured: set FERROLAP_MASTER_KEY or [security] master_key_file",
            )
        })
    }
}

/// Secret 公开元数据（用于 `SHOW SECRETS` 与类型校验，不含任何密文或明文）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretMeta {
    /// Secret 名称。
    pub name: String,
    /// Secret 类型。
    pub kind: SecretKind,
    /// 创建时间（Unix 毫秒时间戳）。
    pub created_at_ms: u64,
    /// 加密该记录所用主密钥的版本标识。
    pub key_id: String,
}

/// 持久化到 `MetaStore`（`c/sec/{name}`）的信封加密记录。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretRecord {
    /// 记录格式版本（当前为 1）。
    pub format_version: u32,
    /// Secret 名称。
    pub name: String,
    /// Secret 类型。
    pub kind: SecretKind,
    /// 创建时间（Unix 毫秒时间戳）。
    pub created_at_ms: u64,
    /// 加密 DEK 时使用的主密钥版本标识。
    pub key_id: String,
    /// Base64 编码的 `nonce(12B) || AES-256-GCM(KEK, DEK, AAD)`。
    pub encrypted_dek: String,
    /// Base64 编码的 `nonce(12B) || AES-256-GCM(DEK, payload_json, AAD)`。
    pub ciphertext: String,
}

impl SecretRecord {
    /// 提取脱敏元数据视图。
    pub fn meta(&self) -> SecretMeta {
        SecretMeta {
            name: self.name.clone(),
            kind: self.kind,
            created_at_ms: self.created_at_ms,
            key_id: self.key_id.clone(),
        }
    }
}

impl fmt::Debug for SecretRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretRecord")
            .field("format_version", &self.format_version)
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("created_at_ms", &self.created_at_ms)
            .field("key_id", &self.key_id)
            .field("encrypted_dek", &"[REDACTED]")
            .field("ciphertext", &"[REDACTED]")
            .finish()
    }
}

/// AES-256-GCM 信封加解密器。
pub struct EnvelopeCipher;

impl EnvelopeCipher {
    /// 构造绑定 `name || kind || format_version` 的附加认证数据（AAD）。
    fn build_aad(name: &str, kind: SecretKind, format_version: u32) -> Vec<u8> {
        format!("ferrolap:secret:v{format_version}:{name}:{}", kind.as_str()).into_bytes()
    }

    /// 生成随机 DEK 与两个独立随机 nonce，将载荷加密为 [`SecretRecord`]。
    pub fn encrypt(
        master_key: &MasterKey,
        name: &str,
        payload: &SecretPayload,
        created_at_ms: u64,
    ) -> Result<SecretRecord> {
        validate_secret_name(name)?;
        let kind = payload.kind();
        let aad = Self::build_aad(name, kind, SECRET_FORMAT_VERSION);

        let mut dek = <Key<Aes256Gcm> as Generate>::try_generate().map_err(|_| {
            Error::new(
                ErrorKind::Internal,
                "failed to generate random data encryption key",
            )
        })?;
        let dek_nonce = <Nonce<Aes256Gcm> as Generate>::try_generate()
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to generate random nonce"))?;
        let payload_nonce = <Nonce<Aes256Gcm> as Generate>::try_generate()
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to generate random nonce"))?;

        let mut kek = Key::<Aes256Gcm>::from(master_key.bytes);
        let kek_cipher = Aes256Gcm::new(&kek);
        let encrypted_dek_ct = kek_cipher
            .encrypt(
                &dek_nonce,
                Payload {
                    msg: dek.as_slice(),
                    aad: &aad,
                },
            )
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to encrypt secret data key"))?;

        let mut dek_blob = Vec::with_capacity(NONCE_LEN + encrypted_dek_ct.len());
        dek_blob.extend_from_slice(dek_nonce.as_slice());
        dek_blob.extend_from_slice(&encrypted_dek_ct);

        let plaintext = serde_json::to_vec(payload)
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to serialize secret payload"))?;
        let dek_cipher = Aes256Gcm::new(&dek);
        let payload_ct = dek_cipher
            .encrypt(
                &payload_nonce,
                Payload {
                    msg: &plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to encrypt secret payload"))?;

        let mut payload_blob = Vec::with_capacity(NONCE_LEN + payload_ct.len());
        payload_blob.extend_from_slice(payload_nonce.as_slice());
        payload_blob.extend_from_slice(&payload_ct);

        // 尽力而为：加密结束后覆写本次使用的 DEK 和主密钥副本。
        wipe_secret_bytes(dek.as_mut_slice());
        wipe_secret_bytes(kek.as_mut_slice());

        Ok(SecretRecord {
            format_version: SECRET_FORMAT_VERSION,
            name: name.to_owned(),
            kind,
            created_at_ms,
            key_id: master_key.key_id.clone(),
            encrypted_dek: BASE64_STANDARD.encode(&dek_blob),
            ciphertext: BASE64_STANDARD.encode(&payload_blob),
        })
    }

    /// 校验 AAD 与记录完整性，解密 [`SecretRecord`] 还原 [`SecretPayload`]。
    ///
    /// 任意密文篡改、DEK 篡改、名称不匹配或错误主密钥均返回 `ErrorKind::Internal`。
    pub fn decrypt(
        master_key: &MasterKey,
        expected_name: &str,
        record: &SecretRecord,
    ) -> Result<SecretPayload> {
        if record.format_version != SECRET_FORMAT_VERSION {
            return Err(Error::new(
                ErrorKind::Internal,
                format!(
                    "unsupported secret format version {}",
                    record.format_version
                ),
            ));
        }
        if record.name != expected_name {
            return Err(Error::new(
                ErrorKind::Internal,
                "secret record name does not match lookup key",
            ));
        }
        let aad = Self::build_aad(expected_name, record.kind, record.format_version);

        let dek_blob = BASE64_STANDARD
            .decode(&record.encrypted_dek)
            .map_err(|_| Error::new(ErrorKind::Internal, "corrupted encrypted secret data key"))?;
        if dek_blob.len() < NONCE_LEN + GCM_TAG_LEN {
            return Err(Error::new(
                ErrorKind::Internal,
                "corrupted encrypted secret data key",
            ));
        }
        let dek_nonce_arr: [u8; NONCE_LEN] = dek_blob[..NONCE_LEN]
            .try_into()
            .map_err(|_| Error::new(ErrorKind::Internal, "corrupted secret nonce"))?;
        let dek_nonce = Nonce::<Aes256Gcm>::from(dek_nonce_arr);
        let mut kek = Key::<Aes256Gcm>::from(master_key.bytes);
        let kek_cipher = Aes256Gcm::new(&kek);
        let mut dek_bytes = kek_cipher
            .decrypt(
                &dek_nonce,
                Payload {
                    msg: &dek_blob[NONCE_LEN..],
                    aad: &aad,
                },
            )
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to decrypt secret data key"))?;
        let mut dek_arr: [u8; DEK_LEN] = match dek_bytes.as_slice().try_into() {
            Ok(bytes) => bytes,
            Err(_) => {
                wipe_secret_bytes(&mut dek_bytes);
                return Err(Error::new(
                    ErrorKind::Internal,
                    "invalid decrypted secret data key",
                ));
            }
        };
        wipe_secret_bytes(&mut dek_bytes);
        let mut dek = Key::<Aes256Gcm>::from(dek_arr);

        let payload_blob = match BASE64_STANDARD.decode(&record.ciphertext) {
            Ok(blob) => blob,
            Err(_) => {
                wipe_secret_bytes(dek.as_mut_slice());
                wipe_secret_bytes(kek.as_mut_slice());
                wipe_secret_bytes(&mut dek_arr);
                return Err(Error::new(
                    ErrorKind::Internal,
                    "corrupted secret ciphertext",
                ));
            }
        };
        if payload_blob.len() < NONCE_LEN + GCM_TAG_LEN {
            wipe_secret_bytes(dek.as_mut_slice());
            wipe_secret_bytes(kek.as_mut_slice());
            wipe_secret_bytes(&mut dek_arr);
            return Err(Error::new(
                ErrorKind::Internal,
                "corrupted secret ciphertext",
            ));
        }
        let payload_nonce_arr: [u8; NONCE_LEN] = payload_blob[..NONCE_LEN]
            .try_into()
            .map_err(|_| Error::new(ErrorKind::Internal, "corrupted secret payload nonce"))?;
        let payload_nonce = Nonce::<Aes256Gcm>::from(payload_nonce_arr);
        let dek_cipher = Aes256Gcm::new(&dek);
        let plaintext = dek_cipher
            .decrypt(
                &payload_nonce,
                Payload {
                    msg: &payload_blob[NONCE_LEN..],
                    aad: &aad,
                },
            )
            .map_err(|_| {
                wipe_secret_bytes(dek.as_mut_slice());
                wipe_secret_bytes(kek.as_mut_slice());
                wipe_secret_bytes(&mut dek_arr);
                Error::new(ErrorKind::Internal, "failed to decrypt secret payload")
            })?;

        let payload: SecretPayload = match serde_json::from_slice(&plaintext) {
            Ok(payload) => payload,
            Err(_) => {
                wipe_secret_bytes(dek.as_mut_slice());
                wipe_secret_bytes(kek.as_mut_slice());
                wipe_secret_bytes(&mut dek_arr);
                return Err(Error::new(
                    ErrorKind::Internal,
                    "corrupted secret payload json",
                ));
            }
        };

        // 尽力而为：解密结束后覆写 DEK、主密钥副本和解出的 DEK 字节。
        wipe_secret_bytes(dek.as_mut_slice());
        wipe_secret_bytes(kek.as_mut_slice());
        wipe_secret_bytes(&mut dek_arr);
        if payload.kind() != record.kind {
            return Err(Error::new(
                ErrorKind::Internal,
                "secret payload kind does not match record metadata",
            ));
        }
        Ok(payload)
    }
}

/// 基于 `MetaStore` 与 `MasterKeyProvider` 的 Secret 管理器。
pub struct SecretStore<'a> {
    metadata: &'a dyn MetaStore,
    master_key: &'a dyn MasterKeyProvider,
}

impl<'a> SecretStore<'a> {
    /// 构造绑定到指定 `MetaStore` 与主密钥提供方的 `SecretStore`。
    pub fn new(metadata: &'a dyn MetaStore, master_key: &'a dyn MasterKeyProvider) -> Self {
        Self {
            metadata,
            master_key,
        }
    }

    /// 创建并持久化 Secret。
    ///
    /// 同名已存在且 `if_not_exists == false` 时返回 `ErrorKind::Conflict`；
    /// `if_not_exists == true` 时返回既有元数据且不覆盖原记录。
    pub async fn create_secret(
        &self,
        name: &str,
        payload: &SecretPayload,
        if_not_exists: bool,
    ) -> Result<SecretMeta> {
        validate_secret_name(name)?;
        let master_key = self.master_key.load_master_key()?;
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let record = EnvelopeCipher::encrypt(&master_key, name, payload, now_ms)?;
        let encoded = serde_json::to_vec(&record)
            .map_err(|_| Error::new(ErrorKind::Internal, "failed to encode secret record"))?;
        let key = secret_key(name);
        let ops = vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: None,
            },
            MetaOp::Put {
                key: key.clone(),
                value: Bytes::from(encoded),
            },
        ];
        match self.metadata.write_batch(ops).await.map_err(map_meta_err)? {
            BatchOutcome::Applied { .. } => Ok(record.meta()),
            BatchOutcome::Conflict { .. } => {
                if if_not_exists && let Some(existing) = self.get_secret_meta(name).await? {
                    return Ok(existing);
                }
                Err(Error::conflict(format!("secret '{name}' already exists")))
            }
        }
    }

    /// 删除指定名称的 Secret。
    ///
    /// 不存在且 `if_exists == false` 时返回 `ErrorKind::InvalidArgument`；
    /// `if_exists == true` 时返回 `Ok(false)`。
    pub async fn drop_secret(&self, name: &str, if_exists: bool) -> Result<bool> {
        validate_secret_name(name)?;
        let key = secret_key(name);
        let existing = self
            .metadata
            .get(key.as_slice(), ReadOptions::default())
            .await
            .map_err(map_meta_err)?;
        let Some(raw) = existing else {
            return if if_exists {
                Ok(false)
            } else {
                Err(Error::invalid_argument(format!(
                    "secret '{name}' not found"
                )))
            };
        };
        let ops = vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: Some(raw),
            },
            MetaOp::Delete { key },
        ];
        match self.metadata.write_batch(ops).await.map_err(map_meta_err)? {
            BatchOutcome::Applied { .. } => Ok(true),
            BatchOutcome::Conflict { .. } => {
                if if_exists {
                    Ok(false)
                } else {
                    Err(Error::conflict(format!(
                        "secret '{name}' changed during DROP"
                    )))
                }
            }
        }
    }

    /// 列出全部 Secret 的脱敏元数据（按名称字典序排序，不需要主密钥）。
    pub async fn list_secrets(&self) -> Result<Vec<SecretMeta>> {
        let range = KeyRange::prefix(secret_prefix());
        let mut cursor = None;
        let mut out = Vec::new();
        loop {
            let page = self
                .metadata
                .list(range.clone(), 256, cursor, ReadOptions::default())
                .await
                .map_err(map_meta_err)?;
            for (_, value) in page.pairs {
                let record = decode_secret_record(&value)?;
                out.push(record.meta());
            }
            if page.next.is_none() {
                break;
            }
            cursor = page.next;
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// 读取指定 Secret 的脱敏元数据（不解密、不需要主密钥）。
    pub async fn get_secret_meta(&self, name: &str) -> Result<Option<SecretMeta>> {
        validate_secret_name(name)?;
        let key = secret_key(name);
        let raw = self
            .metadata
            .get(key.as_slice(), ReadOptions::default())
            .await
            .map_err(map_meta_err)?;
        match raw {
            None => Ok(None),
            Some(bytes) => Ok(Some(decode_secret_record(&bytes)?.meta())),
        }
    }

    /// 校验指定 Secret 存在且类型为 `expected`（供 S1-L7 校验 Kafka Secret 引用）。
    ///
    /// 不存在或类型不符时返回 `ErrorKind::InvalidArgument`，不解密、不暴露凭据。
    pub async fn require_secret_kind(
        &self,
        name: &str,
        expected: SecretKind,
    ) -> Result<SecretMeta> {
        let meta = self
            .get_secret_meta(name)
            .await?
            .ok_or_else(|| Error::invalid_argument(format!("secret '{name}' not found")))?;
        if meta.kind != expected {
            return Err(Error::invalid_argument(format!(
                "secret '{name}' has type '{}', expected '{expected}'",
                meta.kind
            )));
        }
        Ok(meta)
    }

    /// 读取并解密指定 Secret。
    pub async fn get_secret(&self, name: &str) -> Result<Option<(SecretMeta, SecretPayload)>> {
        validate_secret_name(name)?;
        let key = secret_key(name);
        let Some(raw) = self
            .metadata
            .get(key.as_slice(), ReadOptions::default())
            .await
            .map_err(map_meta_err)?
        else {
            return Ok(None);
        };
        let record = decode_secret_record(&raw)?;
        let master_key = self.master_key.load_master_key()?;
        let payload = EnvelopeCipher::decrypt(&master_key, name, &record)?;
        Ok(Some((record.meta(), payload)))
    }

    /// 读取并解密指定 S3 Secret；不存在或类型不是 S3 时返回 `ErrorKind::InvalidArgument`。
    pub async fn get_s3_secret(&self, name: &str) -> Result<S3SecretPayload> {
        let (_, payload) = self
            .get_secret(name)
            .await?
            .ok_or_else(|| Error::invalid_argument(format!("secret '{name}' not found")))?;
        match payload {
            SecretPayload::S3(s3) => Ok(s3),
            other => Err(Error::invalid_argument(format!(
                "secret '{name}' has type '{}', expected 's3'",
                other.kind()
            ))),
        }
    }

    /// 读取并解密指定 Kafka Secret；不存在或类型不是 Kafka 时返回 `ErrorKind::InvalidArgument`。
    pub async fn get_kafka_secret(&self, name: &str) -> Result<KafkaSecretPayload> {
        let (_, payload) = self
            .get_secret(name)
            .await?
            .ok_or_else(|| Error::invalid_argument(format!("secret '{name}' not found")))?;
        match payload {
            SecretPayload::Kafka(kafka) => Ok(kafka),
            other => Err(Error::invalid_argument(format!(
                "secret '{name}' has type '{}', expected 'kafka'",
                other.kind()
            ))),
        }
    }
}

fn decode_secret_record(bytes: &[u8]) -> Result<SecretRecord> {
    serde_json::from_slice(bytes)
        .map_err(|_| Error::new(ErrorKind::Internal, "corrupted secret metadata record"))
}

fn map_meta_err(err: MetaError) -> Error {
    Error::new(
        ErrorKind::Internal,
        format!("metadata store error while accessing secret: {err}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemMetaStore;

    fn test_master_key(byte: u8, id: &str) -> MasterKey {
        MasterKey::new(id, [byte; DEK_LEN])
    }

    fn sample_s3_payload() -> SecretPayload {
        SecretPayload::S3(S3SecretPayload {
            access_key: "AKIA_TEST_ACCESS_KEY".to_owned(),
            secret_key: "SUPER_SECRET_S3_KEY_VALUE".to_owned(),
            session_token: Some("TEMP_SESSION_TOKEN_XYZ".to_owned()),
            region: Some("us-east-1".to_owned()),
            endpoint: Some("http://127.0.0.1:9000".to_owned()),
            allow_http: Some(true),
        })
    }

    fn sample_kafka_payload() -> SecretPayload {
        SecretPayload::Kafka(KafkaSecretPayload {
            sasl_mechanism: "SCRAM-SHA-256".to_owned(),
            sasl_username: "kafka_user_secret".to_owned(),
            sasl_password: "kafka_password_secret_999".to_owned(),
            security_protocol: Some("sasl_ssl".to_owned()),
        })
    }

    #[test]
    fn envelope_roundtrip_and_unique_dek_per_secret() {
        let kek = test_master_key(0x42, "test-v1");
        let payload = sample_s3_payload();

        let rec1 = EnvelopeCipher::encrypt(&kek, "s3_a", &payload, 1000).unwrap();
        let rec2 = EnvelopeCipher::encrypt(&kek, "s3_b", &payload, 1000).unwrap();
        assert_ne!(rec1.encrypted_dek, rec2.encrypted_dek);
        assert_ne!(rec1.ciphertext, rec2.ciphertext);

        let dec1 = EnvelopeCipher::decrypt(&kek, "s3_a", &rec1).unwrap();
        let dec2 = EnvelopeCipher::decrypt(&kek, "s3_b", &rec2).unwrap();
        assert_eq!(dec1, payload);
        assert_eq!(dec2, payload);
    }

    #[test]
    fn tamper_ciphertext_dek_aad_and_wrong_kek_fail_with_internal() {
        let kek = test_master_key(0x11, "test-v1");
        let wrong_kek = test_master_key(0x22, "test-v2");
        let payload = sample_s3_payload();
        let rec = EnvelopeCipher::encrypt(&kek, "prod_s3", &payload, 2000).unwrap();

        // 篡改 ciphertext
        let mut bad_ct = rec.clone();
        let mut bytes = BASE64_STANDARD.decode(&bad_ct.ciphertext).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        bad_ct.ciphertext = BASE64_STANDARD.encode(&bytes);
        let err = EnvelopeCipher::decrypt(&kek, "prod_s3", &bad_ct).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);

        // 篡改 encrypted_dek
        let mut bad_dek = rec.clone();
        let mut dek_bytes = BASE64_STANDARD.decode(&bad_dek.encrypted_dek).unwrap();
        let last = dek_bytes.len() - 1;
        dek_bytes[last] ^= 0xAA;
        bad_dek.encrypted_dek = BASE64_STANDARD.encode(&dek_bytes);
        let err = EnvelopeCipher::decrypt(&kek, "prod_s3", &bad_dek).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);

        // 修改名称（AAD 不匹配）
        let mut renamed = rec.clone();
        renamed.name = "other_s3".to_owned();
        let err = EnvelopeCipher::decrypt(&kek, "other_s3", &renamed).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);

        // 查询名与记录名不一致
        let err = EnvelopeCipher::decrypt(&kek, "other_s3", &rec).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);

        // 错误 KEK
        let err = EnvelopeCipher::decrypt(&wrong_kek, "prod_s3", &rec).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);
        assert!(!err.message().contains("SUPER_SECRET_S3_KEY_VALUE"));
    }

    #[test]
    fn master_key_parsing_hex_base64_and_redaction() {
        let hex_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let mk_hex = MasterKey::parse("env-v1", hex_key).unwrap();
        let b64_key = BASE64_STANDARD.encode(mk_hex.bytes);
        let mk_b64 = MasterKey::parse("file-v1", &b64_key).unwrap();
        assert_eq!(mk_hex.bytes, mk_b64.bytes);

        let dbg = format!("{mk_hex:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("01234567"));

        let bad_raw = "not-a-valid-secret-key-material-12345";
        let err = MasterKey::parse("env-v1", bad_raw).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(!err.message().contains(bad_raw));
    }

    #[test]
    fn debug_and_record_redact_all_credentials() {
        let s3 = sample_s3_payload();
        let kafka = sample_kafka_payload();
        let kek = test_master_key(0x55, "env-v1");
        let rec = EnvelopeCipher::encrypt(&kek, "s3_sec", &s3, 12345).unwrap();

        let s3_dbg = format!("{s3:?}");
        assert_eq!(s3_dbg, "[REDACTED]");
        assert!(!s3_dbg.contains("AKIA_TEST_ACCESS_KEY"));
        assert!(!s3_dbg.contains("SUPER_SECRET_S3_KEY_VALUE"));
        assert!(!s3_dbg.contains("TEMP_SESSION_TOKEN_XYZ"));

        let kafka_dbg = format!("{kafka:?}");
        assert_eq!(kafka_dbg, "[REDACTED]");
        assert!(!kafka_dbg.contains("kafka_user_secret"));
        assert!(!kafka_dbg.contains("kafka_password_secret_999"));

        let rec_dbg = format!("{rec:?}");
        assert!(!rec_dbg.contains(&rec.encrypted_dek));
        assert!(!rec_dbg.contains(&rec.ciphertext));
        assert!(rec_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn name_and_property_validation_rejects_bad_inputs() {
        assert!(validate_secret_name("valid_Name-123").is_ok());
        assert_eq!(
            validate_secret_name("").unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            validate_secret_name("bad/name").unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            validate_secret_name(&"a".repeat(129)).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );

        let mut props = BTreeMap::new();
        props.insert("type".to_owned(), "unknown".to_owned());
        assert_eq!(
            SecretPayload::from_properties(&props).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );

        let mut s3_missing = BTreeMap::new();
        s3_missing.insert("type".to_owned(), "s3".to_owned());
        s3_missing.insert("access_key".to_owned(), "ak".to_owned());
        assert_eq!(
            SecretPayload::from_properties(&s3_missing)
                .unwrap_err()
                .kind(),
            &ErrorKind::InvalidArgument
        );

        let mut s3_extra = s3_missing.clone();
        s3_extra.insert("secret_key".to_owned(), "sk".to_owned());
        s3_extra.insert("extra_field".to_owned(), "boom".to_owned());
        assert_eq!(
            SecretPayload::from_properties(&s3_extra)
                .unwrap_err()
                .kind(),
            &ErrorKind::InvalidArgument
        );

        let mut kafka_ok = BTreeMap::new();
        kafka_ok.insert("type".to_owned(), "kafka".to_owned());
        kafka_ok.insert("sasl_mechanism".to_owned(), "scram-sha-256".to_owned());
        kafka_ok.insert("sasl_username".to_owned(), "u1".to_owned());
        kafka_ok.insert("sasl_password".to_owned(), "p1".to_owned());
        kafka_ok.insert("security_protocol".to_owned(), "SASL_SSL".to_owned());
        let parsed = SecretPayload::from_properties(&kafka_ok).unwrap();
        assert_eq!(parsed.kind(), SecretKind::Kafka);
        match parsed {
            SecretPayload::Kafka(k) => {
                assert_eq!(k.sasl_mechanism, "SCRAM-SHA-256");
                assert_eq!(k.security_protocol.as_deref(), Some("sasl_ssl"));
            }
            _ => panic!("expected kafka payload"),
        }

        let mut kafka_extra = kafka_ok.clone();
        kafka_extra.insert("unknown".to_owned(), "x".to_owned());
        assert_eq!(
            SecretPayload::from_properties(&kafka_extra)
                .unwrap_err()
                .kind(),
            &ErrorKind::InvalidArgument
        );
    }

    #[tokio::test]
    async fn secret_store_lifecycle_persistence_kafka_and_unconfigured_kek() {
        let meta = MemMetaStore::new();

        // 未配置主密钥时，CREATE SECRET 返回 InvalidArgument
        let unconfigured = StaticMasterKeyProvider::unconfigured();
        let store_no_key = SecretStore::new(&meta, &unconfigured);
        let err = store_no_key
            .create_secret("s1", &sample_s3_payload(), false)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(err.message().contains("FERROLAP_MASTER_KEY"));

        // 配置主密钥后：创建、重复冲突、IF NOT EXISTS、读取、列表、Kafka 校验、DROP
        let provider = StaticMasterKeyProvider::new(test_master_key(0x77, "file-v1"));
        let store = SecretStore::new(&meta, &provider);

        let m1 = store
            .create_secret("s3_main", &sample_s3_payload(), false)
            .await
            .unwrap();
        assert_eq!(m1.name, "s3_main");
        assert_eq!(m1.kind, SecretKind::S3);
        assert_eq!(m1.key_id, "file-v1");

        let err = store
            .create_secret("s3_main", &sample_s3_payload(), false)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Conflict);

        let m1_again = store
            .create_secret("s3_main", &sample_s3_payload(), true)
            .await
            .unwrap();
        assert_eq!(m1_again.name, "s3_main");

        store
            .create_secret("kafka_prod", &sample_kafka_payload(), false)
            .await
            .unwrap();
        let km = store
            .require_secret_kind("kafka_prod", SecretKind::Kafka)
            .await
            .unwrap();
        assert_eq!(km.kind, SecretKind::Kafka);

        let wrong_kind = store
            .require_secret_kind("s3_main", SecretKind::Kafka)
            .await
            .unwrap_err();
        assert_eq!(wrong_kind.kind(), &ErrorKind::InvalidArgument);

        let missing = store
            .require_secret_kind("no_such_secret", SecretKind::Kafka)
            .await
            .unwrap_err();
        assert_eq!(missing.kind(), &ErrorKind::InvalidArgument);

        // 模拟重启：用同一 MetaStore 新建 SecretStore 实例重加载并解密
        let reloaded = SecretStore::new(&meta, &provider);
        let list = reloaded.list_secrets().await.unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].name, "kafka_prod");
        assert_eq!(list[1].name, "s3_main");
        assert_eq!(
            reloaded.get_s3_secret("s3_main").await.unwrap(),
            match sample_s3_payload() {
                SecretPayload::S3(s) => s,
                _ => unreachable!(),
            }
        );
        assert_eq!(
            reloaded.get_kafka_secret("kafka_prod").await.unwrap(),
            match sample_kafka_payload() {
                SecretPayload::Kafka(k) => k,
                _ => unreachable!(),
            }
        );

        assert!(reloaded.drop_secret("s3_main", false).await.unwrap());
        assert!(!reloaded.drop_secret("s3_main", true).await.unwrap());
        let drop_missing = reloaded.drop_secret("s3_main", false).await.unwrap_err();
        assert_eq!(drop_missing.kind(), &ErrorKind::InvalidArgument);
    }
}
