//! 共享出站 HTTPS/TLS connector 构造（M9-8A）。
//!
//! 统一使用 `rustls`（`ring` 后端）+ `hyper-rustls` + `webpki-roots`：
//! - 显式传入 `rustls::crypto::ring::default_provider()`，不依赖进程级全局默认 provider，
//!   避免多测试并行初始化竞态；
//! - 生产路径（`extra_ca_pem == None`）加载静态 Mozilla 根证书 `webpki_roots::TLS_SERVER_ROOTS`；
//! - 测试路径（`extra_ca_pem == Some(pem)`）额外解析 PEM CA 证书加入 `RootCertStore`，
//!   使进程内自签 TLS 服务端无需修改系统信任库即可完成严格证书校验；
//! - 禁止提供跳过证书校验的开关。

use std::sync::Arc;

use ferrolap_common::{Error, Result};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpConnector;
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

fn build_tls_config(extra_ca_pem: Option<&[u8]>) -> Result<rustls::ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(pem) = extra_ca_pem {
        let mut parsed = 0usize;
        for cert in CertificateDer::pem_slice_iter(pem) {
            let cert = cert.map_err(|e| {
                Error::invalid_argument(format!("invalid TLS CA certificate PEM: {e}"))
            })?;
            roots.add(cert).map_err(|e| {
                Error::invalid_argument(format!("failed to add TLS CA certificate: {e}"))
            })?;
            parsed += 1;
        }
        if parsed == 0 {
            return Err(Error::invalid_argument(
                "TLS CA PEM did not contain any certificates",
            ));
        }
    }

    #[allow(deprecated)] // M9-8A mandates ring backend without aws-lc-rs.
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::internal(format!("failed to configure TLS protocol versions: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(config)
}

/// 构造支持 `http://` 与 `https://` 的 HTTP/1.1 connector（供 S3 客户端等使用）。
pub fn build_https_connector(extra_ca_pem: Option<&[u8]>) -> Result<HttpsConnector<HttpConnector>> {
    let http = HttpConnector::new();
    build_https_connector_with_http(http, extra_ca_pem)
}

/// 使用已配置超时/TCP 选项的 `HttpConnector` 构造 HTTP/1.1 HTTPS connector。
pub fn build_https_connector_with_http(
    mut http: HttpConnector,
    extra_ca_pem: Option<&[u8]>,
) -> Result<HttpsConnector<HttpConnector>> {
    http.enforce_http(false);
    let tls_cfg = build_tls_config(extra_ca_pem)?;
    Ok(HttpsConnectorBuilder::new()
        .with_tls_config(tls_cfg)
        .https_or_http()
        .enable_http1()
        .wrap_connector(http))
}

/// 使用已配置超时/TCP 选项的 `HttpConnector` 构造支持 HTTP/1.1 与 HTTP/2 的 HTTPS connector
/// （供 Iceberg REST 客户端使用）。
pub fn build_https_connector_h1_h2(
    mut http: HttpConnector,
    extra_ca_pem: Option<&[u8]>,
) -> Result<HttpsConnector<HttpConnector>> {
    http.enforce_http(false);
    let tls_cfg = build_tls_config(extra_ca_pem)?;
    Ok(HttpsConnectorBuilder::new()
        .with_tls_config(tls_cfg)
        .https_or_http()
        .enable_http1()
        .enable_http2()
        .wrap_connector(http))
}
