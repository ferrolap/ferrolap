//! HTTP Basic 认证，账户与 MySQL 相同。

use axum::http::HeaderMap;
use base64::Engine as _;
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_protocol::{Credential, QueryBackend};
use ferrolap_session::Engine;

/// 校验 `Authorization: Basic`。未知用户和错误口令使用同一类错误。
pub(crate) async fn authenticate_basic(engine: &Engine, headers: &HeaderMap) -> Result<String> {
    let (user, password) = basic_credentials(headers)?;
    let principal = engine
        .authenticate(&Credential {
            user,
            password,
            ..Credential::default()
        })
        .await?;
    Ok(principal.user)
}

fn basic_credentials(headers: &HeaderMap) -> Result<(String, String)> {
    let Some(value) = headers.get(axum::http::header::AUTHORIZATION) else {
        return Err(access_denied("", false));
    };
    let Ok(value) = value.to_str() else {
        return Err(access_denied("", false));
    };
    let Some(token) = value
        .strip_prefix("Basic ")
        .or_else(|| value.strip_prefix("basic "))
    else {
        return Err(access_denied("", false));
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(token.trim())
        .map_err(|_| access_denied("", false))?;
    let text = String::from_utf8(bytes).map_err(|_| access_denied("", false))?;
    let Some((user, password)) = text.split_once(':') else {
        return Err(access_denied("", false));
    };
    if user.is_empty() {
        return Err(access_denied("", !password.is_empty()));
    }
    Ok((user.to_owned(), password.to_owned()))
}

fn access_denied(user: &str, password: bool) -> Error {
    let using = if password { "YES" } else { "NO" };
    Error::new(
        ErrorKind::AccessDenied,
        format!("Access denied for user '{user}' (using password: {using})"),
    )
}
