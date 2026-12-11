//! `GET /api/_load_error_log?file=<txn_id>`。
//!
//! 认证与 Stream Load 相同。成功时按对象存储的字节流返回，不把整份明细读进
//! 一个缓冲区。客户端中途断开或响应任务被取消时，流被放下，对象保留，
//! 之后的 GET 仍可取回全文。这里不另设下载超时：取消就是停止读取。

use std::time::SystemTime;

use axum::body::Body;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use ferrolap_catalog::TxnKind;
use ferrolap_storage_api::{is_load_error_log_object, load_error_log_expired, load_error_log_path};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path;

use crate::AppState;
use crate::auth::authenticate_basic;

pub(crate) async fn load_error_log(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Response {
    let Some(engine) = state.engine_handle() else {
        return text(StatusCode::INTERNAL_SERVER_ERROR, "server is not ready");
    };
    if let Err(error) = authenticate_basic(&engine, &headers).await {
        return text(StatusCode::UNAUTHORIZED, error.message());
    }
    let Ok(txn_id) = parse_file_query(query.as_deref()) else {
        return text(StatusCode::BAD_REQUEST, "invalid file query parameter");
    };
    let info = match engine
        .txn_manager()
        .get(ferrolap_common::TxnId(txn_id))
        .await
    {
        Ok(Some(info)) if info.kind == TxnKind::StreamLoad => info,
        Ok(_) => return text(StatusCode::NOT_FOUND, "error log not found"),
        Err(error) => {
            eprintln!("load_error_log: transaction lookup failed: {error}");
            return text(
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read error log",
            );
        }
    };
    let _ = info;
    let store = engine.object_store();
    let path = Path::from(load_error_log_path(txn_id));
    if !is_load_error_log_object(path.as_ref()) {
        return text(StatusCode::NOT_FOUND, "error log not found");
    }
    let got = match store.get(&path).await {
        Ok(got) => got,
        Err(error) if is_missing(&error) => {
            return text(StatusCode::NOT_FOUND, "error log not found");
        }
        Err(error) => {
            eprintln!("load_error_log: get {path} failed: {error}");
            return text(
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read error log",
            );
        }
    };
    let modified = SystemTime::from(got.meta.last_modified);
    if load_error_log_expired(modified, SystemTime::now()) {
        return text(StatusCode::NOT_FOUND, "error log not found");
    }
    let size = got.meta.size;
    let filename = format!("attachment; filename=\"load_error_log_{txn_id}.log\"");
    let stream = got.into_stream().map_err(|error| {
        // 头已经发出之后，流错误只能结束连接。对象不删除。
        std::io::Error::other(error.to_string())
    });
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let Ok(disposition) = HeaderValue::from_str(&filename) {
        headers.insert(header::CONTENT_DISPOSITION, disposition);
    }
    headers.insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    if let Ok(length) = HeaderValue::from_str(&size.to_string()) {
        headers.insert(header::CONTENT_LENGTH, length);
    }
    response
}

fn text(status: StatusCode, message: &str) -> Response {
    (status, message.to_owned()).into_response()
}

/// `file` 必须是唯一查询参数，值是不带前导零的十进制 u64（`0` 除外）。
pub(crate) fn parse_file_query(query: Option<&str>) -> Result<u64, ()> {
    let Some(query) = query.filter(|query| !query.is_empty()) else {
        return Err(());
    };
    let mut file = None;
    for pair in query.split('&') {
        if pair.is_empty() {
            return Err(());
        }
        let Some((key, value)) = pair.split_once('=') else {
            return Err(());
        };
        if key != "file" || file.is_some() {
            return Err(());
        }
        file = Some(value);
    }
    let file = file.ok_or(())?;
    if file.is_empty() || !file.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(());
    }
    if file.len() > 1 && file.starts_with('0') {
        return Err(());
    }
    file.parse().map_err(|_| ())
}

fn is_missing(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::NotFound { .. })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_query_accepts_only_a_canonical_txn_id() {
        assert_eq!(parse_file_query(Some("file=1003")), Ok(1003));
        assert_eq!(parse_file_query(Some("file=0")), Ok(0));
        assert!(parse_file_query(None).is_err());
        assert!(parse_file_query(Some("")).is_err());
        assert!(parse_file_query(Some("file=")).is_err());
        assert!(parse_file_query(Some("file=01")).is_err());
        assert!(parse_file_query(Some("file=-1")).is_err());
        assert!(parse_file_query(Some("file=1&extra=1")).is_err());
        assert!(parse_file_query(Some("file=1&file=2")).is_err());
        assert!(parse_file_query(Some("label=1")).is_err());
    }
}
