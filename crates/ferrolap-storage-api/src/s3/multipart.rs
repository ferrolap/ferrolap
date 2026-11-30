//! multipart 上传（存储设计 r3.24 §4.5「未完成的 multipart」）。
//!
//! - Initiate / UploadPart / Complete / Abort；UploadPart 与 Abort 可重试，Abort 的
//!   `NoSuchUpload` 视为成功。
//! - Complete 带 `If-None-Match: *`（只创建，§7.1）；200 响应体里的 `SlowDown` /
//!   `InternalError` 由传输层按同一预算重试。返回 412 后必须 Abort（实测
//!   该 upload 会残留）。若先前尝试结果不明、重试得到 404 `NoSuchUpload`，HEAD 目标并
//!   比对 ETag 是否为 `…-N`（N 为分片数），且对象元数据里的上传标记等于本次
//!   Initiate 写入的唯一标记；任一不符即按失败处理。
//! - 分片失败、Complete 失败时在当前调用里等待 Abort（受客户端总时限约束）；被 Drop
//!   时在共享的专用清理 runtime 上尽力 Abort，不依赖调用方 runtime 的生命周期。只有
//!   Abort 成功（含 `NoSuchUpload`）或 Complete 成功后才算已结算。
//! - 完成、中止或失败之后，`put_part` / `complete` 返回错误，不发布。

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use hyper::{Method, StatusCode};
use object_store::path::Path;
use object_store::{Attributes, GetOptions, MultipartUpload, PutPayload, PutResult, UploadPart};

use super::client::{S3Request, known_code};
use super::xml::{self, CompleteBody};
use super::{Inner, apply_attributes, generic, payload_bytes, status_error};

/// Initiate 时写入的对象元数据键（`x-amz-meta-` 之后的部分），值为每次上传唯一的
/// 标记；Complete 结果不明时用它确认对象确实由本次上传产生。GET 不把它返回给调用方，
/// 调用方属性也不得使用该键（PUT 与 Initiate 共用的属性编码处拒绝）。S3 后端此前
/// 未发布过，不存在用同名键写入的旧对象。
pub(crate) const UPLOAD_TOKEN_META: &str = "ferrolap-upload-token";

#[derive(Default)]
struct UploadState {
    /// 已完成、已中止或已失败：拒绝后续 put_part / complete。
    closed: AtomicBool,
    /// 已完成，或 Abort 已确认成功：Drop 时不再 Abort。
    settled: AtomicBool,
}

impl UploadState {
    fn settle(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.settled.store(true, Ordering::SeqCst);
    }
}

/// 一个进行中的 S3 multipart 上传。
pub(crate) struct S3Multipart {
    inner: Arc<Inner>,
    location: Path,
    key: String,
    upload_id: String,
    token: String,
    parts: Arc<Mutex<Vec<Option<String>>>>,
    state: Arc<UploadState>,
}

impl fmt::Debug for S3Multipart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Multipart")
            .field("location", &self.location)
            .field("upload_id", &self.upload_id)
            .finish_non_exhaustive()
    }
}

fn closed_error(location: &Path) -> object_store::Error {
    generic(format!(
        "multipart upload to {location} is closed (completed, aborted or failed); nothing is published"
    ))
}

/// 发 Abort；2xx 与 404 `NoSuchUpload` 视为成功，其余（含其他 404）均为失败。
pub(crate) async fn abort_upload(
    inner: &Inner,
    key: &str,
    upload_id: &str,
    location: &Path,
) -> object_store::Result<()> {
    let req = S3Request::new(Method::DELETE, Some(key.to_owned())).query("uploadId", upload_id);
    let reply = inner.send(&req).await?;
    if reply.status.is_success()
        || (reply.status == StatusCode::NOT_FOUND && reply.error_body().code == "NoSuchUpload")
    {
        return Ok(());
    }
    Err(status_error(&reply, location.as_ref()))
}

/// 在当前调用里关闭并 Abort；成功才标记已结算，失败时留给 Drop 再试一次。
async fn close_and_abort(
    inner: &Inner,
    key: &str,
    upload_id: &str,
    location: &Path,
    state: &UploadState,
) -> object_store::Result<()> {
    state.closed.store(true, Ordering::SeqCst);
    let result = abort_upload(inner, key, upload_id, location).await;
    if result.is_ok() {
        state.settled.store(true, Ordering::SeqCst);
    }
    result
}

/// Drop 时兜底 Abort 用的共享 runtime：一个专用工作线程，独立于调用方 runtime
/// （调用方可能是一次性 runtime，返回后即销毁）。任务数随未结算句柄增长，但不再
/// 每个句柄占一个线程。进程退出时可能来不及完成，残留对列举不可见，由生命周期
/// 规则回收。
fn cleanup_runtime() -> Option<&'static tokio::runtime::Runtime> {
    static RUNTIME: std::sync::OnceLock<Option<tokio::runtime::Runtime>> =
        std::sync::OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("ferrolap-s3-cleanup")
                .enable_all()
                .build()
                .ok()
        })
        .as_ref()
}

fn background_abort(inner: Arc<Inner>, key: String, upload_id: String, location: Path) {
    if let Some(runtime) = cleanup_runtime() {
        runtime.spawn(async move {
            let _ = abort_upload(&inner, &key, &upload_id, &location).await;
        });
    }
}

impl S3Multipart {
    /// Initiate（`POST ?uploads`）。
    /// 支持的属性随 Initiate 发送，不支持的属性报错；标签忽略。
    pub(crate) async fn initiate(
        inner: Arc<Inner>,
        location: &Path,
        attributes: &Attributes,
    ) -> object_store::Result<Self> {
        let key = inner.key(location);
        let token = uuid::Uuid::now_v7().simple().to_string();
        let req = apply_attributes(
            S3Request::new(Method::POST, Some(key.clone()))
                .query("uploads", "")
                .read_body(),
            attributes,
        )?
        .header(&format!("x-amz-meta-{UPLOAD_TOKEN_META}"), &token);
        let reply = inner.send(&req).await?;
        if !reply.status.is_success() {
            return Err(status_error(&reply, location.as_ref()));
        }
        let bytes = reply.read_bytes().map_err(generic)?;
        let upload_id = xml::parse_upload_id(&String::from_utf8_lossy(bytes)).map_err(generic)?;
        Ok(Self {
            inner,
            location: location.clone(),
            key,
            upload_id,
            token,
            parts: Arc::new(Mutex::new(Vec::new())),
            state: Arc::new(UploadState::default()),
        })
    }

    /// 失败路径：关闭并在当前调用里 Abort，返回原错误。
    async fn fail(&self, error: object_store::Error) -> object_store::Error {
        let _ = close_and_abort(
            &self.inner,
            &self.key,
            &self.upload_id,
            &self.location,
            &self.state,
        )
        .await;
        error
    }

    /// 先前尝试结果不明、重试得到 NoSuchUpload：HEAD 目标，要求 `…-N` ETag 且上传
    /// 标记等于本次的标记。
    async fn completed_elsewhere(&self, parts: usize) -> object_store::Result<Option<PutResult>> {
        let head = self
            .inner
            .get_reply(&self.location, &GetOptions::new().with_head(true))
            .await;
        let Ok(reply) = head else {
            return Ok(None);
        };
        let etag = reply.header("etag").map(str::to_owned);
        let suffix = format!("-{parts}");
        let ours =
            reply.header(&format!("x-amz-meta-{UPLOAD_TOKEN_META}")) == Some(self.token.as_str());
        Ok((ours
            && etag
                .as_deref()
                .is_some_and(|e| e.trim_matches('"').ends_with(&suffix)))
        .then(|| PutResult {
            e_tag: etag.clone(),
            version: reply.header("x-amz-version-id").map(str::to_owned),
        }))
    }
}

#[async_trait]
impl MultipartUpload for S3Multipart {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let index = {
            let mut parts = self.parts.lock().unwrap_or_else(|e| e.into_inner());
            parts.push(None);
            parts.len() - 1
        };
        let inner = Arc::clone(&self.inner);
        let parts = Arc::clone(&self.parts);
        let state = Arc::clone(&self.state);
        let key = self.key.clone();
        let upload_id = self.upload_id.clone();
        let location = self.location.clone();
        Box::pin(async move {
            if state.closed.load(Ordering::SeqCst) {
                return Err(closed_error(&location));
            }
            let req = S3Request::new(Method::PUT, Some(key.clone()))
                .query("partNumber", (index + 1).to_string())
                .query("uploadId", upload_id.clone())
                .body(payload_bytes(data));
            let result = async {
                let reply = inner.send(&req).await?;
                if !reply.status.is_success() {
                    return Err(status_error(&reply, location.as_ref()));
                }
                reply
                    .header("etag")
                    .map(str::to_owned)
                    .ok_or_else(|| generic("S3 UploadPart response without ETag"))
            }
            .await;
            match result {
                Ok(etag) => {
                    parts.lock().unwrap_or_else(|e| e.into_inner())[index] = Some(etag);
                    Ok(())
                }
                Err(error) => {
                    let _ = close_and_abort(&inner, &key, &upload_id, &location, &state).await;
                    Err(error)
                }
            }
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.state.closed.load(Ordering::SeqCst) {
            return Err(closed_error(&self.location));
        }
        if self
            .parts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
        {
            // S3 至少需要一个分片：空对象上传一个空分片。
            self.put_part(PutPayload::new()).await?;
        }
        let etags: Option<Vec<String>> = {
            let parts = self.parts.lock().unwrap_or_else(|e| e.into_inner());
            parts.iter().cloned().collect()
        };
        let Some(etags) = etags else {
            return Err(self
                .fail(generic("complete called before every part finished"))
                .await);
        };
        let mut body = String::from("<CompleteMultipartUpload>");
        for (i, etag) in etags.iter().enumerate() {
            body.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                i + 1,
                xml::escape(etag)
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let req = S3Request::new(Method::POST, Some(self.key.clone()))
            .query("uploadId", self.upload_id.clone())
            .header("if-none-match", "*")
            .body(body.into())
            .read_body();
        let reply = match self.inner.send(&req).await {
            Ok(reply) => reply,
            Err(error) => return Err(self.fail(error).await),
        };
        // 200 内嵌的 SlowDown / InternalError 已由传输层按同一预算重试，并计入
        // prior_unknown。
        let prior_unknown = reply.prior_unknown;
        let status = reply.status;
        if status.is_success() {
            let parsed = reply.read_bytes().map_err(generic).and_then(|bytes| {
                xml::parse_complete(&String::from_utf8_lossy(bytes)).map_err(generic)
            });
            let parsed = match parsed {
                Ok(parsed) => parsed,
                Err(error) => return Err(self.fail(error).await),
            };
            match parsed {
                CompleteBody::Done(etag) => {
                    self.state.settle();
                    return Ok(PutResult {
                        e_tag: etag,
                        version: reply.header("x-amz-version-id").map(str::to_owned),
                    });
                }
                CompleteBody::Error(error) => {
                    let error = generic(format!("S3 complete failed: {}", known_code(&error.code)));
                    return Err(self.fail(error).await);
                }
            }
        }
        if status == StatusCode::PRECONDITION_FAILED {
            // Complete 返回 412 后必须 Abort。
            let abort = close_and_abort(
                &self.inner,
                &self.key,
                &self.upload_id,
                &self.location,
                &self.state,
            )
            .await;
            let source = if abort.is_ok() {
                "S3 412 on CompleteMultipartUpload: object already exists; upload aborted"
            } else {
                "S3 412 on CompleteMultipartUpload: object already exists; aborting the upload \
                 failed and will be retried when the handle is dropped"
            };
            return Err(object_store::Error::AlreadyExists {
                path: self.location.as_ref().to_owned(),
                source: source.into(),
            });
        }
        if status == StatusCode::NOT_FOUND
            && prior_unknown
            && reply.error_body().code == "NoSuchUpload"
        {
            let parts = etags.len();
            if let Some(result) = self.completed_elsewhere(parts).await? {
                self.state.settle();
                return Ok(result);
            }
        }
        let error = status_error(&reply, self.location.as_ref());
        Err(self.fail(error).await)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        close_and_abort(
            &self.inner,
            &self.key,
            &self.upload_id,
            &self.location,
            &self.state,
        )
        .await
    }
}

impl Drop for S3Multipart {
    fn drop(&mut self) {
        if !self.state.settled.load(Ordering::SeqCst) {
            self.state.closed.store(true, Ordering::SeqCst);
            background_abort(
                Arc::clone(&self.inner),
                self.key.clone(),
                self.upload_id.clone(),
                self.location.clone(),
            );
        }
    }
}

impl Inner {
    /// ListMultipartUploads：列出 key 前缀下未完成的上传。目前只供测试核对残留；
    /// 按 orphan_grace 回收属后续可选片。
    #[cfg(test)]
    pub(crate) async fn list_uploads(
        &self,
        prefix: &str,
    ) -> object_store::Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        let mut marker: Option<(String, String)> = None;
        loop {
            let mut req = S3Request::new(Method::GET, None).query("uploads", "");
            if !prefix.is_empty() {
                req = req.query("prefix", prefix);
            }
            if let Some((key, id)) = &marker {
                req = req.query("key-marker", key.clone());
                if !id.is_empty() {
                    req = req.query("upload-id-marker", id.clone());
                }
            }
            let reply = self.send(&req.read_body()).await?;
            if !reply.status.is_success() {
                return Err(status_error(&reply, prefix));
            }
            let bytes = reply.read_bytes().map_err(generic)?;
            let (uploads, next) =
                xml::parse_uploads(&String::from_utf8_lossy(bytes)).map_err(generic)?;
            out.extend(uploads);
            match next {
                Some(next) => marker = Some(next),
                None => return Ok(out),
            }
        }
    }
}
