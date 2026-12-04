//! `POST /api/{db}/{table}/_compact`。
//!
//! 只做 HTTP 入口：鉴权与 Stream Load 相同，立即返回 JSON，不等待合并结束。
//! 不读取 `storage.compaction.enabled`。main 上还没有能启动一次数据 Compaction
//! 并立刻返回事务号的接口，因此这里记 `fail`，不发明存储实现，也不改 ferrolap-load。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use ferrolap_catalog::TableMeta;
use ferrolap_common::{CompactionKind, CompactionStatus, OpsMetrics, TableId};
use serde::Serialize;

use crate::AppState;
use crate::auth::authenticate_basic;

#[derive(Serialize)]
pub(crate) struct CompactBody {
    #[serde(rename = "Status")]
    status: &'static str,
    #[serde(rename = "TxnId")]
    txn_id: Option<u64>,
    #[serde(rename = "Message")]
    message: String,
}

/// 手动 Compaction 的立即结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompactStart {
    /// 是否因为该表已有任务而没有再启动。
    pub already_running: bool,
    /// 是否失败。
    pub failed: bool,
    /// 事务号。失败时为空。
    pub txn_id: Option<u64>,
    /// 响应说明。
    pub message: String,
}

/// HTTP 调用的 Compaction 入口。
pub(crate) trait ManualCompact: Send + Sync {
    /// 尝试启动。必须马上返回。
    fn trigger(&self, table: &TableMeta) -> CompactStart;
}

/// 阶段 0 没有合并任务。同一表已记下进行中的任务时不再启动。
pub(crate) struct CompactGate {
    ops: Arc<OpsMetrics>,
    running: Mutex<HashMap<TableId, u64>>,
    next_txn: AtomicU64,
    /// 为真时第一次调用会留下进行中的任务。阶段 0 默认否。
    hold: bool,
}

impl CompactGate {
    pub(crate) fn phase0(ops: Arc<OpsMetrics>) -> Self {
        Self {
            ops,
            running: Mutex::new(HashMap::new()),
            next_txn: AtomicU64::new(1),
            hold: false,
        }
    }

    /// 测试用：第一次触发记为已启动并占住该表。
    #[cfg(test)]
    pub(crate) fn holding(ops: Arc<OpsMetrics>) -> Self {
        Self {
            hold: true,
            ..Self::phase0(ops)
        }
    }
}

impl ManualCompact for CompactGate {
    fn trigger(&self, table: &TableMeta) -> CompactStart {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(txn) = running.get(&table.id).copied() {
            drop(running);
            self.ops
                .record_compaction(CompactionKind::Data, CompactionStatus::AlreadyRunning);
            return CompactStart {
                already_running: true,
                failed: false,
                txn_id: Some(txn),
                message: "compaction already running".to_owned(),
            };
        }
        if self.hold {
            let txn = self.next_txn.fetch_add(1, Ordering::Relaxed);
            running.insert(table.id, txn);
            drop(running);
            self.ops
                .record_compaction(CompactionKind::Data, CompactionStatus::Started);
            self.ops.compaction_started(CompactionKind::Data);
            return CompactStart {
                already_running: false,
                failed: false,
                txn_id: Some(txn),
                message: "compaction started".to_owned(),
            };
        }
        drop(running);
        self.ops
            .record_compaction(CompactionKind::Data, CompactionStatus::Fail);
        CompactStart {
            already_running: false,
            failed: true,
            txn_id: None,
            message: "data compaction is not implemented in phase 0".to_owned(),
        }
    }
}

pub(crate) async fn compact(
    State(state): State<AppState>,
    Path((database, table)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<CompactBody>, (StatusCode, String)> {
    let Some(engine) = state.engine_handle() else {
        return Ok(Json(CompactBody {
            status: "Fail",
            txn_id: None,
            message: "server is not ready".to_owned(),
        }));
    };
    authenticate_basic(&engine, &headers)
        .await
        .map_err(|error| (StatusCode::UNAUTHORIZED, error.message().to_owned()))?;
    let table = match engine.load_target(&database, &table).await {
        Ok(table) => table,
        Err(error) => {
            return Ok(Json(CompactBody {
                status: "Fail",
                txn_id: None,
                message: error.message().to_owned(),
            }));
        }
    };
    let start = state.compact.trigger(&table);
    let status = if start.failed { "Fail" } else { "Success" };
    Ok(Json(CompactBody {
        status,
        txn_id: start.txn_id,
        message: start.message,
    }))
}
