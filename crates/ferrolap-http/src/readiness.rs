//! 健康检查读到的进程状态。HTTP 可以在 MetaStore 打开之前就回答。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

const META_STARTING: u8 = 0;
const META_OPEN: u8 = 1;
const META_CLOSED: u8 = 2;

const MYSQL_DISABLED: u8 = 0;
const MYSQL_DOWN: u8 = 1;
const MYSQL_UP: u8 = 2;

/// 供 `GET /api/health` 读取的就绪条件。
pub struct Readiness {
    metastore: AtomicU8,
    mysql: AtomicU8,
    shutting_down: AtomicBool,
}

/// 一次健康检查的判定。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthView {
    /// `ok`、`starting` 或 `shutting_down`。
    pub status: &'static str,
    /// 能回答请求即为存活。
    pub live: bool,
    /// MetaStore 已打开、未关闭，且需要时 MySQL 端口已在监听。
    pub ready: bool,
    /// `starting`、`open` 或 `closed`。
    pub metastore: &'static str,
    /// 回答请求时 HTTP 端口已在监听。
    pub http_listener: &'static str,
    /// `listening`、`not_listening` 或 `disabled`。
    pub mysql_listener: &'static str,
    /// 进程已开始关闭。
    pub shutting_down: bool,
}

impl Readiness {
    /// MetaStore 尚未打开。`mysql_enabled` 为假时不要求 9030。
    pub fn starting(mysql_enabled: bool) -> Arc<Self> {
        Arc::new(Self {
            metastore: AtomicU8::new(META_STARTING),
            mysql: AtomicU8::new(if mysql_enabled {
                MYSQL_DOWN
            } else {
                MYSQL_DISABLED
            }),
            shutting_down: AtomicBool::new(false),
        })
    }

    /// MetaStore 已打开。
    pub fn set_metastore_open(&self) {
        self.metastore.store(META_OPEN, Ordering::SeqCst);
    }

    /// MetaStore 已关闭。
    pub fn set_metastore_closed(&self) {
        self.metastore.store(META_CLOSED, Ordering::SeqCst);
    }

    /// MySQL 监听是否已绑定。`enabled == false` 时记为不需要该端口。
    pub fn set_mysql(&self, enabled: bool, listening: bool) {
        let value = if !enabled {
            MYSQL_DISABLED
        } else if listening {
            MYSQL_UP
        } else {
            MYSQL_DOWN
        };
        self.mysql.store(value, Ordering::SeqCst);
    }

    /// 进入关闭。之后健康检查为 503、`shutting_down`。
    pub fn set_shutting_down(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
    }

    /// 当前判定。`live` 恒为真：调用方已经在 HTTP 端口上收到了请求。
    pub fn view(&self) -> HealthView {
        let shutting_down = self.shutting_down.load(Ordering::SeqCst);
        let metastore = match self.metastore.load(Ordering::SeqCst) {
            META_OPEN => "open",
            META_CLOSED => "closed",
            _ => "starting",
        };
        let mysql_listener = match self.mysql.load(Ordering::SeqCst) {
            MYSQL_DISABLED => "disabled",
            MYSQL_UP => "listening",
            _ => "not_listening",
        };
        let mysql_ok = matches!(mysql_listener, "disabled" | "listening");
        let ready = metastore == "open" && !shutting_down && mysql_ok;
        let status = if shutting_down {
            "shutting_down"
        } else if ready {
            "ok"
        } else {
            "starting"
        };
        HealthView {
            status,
            live: true,
            ready,
            metastore,
            http_listener: "listening",
            mysql_listener,
            shutting_down,
        }
    }
}
