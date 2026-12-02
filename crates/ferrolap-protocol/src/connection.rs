use std::sync::Mutex;
use std::time::Instant;

use crate::ShutdownSignal;

/// 已分配握手编号的协议连接及其当前语句。
#[derive(Debug)]
pub struct ProtocolConnection {
    id: u32,
    activity: Mutex<Activity>,
    closing: ShutdownSignal,
}

#[derive(Debug)]
struct Activity {
    since: Instant,
    retired: bool,
    statement: Option<(String, ShutdownSignal)>,
}

impl ProtocolConnection {
    /// 为握手编号建立活动状态。
    pub fn new(id: u32) -> Self {
        Self {
            id,
            activity: Mutex::new(Activity {
                since: Instant::now(),
                retired: false,
                statement: None,
            }),
            closing: ShutdownSignal::new(),
        }
    }

    /// 握手包中的连接编号。
    pub fn id(&self) -> u32 {
        self.id
    }

    /// 将初始空闲时间重置到认证成功时。
    pub fn authenticated(&self) {
        self.activity.lock().unwrap().since = Instant::now();
    }

    /// 开始记录一条语句，直到完成执行或释放守卫。
    pub fn begin(&self, sql: &str) -> Option<ProtocolStatement<'_>> {
        let mut activity = self.activity.lock().unwrap();
        if activity.retired || self.closing.is_requested() {
            return None;
        }
        let cancel = ShutdownSignal::new();
        activity.since = Instant::now();
        activity.statement = Some((sql.to_owned(), cancel.clone()));
        Some(ProtocolStatement {
            connection: self,
            cancel,
            finished: false,
        })
    }

    /// 在套接字退出后立即结束该编号的可见性。
    pub fn retire(&self) {
        self.activity.lock().unwrap().retired = true;
    }

    /// 获取当前 SQL 和进入当前状态后的整秒数，已退出的连接返回空。
    pub fn activity(&self, full: bool) -> Option<(Option<String>, u64)> {
        let activity = self.activity.lock().unwrap();
        if activity.retired {
            return None;
        }
        let sql = activity.statement.as_ref().map(|(sql, _)| {
            if full {
                sql.clone()
            } else {
                sql.chars().take(100).collect()
            }
        });
        Some((sql, activity.since.elapsed().as_secs()))
    }

    /// 连接关闭请求。
    pub fn closing(&self) -> &ShutdownSignal {
        &self.closing
    }

    /// 取消当前语句或请求关闭连接，返回连接此前是否仍可用。
    pub fn kill(&self, close: bool, own_connection: bool) -> bool {
        let activity = self.activity.lock().unwrap();
        if activity.retired || self.closing.is_requested() {
            return false;
        }
        if !own_connection && let Some((_, cancel)) = &activity.statement {
            cancel.request();
        }
        if close {
            self.closing.request();
        }
        true
    }
}

/// 跟踪协议语句的活动状态和单条语句取消信号。
pub struct ProtocolStatement<'a> {
    connection: &'a ProtocolConnection,
    cancel: ShutdownSignal,
    finished: bool,
}

impl ProtocolStatement<'_> {
    /// 当前语句的取消信号。
    pub fn cancel(&self) -> &ShutdownSignal {
        &self.cancel
    }

    /// 完成语句，返回完成前是否收到取消请求。
    pub fn finish(&mut self) -> bool {
        if !self.finished {
            let mut activity = self.connection.activity.lock().unwrap();
            activity.statement = None;
            activity.since = Instant::now();
            self.finished = true;
        }
        self.cancel.is_requested()
    }
}

impl Drop for ProtocolStatement<'_> {
    fn drop(&mut self) {
        self.finish();
    }
}
