//! 语句级警告收集（M9-4B）。
//!
//! 会话层在执行一条语句期间设置任务本地收集器；查询层（例如
//! `information_schema` 列举外部目录失败时）把警告写入收集器，语句结束后
//! 由会话层转存为 `SHOW WARNINGS` 可见的警告。未设置收集器时忽略警告。

use std::future::Future;
use std::sync::{Arc, Mutex};

tokio::task_local! {
    static STATEMENT_WARNINGS: Arc<Mutex<Vec<String>>>;
}

/// 记录一条语句警告；当前任务没有收集器时不做任何事。
pub fn push_statement_warning(message: String) {
    let _ = STATEMENT_WARNINGS.try_with(|warnings| {
        warnings.lock().unwrap().push(message);
    });
}

/// 在带警告收集器的作用域中执行 `future`，返回结果与收集到的警告。
pub async fn collect_statement_warnings<F: Future>(future: F) -> (F::Output, Vec<String>) {
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let output = STATEMENT_WARNINGS
        .scope(Arc::clone(&warnings), future)
        .await;
    let collected = warnings.lock().unwrap().clone();
    (output, collected)
}
