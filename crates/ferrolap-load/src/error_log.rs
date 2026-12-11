//! Stream Load 错误行明细（数据接入设计 §8.5）。
//!
//! 文件写到表存储所用的对象存储 `<存储根>/load_error_log/<txn_id>.log`。
//! `local` 后端的 create-only put 先写临时文件再 `hard_link`；对象存储走一次
//! PUT，不走 multipart。明细缓冲计入 [`import_detail_memory_bytes`]，不参与
//! `ResourceExhausted` 判定。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[cfg(test)]
use std::cell::Cell;
#[cfg(test)]
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use ferrolap_common::{DbId, TableId};
use ferrolap_storage_api::load_error_log_path;
use object_store::path::Path;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};

/// 每次导入最多保存的过滤行数。
pub(crate) const MAX_SAVED_ROWS: usize = 1000;
/// 明细文件编码后的上限，含首行与末尾标记。
pub(crate) const MAX_LOG_BYTES: usize = 64 * 1024 * 1024;
/// 明细写入时限的固定上限。实际时限还受事务 deadline 剩余时间约束。
pub(crate) const WRITE_LIMIT: Duration = Duration::from_secs(30);
/// 超过 1 MiB 的过滤行，原文列最多保留的前缀。
pub(crate) const RAW_PREFIX: usize = 1024;

const FOOTER_LIMITS: &str = "limits=rows:1000,bytes:67108864";

static DETAIL_BYTES: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
static DETAIL_LOCK: Mutex<()> = Mutex::new(());

#[cfg(test)]
thread_local! {
    static LAST_CHARGE_DELTA: Cell<u64> = const { Cell::new(0) };
    static ESCAPE_INPUT_BYTES: Cell<u64> = const { Cell::new(0) };
}

/// 进行中的导入目前为错误明细保留的字节数。
///
/// 收集期间按每条已保存过滤行的编码后长度累计，与 64 MiB 文件上限同一口径，
/// 不按转义前的原文计（转义前的长度最坏大约只有编码长度的四分之一）。
/// 行缓冲在编码后释放；编码得到的 `Bytes` 从放入内存到 PUT 返回前计入本计数。
/// 计数留给以后的导入准入核对余量。当前没有按合计内存拒绝导入的准入，
/// 本函数的返回值不参与 `ResourceExhausted`。见 [`import_reject_for_memory`]。
pub fn import_detail_memory_bytes() -> u64 {
    DETAIL_BYTES.load(Ordering::Acquire)
}

/// 拒绝判定只看写缓冲。`detail_bytes` 不参与比较。
///
/// 这是给尚未落地的合计内存准入留的口径：明细字节可以记入用量，但不能单独把
/// 导入打成 `ResourceExhausted`。现在没有任何调用方用它做准入。
pub fn import_reject_for_memory(write_bytes: u64, detail_bytes: u64, write_quota: u64) -> bool {
    let _ = detail_bytes;
    write_bytes > write_quota
}

struct Charge(u64);

impl Charge {
    fn new(bytes: u64) -> Self {
        if bytes > 0 {
            detail_add(bytes);
        }
        Self(bytes)
    }

    fn bytes(&self) -> u64 {
        self.0
    }
}

fn detail_add(bytes: u64) {
    #[cfg(test)]
    {
        let _guard = DETAIL_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let before = DETAIL_BYTES.load(Ordering::Relaxed);
        DETAIL_BYTES.fetch_add(bytes, Ordering::AcqRel);
        let after = DETAIL_BYTES.load(Ordering::Relaxed);
        LAST_CHARGE_DELTA.with(|cell| cell.set(after.saturating_sub(before)));
    }
    #[cfg(not(test))]
    {
        DETAIL_BYTES.fetch_add(bytes, Ordering::AcqRel);
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.0 > 0 {
            #[cfg(test)]
            let _guard = DETAIL_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
            DETAIL_BYTES.fetch_sub(self.0, Ordering::AcqRel);
        }
    }
}

/// 一条已判定的过滤行，原文保留到明细编码完成。
#[derive(Debug)]
pub(crate) struct FilteredDetail {
    /// 与 `Message` 样本相同的行号。
    pub line: u64,
    /// 不含原文预览的原因。超限行在记录时改写成 `retained <n>` 形式。
    pub reason: String,
    /// 未超过 1 MiB 的整行原文，或超限行的保留前缀。
    pub raw: Vec<u8>,
}

struct Kept {
    line: u64,
    reason: String,
    raw: Vec<u8>,
}

/// 一次导入收集到的过滤行。
pub(crate) struct ErrorLog {
    rows: Vec<Kept>,
    filtered: u64,
    truncated: bool,
    charge: Charge,
    /// 已保存各行编码后的长度之和，不含首行和截断标记。
    body_len: usize,
    meta: LogMeta,
}

impl ErrorLog {
    pub(crate) fn new() -> Self {
        Self {
            rows: Vec::new(),
            filtered: 0,
            truncated: false,
            charge: Charge::new(0),
            body_len: 0,
            meta: LogMeta {
                txn_id: 0,
                db: DbId(0),
                table: TableId(0),
                label: String::new(),
                format: "csv",
            },
        }
    }

    /// 用这次导入的身份计算首行的精确长度。行处理开始前调用。
    pub(crate) fn set_meta(&mut self, meta: LogMeta) {
        self.meta = meta;
    }

    /// 放下已保存的行。编码完成或确定不写文件之后调用，计数随 charge 释放。
    pub(crate) fn release(&mut self) {
        self.rows.clear();
        self.body_len = 0;
        self.charge = Charge::new(0);
    }

    pub(crate) fn filtered(&self) -> u64 {
        self.filtered
    }

    #[cfg(test)]
    fn retained_bytes(&self) -> u64 {
        self.charge.bytes()
    }

    /// 记一条过滤行。达到 1000 条或再记会使文件或缓冲超过 64 MiB 时不再保存，
    /// 也不保存半条。
    pub(crate) fn record(&mut self, mut detail: FilteredDetail) {
        self.filtered += 1;
        if self.truncated {
            return;
        }
        if detail
            .reason
            .starts_with("malformed row (row exceeds byte limit)")
        {
            if detail.raw.len() > RAW_PREFIX {
                detail.raw.truncate(RAW_PREFIX);
            }
            detail.reason = format!(
                "malformed row (row exceeds byte limit); retained {} of > 1 MiB bytes",
                detail.raw.len()
            );
        }
        if self.rows.len() >= MAX_SAVED_ROWS {
            self.truncated = true;
            return;
        }
        let row_len = line_len(detail.line, &detail.reason, &detail.raw);
        let saved_next = self.rows.len() + 1;
        let file_len =
            header(&self.meta, self.filtered, saved_next as u64).len() + self.body_len + row_len;
        // 按这一行编码后的长度记账。转义前的原因加原文最坏大约只有编码长度的
        // 四分之一。是否保存仍由 `file_len` 与 64 MiB 的比较决定：编码长度不短于
        // 转义前的长度，首行又在 `file_len` 里，所以先触顶的仍是文件上限。
        let addition = row_len as u64;
        if self.charge.bytes().saturating_add(addition) > MAX_LOG_BYTES as u64
            || file_len > MAX_LOG_BYTES
        {
            self.truncated = true;
            return;
        }
        let next = self.charge.bytes().saturating_add(addition);
        self.charge = Charge::new(next);
        self.body_len += row_len;
        self.rows.push(Kept {
            line: detail.line,
            reason: detail.reason,
            raw: detail.raw,
        });
    }

    pub(crate) fn encode(&self, meta: &LogMeta) -> EncodedLog {
        let mut saved = self.rows.len();
        let mut truncated = self.truncated || saved < self.filtered as usize;
        // `filtered` 是 u64，保存条数达到它时上面的比较只在截断标记已经为真时成立。
        if self.rows.len() < self.filtered as usize {
            truncated = true;
        }
        loop {
            let bytes = render(meta, &self.rows[..saved], self.filtered, truncated);
            if bytes.len() <= MAX_LOG_BYTES || saved == 0 {
                let warning = truncated.then(|| {
                    format!(
                        "error log truncated: saved {saved} of {} filtered rows",
                        self.filtered
                    )
                });
                return EncodedLog {
                    bytes: Bytes::from(bytes),
                    warning,
                };
            }
            saved -= 1;
            truncated = true;
        }
    }
}

impl Drop for ErrorLog {
    fn drop(&mut self) {
        // `charge` 的 Drop 释放计数。这里只是让所有权留在结构里。
    }
}

/// 编码后的明细。行缓冲仍由 [`ErrorLog`] 计入导入内存，直到它被放下。
pub(crate) struct EncodedLog {
    pub bytes: Bytes,
    pub warning: Option<String>,
}

/// 写入明细所需的事务身份。
pub(crate) struct LogMeta {
    pub txn_id: u64,
    pub db: DbId,
    pub table: TableId,
    pub label: String,
    pub format: &'static str,
}

/// 明细写入的结果。失败不改变导入的 `Status`。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LogWrite {
    pub url: Option<String>,
    pub warning: Option<String>,
    pub error_log_ref: String,
}

impl LogWrite {
    pub(crate) fn omitted() -> Self {
        Self {
            url: None,
            warning: None,
            error_log_ref: String::new(),
        }
    }
}

/// 行处理结束时的写入时限。deadline 已过返回 `None`，调用方不写明细。
pub(crate) fn write_budget(now: Instant, deadline: Instant) -> Option<Duration> {
    let remaining = deadline.checked_duration_since(now)?;
    if remaining.is_zero() {
        return None;
    }
    Some(remaining.min(WRITE_LIMIT))
}

/// 先写明细，再由调用方写终态批次。
pub(crate) async fn write_error_log(
    objects: Option<&dyn ObjectStore>,
    deadline: Instant,
    meta: &LogMeta,
    log: &mut ErrorLog,
    put_delay: Duration,
    put_error: Option<&str>,
) -> LogWrite {
    if log.filtered() == 0 {
        return LogWrite::omitted();
    }
    let now = Instant::now();
    let Some(budget) = write_budget(now, deadline) else {
        return LogWrite::omitted();
    };
    let Some(objects) = objects else {
        return failed("object store is unavailable");
    };
    let encoded = log.encode(meta);
    log.release();
    // 行缓冲已放下。编码结果在 PUT 返回前仍在内存里，按它的长度计入用量。
    let _encoded_charge = Charge::new(encoded.bytes.len() as u64);
    let warning = encoded.warning.clone();
    if let Some(message) = put_error {
        return failed(message);
    }
    let path = Path::from(load_error_log_path(meta.txn_id));
    let payload = PutPayload::from(Bytes::clone(&encoded.bytes));
    let put = async {
        if !put_delay.is_zero() {
            tokio::time::sleep(put_delay).await;
        }
        objects
            .put_opts(&path, payload, create_put())
            .await
            .map_err(|err| one_line(&err.to_string()))
    };
    match tokio::time::timeout(budget, put).await {
        Ok(Ok(_)) => LogWrite {
            url: Some(format!("/api/_load_error_log?file={}", meta.txn_id)),
            warning,
            error_log_ref: meta.txn_id.to_string(),
        },
        Ok(Err(message)) => failed(&message),
        Err(_) => failed("timeout"),
    }
}

fn failed(reason: &str) -> LogWrite {
    LogWrite {
        url: None,
        warning: Some(format!("error log not saved: {reason}")),
        error_log_ref: String::new(),
    }
}

fn create_put() -> PutOptions {
    PutOptions {
        mode: PutMode::Create,
        ..PutOptions::default()
    }
}

fn one_line(text: &str) -> String {
    let mut out = String::new();
    for ch in text.chars() {
        if out.len() >= 180 {
            break;
        }
        if ch == '\n' || ch == '\r' || ch == '\t' {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}

fn line_len(line: u64, reason: &str, raw: &[u8]) -> usize {
    decimal_digits(line)
        + 1
        + escape_field(reason.as_bytes()).len()
        + 1
        + escape_field(raw).len()
        + 1
}

fn decimal_digits(value: u64) -> usize {
    if value == 0 {
        1
    } else {
        value.ilog10() as usize + 1
    }
}

fn render(meta: &LogMeta, rows: &[Kept], filtered: u64, truncated: bool) -> Vec<u8> {
    let saved = rows.len() as u64;
    let mut out = header(meta, filtered, saved);
    for row in rows {
        out.push_str(&row.line.to_string());
        out.push('\t');
        out.push_str(&escape_field(row.reason.as_bytes()));
        out.push('\t');
        out.push_str(&escape_field(&row.raw));
        out.push('\n');
    }
    if truncated {
        out.push_str(&footer(saved, filtered));
    }
    out.into_bytes()
}

fn header(meta: &LogMeta, filtered: u64, saved: u64) -> String {
    format!(
        "# ferrolap-load-error-log v1\ttxn_id={}\tdb_id={}\ttable_id={}\tlabel={}\tformat={}\tfiltered={filtered}\tsaved={saved}\n",
        meta.txn_id,
        meta.db.0,
        meta.table.0,
        escape_field(meta.label.as_bytes()),
        meta.format,
    )
}

fn footer(saved: u64, filtered: u64) -> String {
    let text = format!("error log truncated: saved {saved} of {filtered} filtered rows");
    format!("# truncated: saved={saved} filtered={filtered} {FOOTER_LIMITS}; {text}\n")
}

/// 原因列、原文列与首行 label 的转义。
pub(crate) fn escape_field(input: &[u8]) -> String {
    #[cfg(test)]
    ESCAPE_INPUT_BYTES.with(|cell| {
        cell.set(cell.get().saturating_add(input.len() as u64));
    });
    let mut out = String::new();
    let mut index = 0;
    while index < input.len() {
        let byte = input[index];
        match byte {
            b'\\' => {
                out.push_str("\\\\");
                index += 1;
            }
            b'\t' => {
                out.push_str("\\t");
                index += 1;
            }
            b'\n' => {
                out.push_str("\\n");
                index += 1;
            }
            b'\r' => {
                out.push_str("\\r");
                index += 1;
            }
            0x00..=0x1F | 0x7F => {
                push_hex(&mut out, byte);
                index += 1;
            }
            0x20..=0x7E => {
                out.push(byte as char);
                index += 1;
            }
            _ => {
                let width = utf8_width(byte);
                if width > 1
                    && index + width <= input.len()
                    && std::str::from_utf8(&input[index..index + width]).is_ok()
                {
                    out.push_str(std::str::from_utf8(&input[index..index + width]).unwrap());
                    index += width;
                } else {
                    push_hex(&mut out, byte);
                    index += 1;
                }
            }
        }
    }
    out
}

fn push_hex(out: &mut String, byte: u8) {
    out.push_str(&format!("\\x{byte:02X}"));
}

fn utf8_width(byte: u8) -> usize {
    if byte < 0x80 {
        1
    } else if byte & 0xE0 == 0xC0 {
        2
    } else if byte & 0xF0 == 0xE0 {
        3
    } else if byte & 0xF8 == 0xF0 {
        4
    } else {
        1
    }
}

/// 超限行放进 `CsvRow` 之前截到明细前缀。未超限的行原样交还，不再复制。
pub(crate) fn retained_raw(mut raw: Vec<u8>, malformed: Option<&str>) -> Vec<u8> {
    if malformed == Some("row exceeds byte limit") && raw.len() > RAW_PREFIX {
        raw.truncate(RAW_PREFIX);
    }
    raw
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;

    fn detail(line: u64, reason: &str, raw: &str) -> FilteredDetail {
        FilteredDetail {
            line,
            reason: reason.to_owned(),
            raw: raw.as_bytes().to_vec(),
        }
    }

    #[test]
    fn escape_quotes_controls_and_invalid_utf8() {
        let raw = b"a\\\t\n\r\x01\x7f\xff";
        assert_eq!(escape_field(raw), "a\\\\\\t\\n\\r\\x01\\x7F\\xFF");
        let tabby = "列\t名\n".as_bytes();
        assert_eq!(escape_field(tabby), "列\\t名\\n");
    }

    #[test]
    fn caps_rows_and_marks_truncation_without_a_partial_line() {
        let mut log = ErrorLog::new();
        for line in 1..=1002 {
            log.record(detail(line, "column count mismatch (1 != 2)", "x"));
        }
        assert_eq!(log.filtered(), 1002);
        assert!(log.truncated);
        assert_eq!(log.rows.len(), MAX_SAVED_ROWS);
        let meta = LogMeta {
            txn_id: 9,
            db: DbId(1),
            table: TableId(7),
            label: "lab".to_owned(),
            format: "csv",
        };
        let encoded = log.encode(&meta);
        let text = std::str::from_utf8(&encoded.bytes).unwrap();
        assert!(text.starts_with(
            "# ferrolap-load-error-log v1\ttxn_id=9\tdb_id=1\ttable_id=7\tlabel=lab\tformat=csv\tfiltered=1002\tsaved=1000\n"
        ));
        assert!(text.contains("\n1\tcolumn count mismatch (1 != 2)\tx\n"));
        assert!(text.ends_with(
            "# truncated: saved=1000 filtered=1002 limits=rows:1000,bytes:67108864; error log truncated: saved 1000 of 1002 filtered rows\n"
        ));
        assert_eq!(
            encoded.warning.as_deref(),
            Some("error log truncated: saved 1000 of 1002 filtered rows")
        );
        assert!(encoded.bytes.len() <= MAX_LOG_BYTES);
    }

    #[test]
    fn oversize_reason_names_the_retained_prefix() {
        let mut log = ErrorLog::new();
        let mut raw = vec![b'a'; RAW_PREFIX + 10];
        raw.extend_from_slice("尾".as_bytes());
        log.record(FilteredDetail {
            line: 4,
            reason: "malformed row (row exceeds byte limit): aaaa".to_owned(),
            raw,
        });
        assert!(
            log.rows[0]
                .reason
                .ends_with(&format!("; retained {RAW_PREFIX} of > 1 MiB bytes"))
        );
        assert_eq!(log.rows[0].raw.len(), RAW_PREFIX);
        assert!(log.retained_bytes() >= RAW_PREFIX as u64);
        let held = log.retained_bytes();
        drop(log);
        let _ = held;
    }

    #[test]
    fn detail_bytes_do_not_reject_the_load() {
        let _accounted = import_detail_memory_bytes();
        assert!(!import_reject_for_memory(10, 1_000_000, 100));
        assert!(import_reject_for_memory(101, 0, 100));
        assert!(!import_reject_for_memory(100, 1, 100));
    }

    #[test]
    fn budget_is_the_minimum_of_remaining_time_and_thirty_seconds() {
        let now = Instant::now();
        assert_eq!(
            write_budget(now, now + Duration::from_secs(60)),
            Some(WRITE_LIMIT)
        );
        assert_eq!(
            write_budget(now, now + Duration::from_secs(5)),
            Some(Duration::from_secs(5))
        );
        assert_eq!(write_budget(now, now), None);
        assert_eq!(write_budget(now, now - Duration::from_secs(1)), None);
    }

    #[test]
    fn a_full_row_is_kept_not_only_the_preview() {
        let mut log = ErrorLog::new();
        let raw = "z".repeat(500);
        log.record(detail(2, "conversion failed for column 'id'", &raw));
        let meta = LogMeta {
            txn_id: 3,
            db: DbId(1),
            table: TableId(1),
            label: "a\tb".to_owned(),
            format: "json",
        };
        let text = String::from_utf8(log.encode(&meta).bytes.to_vec()).unwrap();
        assert!(text.contains("label=a\\tb"));
        assert!(text.contains(&format!("\n2\tconversion failed for column 'id'\t{raw}\n")));
        assert!(!text.contains("truncated"));
    }

    fn record_wide_rows(count: usize, width: usize) {
        let raw = vec![b'a'; width];
        let mut log = ErrorLog::new();
        log.set_meta(LogMeta {
            txn_id: 1,
            db: DbId(1),
            table: TableId(1),
            label: "wide".to_owned(),
            format: "csv",
        });
        for line in 1..=count {
            log.record(FilteredDetail {
                line: line as u64,
                reason: "column count mismatch (1 != 2)".to_owned(),
                raw: raw.clone(),
            });
        }
        assert_eq!(log.rows.len(), count.min(MAX_SAVED_ROWS));
    }

    fn escaped_input_bytes() -> u64 {
        ESCAPE_INPUT_BYTES.with(|cell| cell.get())
    }

    /// 每保存一行，`line_len` 转义原因和原文各一次，首行再转义 label 一次。
    /// 把已保存的行每次都重新转义时，1000 行相对 100 行大约是 100 倍而不是 10 倍。
    #[test]
    fn recording_wide_rows_escapes_each_field_once() {
        const WIDTH: usize = 32 * 1024;
        let reason = "column count mismatch (1 != 2)";
        let label = "wide";
        let per_row = (reason.len() + WIDTH + label.len()) as u64;
        ESCAPE_INPUT_BYTES.with(|cell| cell.set(0));
        record_wide_rows(100, WIDTH);
        let small = escaped_input_bytes();
        ESCAPE_INPUT_BYTES.with(|cell| cell.set(0));
        record_wide_rows(1_000, WIDTH);
        let large = escaped_input_bytes();
        assert_eq!(small, 100 * per_row, "100 rows escaped {small} bytes");
        assert_eq!(large, 1_000 * per_row, "1000 rows escaped {large} bytes");
        assert!(large <= small * 25, "100 rows {small}, 1000 rows {large}");
    }

    #[test]
    fn detail_bytes_count_the_escaped_line_not_the_raw_bytes() {
        let mut log = ErrorLog::new();
        log.set_meta(LogMeta {
            txn_id: 1,
            db: DbId(1),
            table: TableId(1),
            label: "lab".to_owned(),
            format: "csv",
        });
        let raw = vec![0x01u8; 32];
        let reason = "bad\tvalue";
        log.record(FilteredDetail {
            line: 3,
            reason: reason.to_owned(),
            raw: raw.clone(),
        });
        let expected = line_len(3, &log.rows[0].reason, &log.rows[0].raw) as u64;
        assert_eq!(log.retained_bytes(), expected);
        assert_eq!(log.body_len as u64, expected);
        let unescaped = reason.len() + raw.len();
        assert!(
            expected > unescaped as u64 * 2,
            "escaped {expected}, unescaped {unescaped}"
        );
    }

    #[test]
    fn accounted_length_matches_encoded_bytes_near_the_cap() {
        let meta = LogMeta {
            txn_id: 11,
            db: DbId(2),
            table: TableId(3),
            label: "near".to_owned(),
            format: "csv",
        };
        let reason = "column count mismatch (1 != 2)";
        let raw = vec![b'a'; 1_000_000];
        let mut log = ErrorLog::new();
        log.set_meta(LogMeta {
            txn_id: meta.txn_id,
            db: meta.db,
            table: meta.table,
            label: meta.label.clone(),
            format: meta.format,
        });
        loop {
            let before = log.rows.len();
            log.record(FilteredDetail {
                line: (before as u64) + 1,
                reason: reason.to_owned(),
                raw: raw.clone(),
            });
            if log.rows.len() == before {
                break;
            }
            assert!(
                log.rows.len() <= MAX_SAVED_ROWS,
                "filled the row cap before the byte cap"
            );
        }
        assert!(log.truncated);
        assert!(
            log.rows.len() > 60,
            "stopped at {} rows, not near 64 MiB",
            log.rows.len()
        );
        let saved = log.rows.len() as u64;
        let encoded = log.encode(&meta);
        let head = header(&meta, log.filtered(), saved);
        let foot = footer(saved, log.filtered());
        let bytes = encoded.bytes.as_ref();
        assert!(bytes.starts_with(head.as_bytes()));
        assert!(bytes.ends_with(foot.as_bytes()));
        let body = &bytes[head.len()..bytes.len() - foot.len()];
        assert_eq!(body.len(), log.body_len);
        assert_eq!(bytes.len(), head.len() + log.body_len + foot.len());
        assert!(bytes.len() <= MAX_LOG_BYTES);
        let gap = MAX_LOG_BYTES - bytes.len();
        let one_row = raw.len() + reason.len() + 64;
        assert!(
            gap < one_row,
            "gap {gap} is larger than one more row ({one_row})"
        );
        let warning = format!(
            "error log truncated: saved {saved} of {} filtered rows",
            log.filtered()
        );
        assert_eq!(encoded.warning.as_deref(), Some(warning.as_str()));
    }

    #[tokio::test]
    async fn encoded_bytes_stay_charged_until_put_returns() {
        let meta = LogMeta {
            txn_id: 42,
            db: DbId(1),
            table: TableId(7),
            label: "a\tb".to_owned(),
            format: "csv",
        };
        let mut log = ErrorLog::new();
        log.set_meta(LogMeta {
            txn_id: meta.txn_id,
            db: meta.db,
            table: meta.table,
            label: meta.label.clone(),
            format: meta.format,
        });
        log.record(detail(4, "bad\trow", "x\ny"));
        LAST_CHARGE_DELTA.with(|cell| cell.set(0));
        let store = ChargeProbe {
            inner: object_store::memory::InMemory::new(),
            during_put: AtomicU64::new(0),
        };
        let outcome = write_error_log(
            Some(&store),
            Instant::now() + Duration::from_secs(5),
            &meta,
            &mut log,
            Duration::ZERO,
            None,
        )
        .await;
        assert!(outcome.url.is_some(), "{outcome:?}");
        let path =
            object_store::path::Path::from(ferrolap_storage_api::load_error_log_path(meta.txn_id));
        let stored = store.inner.get(&path).await.unwrap().bytes().await.unwrap();
        let during = store.during_put.load(Ordering::SeqCst);
        assert_eq!(during, stored.len() as u64);
        assert!(during > "bad\trow".len() as u64 + "x\ny".len() as u64);
        let after = LAST_CHARGE_DELTA.with(|cell| cell.get());
        assert_eq!(after, stored.len() as u64);
    }
}

#[cfg(test)]
#[derive(Debug)]
struct ChargeProbe {
    inner: object_store::memory::InMemory,
    during_put: AtomicU64,
}

#[cfg(test)]
impl std::fmt::Display for ChargeProbe {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("charge probe")
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl ObjectStore for ChargeProbe {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.during_put
            .store(LAST_CHARGE_DELTA.with(|cell| cell.get()), Ordering::SeqCst);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}
