//! Byte-budget splitting for AppendEntries (metadata.md §2.9).
//!
//! openraft 0.10.2 expresses historical `PartialSuccess(log_id)` as
//! `AppendResult::Ok(Some(last_sent_log_id))` when only a prefix is sent.

use openraft::alias::LogIdOf;
use openraft::entry::RaftEntry;
use openraft::raft::AppendEntriesRequest;

use crate::type_config::TypeConfig;

/// Initial AppendEntries send budget (4 MiB).
pub const APPEND_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Receiver decoding limit (8 MiB).
pub const MAX_DECODING_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

fn estimate_entry_bytes(entry: &<TypeConfig as openraft::RaftTypeConfig>::Entry) -> usize {
    serde_json::to_vec(entry).map(|v| v.len()).unwrap_or(64)
}

/// Truncate `rpc.entries` so the kept prefix fits in `budget` bytes.
///
/// Returns `(rpc, last_sent_log_id, truncated)`.
pub fn truncate_append_entries_to_budget(
    mut rpc: AppendEntriesRequest<TypeConfig>,
    budget: usize,
) -> (
    AppendEntriesRequest<TypeConfig>,
    Option<LogIdOf<TypeConfig>>,
    bool,
) {
    if rpc.entries.is_empty() {
        let prev = rpc.prev_log_id;
        return (rpc, prev, false);
    }

    let mut used = 256usize;
    let mut keep = 0usize;
    for (idx, entry) in rpc.entries.iter().enumerate() {
        let sz = estimate_entry_bytes(entry).saturating_add(16);
        if keep > 0 && used.saturating_add(sz) > budget {
            break;
        }
        used = used.saturating_add(sz);
        keep = idx + 1;
        if keep == 1 && used > budget {
            break;
        }
    }
    if keep == 0 {
        keep = 1;
    }

    let truncated = keep < rpc.entries.len();
    rpc.entries.truncate(keep);
    let last_sent = rpc.entries.last().map(|e| e.log_id());
    (rpc, last_sent, truncated)
}
