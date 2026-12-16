//! Verify AppendEntries byte-chunking at 4 MiB with PartialSuccess continuation.

use ferrolap_meta_raft::APPEND_CHUNK_BYTES;
use ferrolap_meta_raft::MAX_DECODING_MESSAGE_SIZE;
use ferrolap_meta_raft::MetaOpWire;
use ferrolap_meta_raft::RaftCommand;
use ferrolap_meta_raft::TypeConfig;
use ferrolap_meta_raft::truncate_append_entries_to_budget;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::Vote;
use openraft::alias::EntryOf;
use openraft::entry::RaftEntry;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::raft::AppendEntriesRequest;
use openraft::vote::RaftLeaderId;

fn fat_entry(index: u64, pad: usize) -> EntryOf<TypeConfig> {
    let log_id = LogId::new(LeaderId::new(1, 1), index);
    let cmd = RaftCommand::WriteBatch {
        ops: vec![MetaOpWire::Put {
            key: format!("k{index}").into_bytes(),
            value: vec![b'x'; pad],
        }],
    };
    RaftEntry::new(log_id, EntryPayload::Normal(cmd))
}

#[test]
fn append_entries_splits_at_4_mib_and_reports_partial_success_log_id() {
    assert_eq!(APPEND_CHUNK_BYTES, 4 * 1024 * 1024);
    assert_eq!(MAX_DECODING_MESSAGE_SIZE, 8 * 1024 * 1024);
    const {
        assert!(MAX_DECODING_MESSAGE_SIZE > APPEND_CHUNK_BYTES);
    };

    let pad = (3 * 1024 * 1024) / 2;
    let entries: Vec<_> = (1..=3).map(|i| fat_entry(i, pad)).collect();
    let total: usize = entries
        .iter()
        .map(|e| serde_json::to_vec(e).unwrap().len())
        .sum();
    assert!(total > APPEND_CHUNK_BYTES, "fixture must exceed 4 MiB");

    let rpc = AppendEntriesRequest {
        vote: Vote::new(1, 1),
        prev_log_id: None,
        leader_commit: None,
        entries,
    };
    let (sent, last, truncated) = truncate_append_entries_to_budget(rpc, APPEND_CHUNK_BYTES);
    assert!(truncated);
    assert!(!sent.entries.is_empty());
    assert!(sent.entries.len() < 3);
    let last = last.expect("partial success log id");
    assert_eq!(last, sent.entries.last().unwrap().log_id());
    assert!(last.index() >= 1 && last.index() < 3);
}
