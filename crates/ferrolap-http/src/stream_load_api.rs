//! HTTP-facing Stream Load result.
//!
//! Decoding stays in `ferrolap_load::execute_stream_load`. This module only
//! classifies that result. Transaction begin, `classify_conflict`, and the
//! final ext hooks stay in ferrolap-load.

use ferrolap_catalog::TableMeta;
use ferrolap_common::{AlreadyExistsTarget, Error, ErrorKind, TxnId, TxnState};
use ferrolap_load::execute_stream_load;

/// Terminal result of one Stream Load call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamLoadFinish {
    /// `execute_stream_load` succeeded. Phase 0 does not return this.
    Success,
    /// Failure that is not a label conflict.
    Failed(Error),
    /// begin found the label taken and returned `existing_state`.
    LabelBegin {
        /// Transaction that owns the label.
        existing_txn: TxnId,
        /// State returned by begin.
        existing_state: TxnState,
        /// Diagnostic message.
        message: String,
    },
    /// Submit-time `LabelTaken`. The conflict carries no transaction state.
    ///
    /// `execute_stream_load` on this base never returns it. The HTTP mapper
    /// still accepts it so a later ingest result can omit `ExistingJobStatus`.
    #[allow(dead_code)]
    LabelSubmit {
        /// Diagnostic message without an invented state.
        message: String,
    },
}

/// Run `execute_stream_load` and classify a begin-time label error.
pub fn finish_stream_load(table: &TableMeta) -> StreamLoadFinish {
    match execute_stream_load(table) {
        Ok(()) => StreamLoadFinish::Success,
        Err(error) => classify_stream_load_error(error),
    }
}

/// `AlreadyExists(Label)` is the begin path. Other errors stay failures.
///
/// Submit-time `LabelTaken` is not this error: it has no `existing_state`,
/// and is represented by [`StreamLoadFinish::LabelSubmit`].
pub fn classify_stream_load_error(error: Error) -> StreamLoadFinish {
    match error.kind() {
        ErrorKind::AlreadyExists(AlreadyExistsTarget::Label {
            existing_txn,
            existing_state,
            ..
        }) => StreamLoadFinish::LabelBegin {
            existing_txn: *existing_txn,
            existing_state: *existing_state,
            message: error.message().to_owned(),
        },
        _ => StreamLoadFinish::Failed(error),
    }
}

/// Sync entry used by the HTTP adapter.
pub trait StreamLoadApi: Send + Sync {
    /// Finish a load against the current implementation.
    fn finish(&self, table: &TableMeta) -> StreamLoadFinish;
}

/// Phase 0 load: key-model check, then unsupported.
#[derive(Clone, Copy, Debug, Default)]
pub struct Phase0StreamLoad;

impl StreamLoadApi for Phase0StreamLoad {
    fn finish(&self, table: &TableMeta) -> StreamLoadFinish {
        finish_stream_load(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::{KeysType, Orientation, TableMeta};
    use ferrolap_common::{DbId, TableId};

    fn table(keys: KeysType) -> TableMeta {
        let mut table = TableMeta::duplicate_column(TableId(1), DbId(1), "t", Vec::new());
        table.keys_type = keys;
        if keys == KeysType::PrimaryKeys {
            table.orientation = Orientation::Row;
        }
        table
    }

    #[test]
    fn phase0_duplicate_is_unsupported_not_a_label_conflict() {
        match finish_stream_load(&table(KeysType::DupKeys)) {
            StreamLoadFinish::Failed(error) => {
                assert_eq!(error.kind(), &ErrorKind::Unsupported);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn label_error_is_begin_and_keeps_state() {
        let error = Error::label_already_exists(DbId(1), "L", TxnId(9), TxnState::Visible);
        match classify_stream_load_error(error) {
            StreamLoadFinish::LabelBegin {
                existing_txn,
                existing_state,
                ..
            } => {
                assert_eq!(existing_txn, TxnId(9));
                assert_eq!(existing_state, TxnState::Visible);
            }
            other => panic!("{other:?}"),
        }
    }
}
