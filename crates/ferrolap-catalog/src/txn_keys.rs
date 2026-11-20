use ferrolap_common::{DbId, Error, Result, TxnId};

use crate::MetaKey;

pub(crate) const TXN_PREFIX: &[u8] = b"x/txn/";
pub(crate) const RUN_PREFIX: &[u8] = b"x/run/";
pub(crate) const EXP_PREFIX: &[u8] = b"x/exp/";

fn key(prefix: &[u8], id: u64, suffix: Option<&[u8]>) -> MetaKey {
    let mut raw = prefix.to_vec();
    raw.extend_from_slice(&id.to_be_bytes());
    if let Some(suffix) = suffix {
        raw.push(b'/');
        raw.extend_from_slice(suffix);
    }
    MetaKey::new(raw)
}

pub(crate) fn txn_key(txn: TxnId) -> MetaKey {
    key(TXN_PREFIX, txn.0, None)
}

pub(crate) fn label_key(db: DbId, label: &str) -> MetaKey {
    key(b"x/lbl/", db.0, Some(label.as_bytes()))
}

pub(crate) fn run_key(start_ms: u64, txn: TxnId) -> MetaKey {
    key(RUN_PREFIX, start_ms, Some(&txn.0.to_be_bytes()))
}

pub(crate) fn exp_key(expire_ms: u64, txn: TxnId) -> MetaKey {
    key(EXP_PREFIX, expire_ms, Some(&txn.0.to_be_bytes()))
}

pub(crate) fn indexed_txn(key: &MetaKey, prefix: &[u8]) -> Result<TxnId> {
    match key.as_slice().strip_prefix(prefix) {
        Some([_, _, _, _, _, _, _, _, b'/', id @ ..]) if id.len() == 8 => {
            Ok(TxnId(u64::from_be_bytes(id.try_into().expect("8 bytes"))))
        }
        _ => Err(Error::internal("invalid transaction index key")),
    }
}
