//! Full-table dump/restore for Raft snapshots (metadata.md §2.5).

use serde::{Deserialize, Serialize};

use redb::{Database, ReadableDatabase, ReadableTable, WriteTransaction};

use crate::kv_engine::{
    KV, RAFT_APPLIED_KEY, RAFT_MEMBERSHIP_KEY, RAFT_META, SYS, begin_write, put_raft_meta,
    redb_error,
};
use crate::leases::{BINDINGS, LEASES};
use ferrolap_catalog::{MetaError, MetaResult, Revision};

/// On-disk snapshot of every durable MetaStore table (plus Raft applied meta).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaSnapshotData {
    /// Snapshot encoding version.
    pub format_version: u32,
    /// `kv` rows: (key, revision, value).
    pub kv: Vec<(Vec<u8>, u64, Vec<u8>)>,
    /// `leases` rows: (id, expiry_ms, ttl_secs, ttl_nanos).
    pub leases: Vec<(u64, u64, u64, u32)>,
    /// `lease_bindings` rows: (key, lease_id).
    pub bindings: Vec<(Vec<u8>, u64)>,
    /// `sys` rows: (key, value).
    pub sys: Vec<(String, u64)>,
    /// Opaque `last_applied` blob, when present.
    pub raft_applied: Option<Vec<u8>>,
    /// Opaque `last_membership` blob, when present.
    pub raft_membership: Option<Vec<u8>>,
}

impl MetaSnapshotData {
    /// Current snapshot payload version.
    pub const FORMAT_VERSION: u32 = 1;
}

/// Export all durable tables from an open metadata database.
pub(crate) fn export_snapshot(db: &Database) -> MetaResult<MetaSnapshotData> {
    let txn = db.begin_read().map_err(redb_error)?;

    let mut kv_rows = Vec::new();
    {
        let kv = txn.open_table(KV).map_err(redb_error)?;
        for item in kv.iter().map_err(redb_error)? {
            let (k, v) = item.map_err(redb_error)?;
            let (rev, bytes) = v.value();
            kv_rows.push((k.value().to_vec(), rev, bytes.to_vec()));
        }
    }

    let mut lease_rows = Vec::new();
    {
        let leases = txn.open_table(LEASES).map_err(redb_error)?;
        for item in leases.iter().map_err(redb_error)? {
            let (id, rec) = item.map_err(redb_error)?;
            let (expiry, secs, nanos) = rec.value();
            lease_rows.push((id.value(), expiry, secs, nanos));
        }
    }

    let mut binding_rows = Vec::new();
    {
        let bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
        for item in bindings.iter().map_err(redb_error)? {
            let (k, v) = item.map_err(redb_error)?;
            binding_rows.push((k.value().to_vec(), v.value()));
        }
    }

    let mut sys_rows = Vec::new();
    {
        let sys = txn.open_table(SYS).map_err(redb_error)?;
        for item in sys.iter().map_err(redb_error)? {
            let (k, v) = item.map_err(redb_error)?;
            sys_rows.push((k.value().to_string(), v.value()));
        }
    }

    let (raft_applied, raft_membership) = {
        let table = txn.open_table(RAFT_META).map_err(redb_error)?;
        let applied = table
            .get(RAFT_APPLIED_KEY)
            .map_err(redb_error)?
            .map(|v| v.value().to_vec());
        let membership = table
            .get(RAFT_MEMBERSHIP_KEY)
            .map_err(redb_error)?
            .map(|v| v.value().to_vec());
        (applied, membership)
    };

    Ok(MetaSnapshotData {
        format_version: MetaSnapshotData::FORMAT_VERSION,
        kv: kv_rows,
        leases: lease_rows,
        bindings: binding_rows,
        sys: sys_rows,
        raft_applied,
        raft_membership,
    })
}

/// Replace every durable table with `data` inside one write transaction.
pub(crate) fn install_snapshot_txn(
    txn: &WriteTransaction,
    data: &MetaSnapshotData,
) -> MetaResult<Revision> {
    if data.format_version != MetaSnapshotData::FORMAT_VERSION {
        return Err(MetaError::Internal(format!(
            "unsupported meta snapshot format version {}",
            data.format_version
        )));
    }

    clear_table_kv(txn)?;
    clear_table_leases(txn)?;
    clear_table_bindings(txn)?;
    clear_table_sys(txn)?;
    clear_table_raft_meta(txn)?;

    {
        let mut kv = txn.open_table(KV).map_err(redb_error)?;
        for (key, rev, value) in &data.kv {
            kv.insert(key.as_slice(), (*rev, value.as_slice()))
                .map_err(redb_error)?;
        }
    }
    {
        let mut leases = txn.open_table(LEASES).map_err(redb_error)?;
        for (id, expiry, secs, nanos) in &data.leases {
            leases
                .insert(*id, (*expiry, *secs, *nanos))
                .map_err(redb_error)?;
        }
    }
    {
        let mut bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
        for (key, lease_id) in &data.bindings {
            bindings
                .insert(key.as_slice(), *lease_id)
                .map_err(redb_error)?;
        }
    }
    {
        let mut sys = txn.open_table(SYS).map_err(redb_error)?;
        for (key, value) in &data.sys {
            sys.insert(key.as_str(), *value).map_err(redb_error)?;
        }
    }
    match (&data.raft_applied, &data.raft_membership) {
        (Some(a), Some(m)) => put_raft_meta(txn, a, m)?,
        (None, None) => {}
        _ => {
            return Err(MetaError::Internal(
                "snapshot raft_meta incomplete (need both or neither)".into(),
            ));
        }
    }

    // Ensure format_version / revision exist even if sys dump omitted them.
    let mut sys = txn.open_table(SYS).map_err(redb_error)?;
    if sys.get("format_version").map_err(redb_error)?.is_none() {
        sys.insert("format_version", 1).map_err(redb_error)?;
    }
    let revision = sys
        .get("revision")
        .map_err(redb_error)?
        .map(|v| Revision(v.value()))
        .unwrap_or(Revision(0));
    if sys.get("revision").map_err(redb_error)?.is_none() {
        sys.insert("revision", revision.0).map_err(redb_error)?;
    }
    Ok(revision)
}

/// Open a write txn, install `data`, and commit.
pub(crate) fn install_snapshot(db: &Database, data: &MetaSnapshotData) -> MetaResult<Revision> {
    let txn = begin_write(db)?;
    let revision = install_snapshot_txn(&txn, data)?;
    txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
    Ok(revision)
}

fn clear_table_kv(txn: &WriteTransaction) -> MetaResult<()> {
    let mut table = txn.open_table(KV).map_err(redb_error)?;
    let keys: Vec<Vec<u8>> = table
        .iter()
        .map_err(redb_error)?
        .map(|item| {
            let (k, _) = item.map_err(redb_error)?;
            Ok(k.value().to_vec())
        })
        .collect::<MetaResult<_>>()?;
    for key in keys {
        table.remove(key.as_slice()).map_err(redb_error)?;
    }
    Ok(())
}

fn clear_table_leases(txn: &WriteTransaction) -> MetaResult<()> {
    let mut table = txn.open_table(LEASES).map_err(redb_error)?;
    let ids: Vec<u64> = table
        .iter()
        .map_err(redb_error)?
        .map(|item| {
            let (k, _) = item.map_err(redb_error)?;
            Ok(k.value())
        })
        .collect::<MetaResult<_>>()?;
    for id in ids {
        table.remove(id).map_err(redb_error)?;
    }
    Ok(())
}

fn clear_table_bindings(txn: &WriteTransaction) -> MetaResult<()> {
    let mut table = txn.open_table(BINDINGS).map_err(redb_error)?;
    let keys: Vec<Vec<u8>> = table
        .iter()
        .map_err(redb_error)?
        .map(|item| {
            let (k, _) = item.map_err(redb_error)?;
            Ok(k.value().to_vec())
        })
        .collect::<MetaResult<_>>()?;
    for key in keys {
        table.remove(key.as_slice()).map_err(redb_error)?;
    }
    Ok(())
}

fn clear_table_sys(txn: &WriteTransaction) -> MetaResult<()> {
    let mut table = txn.open_table(SYS).map_err(redb_error)?;
    let keys: Vec<String> = table
        .iter()
        .map_err(redb_error)?
        .map(|item| {
            let (k, _) = item.map_err(redb_error)?;
            Ok(k.value().to_string())
        })
        .collect::<MetaResult<_>>()?;
    for key in keys {
        table.remove(key.as_str()).map_err(redb_error)?;
    }
    Ok(())
}

fn clear_table_raft_meta(txn: &WriteTransaction) -> MetaResult<()> {
    let mut table = txn.open_table(RAFT_META).map_err(redb_error)?;
    let keys: Vec<String> = table
        .iter()
        .map_err(redb_error)?
        .map(|item| {
            let (k, _) = item.map_err(redb_error)?;
            Ok(k.value().to_string())
        })
        .collect::<MetaResult<_>>()?;
    for key in keys {
        table.remove(key.as_str()).map_err(redb_error)?;
    }
    Ok(())
}
