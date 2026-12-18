//! Persistent redb-backed Raft log storage (openraft 0.10).

use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

use openraft::OptionalSend;
use openraft::alias::EntryOf;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::LogState;
use openraft::storage::RaftLogReader;
use openraft::storage::RaftLogStorage;
use redb::Database;
use redb::ReadableDatabase;
use redb::ReadableTable;
use redb::TableDefinition;
use serde::Deserialize;
use serde::Serialize;

use crate::type_config::TypeConfig;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");
const LOGS: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_logs");
const KEY_VOTE: &str = "vote";
const KEY_COMMITTED: &str = "committed";
const KEY_LAST_PURGED: &str = "last_purged";

/// redb-backed Raft log store.
#[derive(Clone, Debug)]
pub struct RedbLogStore {
    db: Arc<Database>,
}

impl RedbLogStore {
    /// Open or create a log store database file.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let db = Database::create(path).map_err(io_err)?;
        let store = Self { db: Arc::new(db) };
        store.init_tables()?;
        Ok(store)
    }

    fn init_tables(&self) -> io::Result<()> {
        let txn = Database::begin_write(self.db.as_ref()).map_err(io_err)?;
        {
            let _ = txn.open_table(META).map_err(io_err)?;
            let _ = txn.open_table(LOGS).map_err(io_err)?;
        }
        txn.commit().map_err(io_err)?;
        Ok(())
    }

    fn put_meta<T: Serialize>(&self, key: &str, value: &T) -> io::Result<()> {
        let bytes = serde_json::to_vec(value).map_err(ser_err)?;
        let txn = Database::begin_write(self.db.as_ref()).map_err(io_err)?;
        {
            let mut table = txn.open_table(META).map_err(io_err)?;
            table.insert(key, bytes.as_slice()).map_err(io_err)?;
        }
        txn.commit().map_err(io_err)?;
        Ok(())
    }

    fn get_meta<T: for<'de> Deserialize<'de>>(&self, key: &str) -> io::Result<Option<T>> {
        let txn = Database::begin_read(self.db.as_ref()).map_err(io_err)?;
        let table = txn.open_table(META).map_err(io_err)?;
        match table.get(key).map_err(io_err)? {
            None => Ok(None),
            Some(v) => Ok(Some(serde_json::from_slice(v.value()).map_err(ser_err)?)),
        }
    }

    fn delete_meta(&self, key: &str) -> io::Result<()> {
        let txn = Database::begin_write(self.db.as_ref()).map_err(io_err)?;
        {
            let mut table = txn.open_table(META).map_err(io_err)?;
            let _ = table.remove(key).map_err(io_err)?;
        }
        txn.commit().map_err(io_err)?;
        Ok(())
    }
}

fn io_err(err: impl std::fmt::Display) -> io::Error {
    io::Error::other(err.to_string())
}

fn ser_err(err: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err.to_string())
}

impl RaftLogReader<TypeConfig> for RedbLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let txn = Database::begin_read(self.db.as_ref()).map_err(io_err)?;
        let table = txn.open_table(LOGS).map_err(io_err)?;
        let mut out = Vec::new();
        for item in table.range(range).map_err(io_err)? {
            let (_k, v) = item.map_err(io_err)?;
            let ent: EntryOf<TypeConfig> = serde_json::from_slice(v.value()).map_err(ser_err)?;
            out.push(ent);
        }
        Ok(out)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        self.get_meta(KEY_VOTE)
    }
}

impl RaftLogStorage<TypeConfig> for RedbLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let last_purged: Option<LogIdOf<TypeConfig>> = self.get_meta(KEY_LAST_PURGED)?;
        let txn = Database::begin_read(self.db.as_ref()).map_err(io_err)?;
        let table = txn.open_table(LOGS).map_err(io_err)?;
        let last = match table.last().map_err(io_err)? {
            None => last_purged,
            Some((_k, v)) => {
                let ent: EntryOf<TypeConfig> =
                    serde_json::from_slice(v.value()).map_err(ser_err)?;
                Some(ent.log_id())
            }
        };
        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        self.put_meta(KEY_VOTE, vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        match committed {
            Some(id) => self.put_meta(KEY_COMMITTED, &id),
            None => self.delete_meta(KEY_COMMITTED),
        }
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        self.get_meta(KEY_COMMITTED)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
    {
        let txn = Database::begin_write(self.db.as_ref()).map_err(io_err)?;
        {
            let mut table = txn.open_table(LOGS).map_err(io_err)?;
            for entry in entries {
                let bytes = serde_json::to_vec(&entry).map_err(ser_err)?;
                table
                    .insert(entry.index(), bytes.as_slice())
                    .map_err(io_err)?;
            }
        }
        txn.commit().map_err(io_err)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let start = match last_log_id {
            Some(id) => id.index() + 1,
            None => 0,
        };
        let txn = Database::begin_write(self.db.as_ref()).map_err(io_err)?;
        {
            let mut table = txn.open_table(LOGS).map_err(io_err)?;
            let keys: Vec<u64> = table
                .range(start..)
                .map_err(io_err)?
                .map(|r| r.map(|(k, _)| k.value()).map_err(io_err))
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                let _ = table.remove(key).map_err(io_err)?;
            }
        }
        txn.commit().map_err(io_err)?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        self.put_meta(KEY_LAST_PURGED, &log_id)?;
        let txn = Database::begin_write(self.db.as_ref()).map_err(io_err)?;
        {
            let mut table = txn.open_table(LOGS).map_err(io_err)?;
            let keys: Vec<u64> = table
                .range(..=log_id.index())
                .map_err(io_err)?
                .map(|r| r.map(|(k, _)| k.value()).map_err(io_err))
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                let _ = table.remove(key).map_err(io_err)?;
            }
        }
        txn.commit().map_err(io_err)?;
        Ok(())
    }
}
