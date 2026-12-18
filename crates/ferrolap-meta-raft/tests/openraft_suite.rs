//! openraft::testing::log::Suite against redb log store + state machine.

use std::path::PathBuf;

use ferrolap_meta_raft::RedbLogStore;
use ferrolap_meta_raft::RedbRaftStateMachine;
use ferrolap_meta_raft::TypeConfig;
use openraft::ErrorSubject;
use openraft::ErrorVerb;
use openraft::StorageError;
use openraft::testing::log::StoreBuilder;
use openraft::testing::log::Suite;
use openraft::type_config::TypeConfigExt;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "ferrolap-raft-suite-{}-{}",
            prefix,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &PathBuf {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn io_to_store(err: std::io::Error) -> StorageError<TypeConfig> {
    StorageError::from_io_error(ErrorSubject::Store, ErrorVerb::Write, err)
}

struct RedbStoreBuilder;

impl StoreBuilder<TypeConfig, RedbLogStore, RedbRaftStateMachine, TempDir> for RedbStoreBuilder {
    async fn build(
        &self,
    ) -> Result<(TempDir, RedbLogStore, RedbRaftStateMachine), StorageError<TypeConfig>> {
        let dir = TempDir::new("store");
        let log = RedbLogStore::open(dir.path().join("log.redb")).map_err(io_to_store)?;
        let sm = RedbRaftStateMachine::open(dir.path().join("kv.redb")).map_err(io_to_store)?;
        Ok((dir, log, sm))
    }
}

#[test]
fn redb_log_store_passes_openraft_suite() {
    TypeConfig::run(async {
        Suite::test_all(RedbStoreBuilder)
            .await
            .expect("openraft log suite");
    });
}
