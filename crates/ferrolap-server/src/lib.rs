//! Process assembly.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.1 and §9 (M0).
//! `ferrolapd` reads config, refuses a few illegal startups, builds protocol
//! frontends as trait objects, prints its version, and exits. It does not
//! listen. PostgreSQL is not a crate; `[postgres] enabled = true` is a startup
//! error.

#![deny(missing_docs)]

use std::path::Path;
use std::sync::Arc;

use ferrolap_common::{Config, Result};
use ferrolap_protocol::ProtocolFrontend;
use ferrolap_protocol_mysql::MysqlFrontend;
use ferrolap_session::Engine;

/// Assemble the process scaffold and validate a configuration file if supplied.
pub fn run_with(config: Option<&Path>) -> Result<Arc<Engine>> {
    let engine = Arc::new(Engine::open());
    match config {
        None => {
            println!("ferrolapd {}", env!("CARGO_PKG_VERSION"));
            Ok(engine)
        }
        Some(path) => {
            let loaded = Config::load_path(path)?;
            let listen = loaded.validate()?;
            let frontends = build_frontends(&loaded, Arc::clone(&engine));
            let names = frontends
                .iter()
                .map(|frontend| frontend.name())
                .collect::<Vec<_>>()
                .join(", ");
            println!("ferrolapd {}", env!("CARGO_PKG_VERSION"));
            println!("config ok ({names}); listen {listen}");
            Ok(engine)
        }
    }
}

/// Validate the configuration and construct its enabled protocol frontends.
pub fn assemble_frontends(
    config: &Config,
    engine: Arc<Engine>,
) -> Result<Vec<Box<dyn ProtocolFrontend>>> {
    config.validate()?;
    Ok(build_frontends(config, engine))
}

fn build_frontends(config: &Config, engine: Arc<Engine>) -> Vec<Box<dyn ProtocolFrontend>> {
    let _ = engine.executor_name();
    let mut frontends: Vec<Box<dyn ProtocolFrontend>> = Vec::new();
    if config.mysql.enabled {
        frontends.push(Box::new(MysqlFrontend::new()));
    }
    frontends
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ferrolap_catalog::{BeginTxn, KeysType, Orientation, TableMeta, TxnKind};
    use ferrolap_common::{ColumnId, Config, DbId, ErrorKind, TableId};
    use ferrolap_protocol_mysql::map_error_kind;
    use ferrolap_storage_api::ensure_phase0_write;

    #[test]
    fn unimplemented_pk_write_maps_to_mysql_1235() {
        let table = TableMeta {
            id: TableId(1),
            db_id: DbId(8),
            name: "t".to_owned(),
            schema_version: 0,
            keys_type: KeysType::DupKeys,
            primary_key: vec![ColumnId(1)],
            orientation: Orientation::Column,
            clustering_key: Vec::new(),
            columns: Vec::new(),
        };
        let err = ensure_phase0_write(&table).unwrap_err();
        let mapped = map_error_kind(err.kind());
        assert_eq!(mapped.errno, 1235);
        assert_eq!(mapped.sqlstate, "42000");
        assert_ne!(mapped.errno, 1062);
        assert_ne!(
            err.kind(),
            &ErrorKind::AlreadyExists(ferrolap_common::AlreadyExistsTarget::UniqueKey)
        );
    }

    #[test]
    fn invalid_argument_maps_to_mysql_1210_hy000() {
        let mut config = Config::default();
        config.server.listen_host = "localhost".to_owned();
        let err = config.validate().unwrap_err();
        let mapped = map_error_kind(err.kind());
        assert_eq!(mapped.errno, 1210);
        assert_eq!(mapped.sqlstate, "HY000");
    }

    #[test]
    fn empty_transaction_label_maps_to_mysql_1210_hy000() {
        let req = BeginTxn {
            db: DbId(1),
            tables: vec![TableId(1)],
            kind: TxnKind::Insert,
            label: Some(String::new()),
            timeout: Duration::from_secs(1),
            ext: Default::default(),
        };
        let err = req.validate().unwrap_err();
        let mapped = map_error_kind(err.kind());
        assert_eq!(mapped.errno, 1210);
        assert_eq!(mapped.sqlstate, "HY000");
    }
}
