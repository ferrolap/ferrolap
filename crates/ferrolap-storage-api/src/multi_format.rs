use std::sync::Arc;

use async_trait::async_trait;
use object_store::ObjectStore;

use ferrolap_catalog::{KeysType, Orientation, TableMeta};
use ferrolap_common::{Error, Result};

use crate::{EngineKind, FormatCaps, PredicateOps, TableFormat, TableHandle, TableHead};

/// Routes [`TableFormat`] calls by [`TableMeta::orientation`].
///
/// Column tables use `column`; row tables use `row`. Hybrid stays unsupported
/// until phase 2. Capabilities advertise the union of both engines.
pub struct MultiFormat {
    column: Arc<dyn TableFormat>,
    row: Arc<dyn TableFormat>,
}

impl MultiFormat {
    /// Builds a router over the column and row formats already registered for
    /// this process.
    pub fn new(column: Arc<dyn TableFormat>, row: Arc<dyn TableFormat>) -> Self {
        Self { column, row }
    }

    fn select_open(&self, table: &TableMeta) -> Result<&dyn TableFormat> {
        match table.orientation {
            Orientation::Column => Ok(self.column.as_ref()),
            Orientation::Row => Ok(self.row.as_ref()),
            Orientation::Hybrid => Err(Error::unsupported(
                "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly",
            )),
        }
    }

    fn select_create(&self, table: &TableMeta) -> Result<&dyn TableFormat> {
        // CREATE still records hybrid metadata; open / write / query reject it.
        match table.orientation {
            Orientation::Column => Ok(self.column.as_ref()),
            Orientation::Row | Orientation::Hybrid => Ok(self.row.as_ref()),
        }
    }
}

#[async_trait]
impl TableFormat for MultiFormat {
    fn kind(&self) -> EngineKind {
        EngineKind::Column
    }

    fn capabilities(&self) -> FormatCaps {
        FormatCaps {
            key_models: &[
                KeysType::DupKeys,
                KeysType::PrimaryKeys,
                KeysType::UniqueKeys,
            ],
            predicate_ops: PredicateOps::mvp(),
            point_lookup: true,
            deletion_vector: false,
        }
    }

    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>> {
        self.select_open(table)?.open(table, store)
    }

    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead> {
        self.select_create(table)?.create(table, store).await
    }
}
