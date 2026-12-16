use std::sync::Arc;

use async_trait::async_trait;
use object_store::ObjectStore;

use ferrolap_catalog::{KeysType, Orientation, TableMeta};
use ferrolap_common::Result;

use crate::{EngineKind, FormatCaps, PredicateOps, TableFormat, TableHandle, TableHead};

/// Routes [`TableFormat`] calls by [`TableMeta::orientation`].
///
/// Column tables use `column`; row tables use `row`. Hybrid metadata stays on
/// `column` for create and open until phase 2; queries reject it. Capabilities
/// advertise the union of both engines.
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
            // S1-AB：行存只承载 PRIMARY KEY / UNIQUE KEY 表。显式
            // `orientation=row` 的 Duplicate 等其余键模型仍由列存打开，
            // 保持接入行存前的行为（建表照常写入 catalog，写入与查询由
            // 既有门禁返回 Unsupported）。
            Orientation::Row if !row_supported(table) => Ok(self.column.as_ref()),
            Orientation::Row => Ok(self.row.as_ref()),
            // hybrid 元数据仍由列存承载：打开交给列存，避免 Manifest 合并等
            // 后台维护打开 hybrid 表时报错；查询层仍按既有门禁拒绝 hybrid。
            Orientation::Hybrid => Ok(self.column.as_ref()),
        }
    }

    fn select_create(&self, table: &TableMeta) -> Result<&dyn TableFormat> {
        // CREATE still records hybrid metadata; open / write / query reject it.
        match table.orientation {
            Orientation::Column | Orientation::Hybrid => Ok(self.column.as_ref()),
            Orientation::Row if !row_supported(table) => Ok(self.column.as_ref()),
            Orientation::Row => Ok(self.row.as_ref()),
        }
    }
}

/// 行存是否承载该键模型：仅 PRIMARY KEY / UNIQUE KEY。
fn row_supported(table: &TableMeta) -> bool {
    matches!(
        table.keys_type,
        KeysType::PrimaryKeys | KeysType::UniqueKeys
    )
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ferrolap_common::{DbId, TableId};
    use object_store::memory::InMemory;

    use super::*;
    use crate::EngineKind;

    /// 记录被调用次数的桩格式；`kind` 区分列存与行存。
    struct StubFormat {
        kind: EngineKind,
        opens: AtomicUsize,
        creates: AtomicUsize,
    }

    impl StubFormat {
        fn new(kind: EngineKind) -> Arc<Self> {
            Arc::new(Self {
                kind,
                opens: AtomicUsize::new(0),
                creates: AtomicUsize::new(0),
            })
        }
    }

    #[async_trait]
    impl TableFormat for StubFormat {
        fn kind(&self) -> EngineKind {
            self.kind
        }

        fn capabilities(&self) -> FormatCaps {
            FormatCaps {
                key_models: &[KeysType::DupKeys],
                predicate_ops: PredicateOps::mvp(),
                point_lookup: false,
                deletion_vector: false,
            }
        }

        fn open(
            &self,
            _table: &TableMeta,
            _store: Arc<dyn ObjectStore>,
        ) -> Result<Arc<dyn TableHandle>> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            Err(ferrolap_common::Error::unsupported("stub"))
        }

        async fn create(
            &self,
            _table: &TableMeta,
            _store: Arc<dyn ObjectStore>,
        ) -> Result<TableHead> {
            self.creates.fetch_add(1, Ordering::SeqCst);
            Err(ferrolap_common::Error::unsupported("stub"))
        }
    }

    fn table(keys: KeysType, orientation: Orientation) -> TableMeta {
        TableMeta {
            keys_type: keys,
            orientation,
            ..TableMeta::duplicate_column(TableId(1), DbId(1), "t", Vec::new())
        }
    }

    /// 返回 (列存调用次数, 行存调用次数)。
    async fn route(keys: KeysType, orientation: Orientation, create: bool) -> (usize, usize) {
        let column = StubFormat::new(EngineKind::Column);
        let row = StubFormat::new(EngineKind::Row);
        let multi = MultiFormat::new(column.clone(), row.clone());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta = table(keys, orientation);
        if create {
            let _ = multi.create(&meta, store).await;
            (
                column.creates.load(Ordering::SeqCst),
                row.creates.load(Ordering::SeqCst),
            )
        } else {
            let _ = multi.open(&meta, store);
            (
                column.opens.load(Ordering::SeqCst),
                row.opens.load(Ordering::SeqCst),
            )
        }
    }

    #[tokio::test]
    async fn open_and_create_route_by_orientation_and_key_model() {
        for create in [false, true] {
            // hybrid 元数据由列存承载：建表与打开都交给列存。
            assert_eq!(
                route(KeysType::PrimaryKeys, Orientation::Hybrid, create).await,
                (1, 0)
            );
            assert_eq!(
                route(KeysType::DupKeys, Orientation::Hybrid, create).await,
                (1, 0)
            );
            assert_eq!(
                route(KeysType::DupKeys, Orientation::Column, create).await,
                (1, 0)
            );
            // 显式 orientation=row 的 Duplicate 表仍由列存承载。
            assert_eq!(
                route(KeysType::DupKeys, Orientation::Row, create).await,
                (1, 0)
            );
            assert_eq!(
                route(KeysType::PrimaryKeys, Orientation::Row, create).await,
                (0, 1)
            );
            assert_eq!(
                route(KeysType::UniqueKeys, Orientation::Row, create).await,
                (0, 1)
            );
        }
    }
}
