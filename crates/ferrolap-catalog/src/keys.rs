use bytes::Bytes;

use ferrolap_common::{DbId, ExternalCatalogId, TableId};

use crate::MetaKey;

/// t/head/{table_id} with the id as 8 big-endian bytes (docs/design/metadata.md §1.8).
pub fn table_head_key(table: TableId) -> MetaKey {
    let mut raw = b"t/head/".to_vec();
    raw.extend_from_slice(&table.0.to_be_bytes());
    MetaKey(Bytes::from(raw))
}

/// Database metadata key c/db/{db_id}, using an 8-byte big-endian ID.
pub fn database_key(db: DbId) -> MetaKey {
    catalog_key(b"c/db/", &db.0.to_be_bytes())
}

/// Database name index key c/dbn/{name}, using the original UTF-8 name.
pub fn database_name_key(name: &str) -> MetaKey {
    catalog_key(b"c/dbn/", name.as_bytes())
}

/// Table metadata key c/tb/{table_id}, using an 8-byte big-endian ID.
pub fn table_key(table: TableId) -> MetaKey {
    catalog_key(b"c/tb/", &table.0.to_be_bytes())
}

/// Table name index key c/tbn/{db_id}/{name}, using a big-endian database ID and UTF-8 name.
pub fn table_name_key(db: DbId, name: &str) -> MetaKey {
    let mut key = b"c/tbn/".to_vec();
    key.extend_from_slice(&db.0.to_be_bytes());
    key.push(b'/');
    key.extend_from_slice(name.as_bytes());
    MetaKey::new(key)
}

/// Historical schema key c/sch/{table_id}/{schema_version}.
///
/// Both IDs are 8-byte big-endian (docs/design/metadata.md §1.8).
pub fn schema_history_key(table: TableId, schema_version: u32) -> MetaKey {
    let mut key = b"c/sch/".to_vec();
    key.extend_from_slice(&table.0.to_be_bytes());
    key.push(b'/');
    key.extend_from_slice(&(schema_version as u64).to_be_bytes());
    MetaKey::new(key)
}

/// Table drop marker key g/drop/{table_id}, using an 8-byte big-endian ID.
pub fn drop_table_key(table: TableId) -> MetaKey {
    catalog_key(b"g/drop/", &table.0.to_be_bytes())
}

/// Orphan table tombstone key g/orphan/{table_id}, using an 8-byte big-endian ID.
pub fn orphan_table_key(table: TableId) -> MetaKey {
    catalog_key(b"g/orphan/", &table.0.to_be_bytes())
}

/// Reserved orphan database tombstone key g/orphandb/{db_id}, using an 8-byte big-endian ID.
pub fn orphan_database_key(db: DbId) -> MetaKey {
    catalog_key(b"g/orphandb/", &db.0.to_be_bytes())
}

/// External catalog metadata key c/ecat/{id}, using an 8-byte big-endian ID.
pub fn external_catalog_key(id: ExternalCatalogId) -> MetaKey {
    catalog_key(b"c/ecat/", &id.0.to_be_bytes())
}

/// External catalog name index key c/ecatn/{name}, using the original UTF-8 name.
pub fn external_catalog_name_key(name: &str) -> MetaKey {
    catalog_key(b"c/ecatn/", name.as_bytes())
}

/// Node registration key `n/node/{node_id}`, using an 8-byte big-endian ID.
pub fn node_key(node: ferrolap_common::NodeId) -> MetaKey {
    catalog_key(b"n/node/", &node.0.to_be_bytes())
}

/// Prefix of all node registration keys (`n/node/`).
pub fn node_prefix() -> &'static [u8] {
    b"n/node/"
}

/// Secret 元数据键 `c/sec/{name}`。
pub fn secret_key(name: &str) -> MetaKey {
    catalog_key(b"c/sec/", name.as_bytes())
}

/// 全部 Secret 元数据键前缀（`c/sec/`）。
pub fn secret_prefix() -> &'static [u8] {
    b"c/sec/"
}

fn catalog_key(prefix: &[u8], suffix: &[u8]) -> MetaKey {
    MetaKey::new([prefix, suffix].concat())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_head_key_is_prefixed_with_big_endian_id() {
        let key = table_head_key(TableId(0x0102));
        assert!(key.0.starts_with(b"t/head/"));
        assert_eq!(&key.0[b"t/head/".len()..], &0x0102u64.to_be_bytes());
    }

    #[test]
    fn catalog_keys_use_big_endian_ids_and_raw_utf8_names() {
        let db = DbId(0x0102_032f_0506_0708);
        let table = TableId(0x0807_0605_0403_0201);
        for (key, expected) in [
            (
                database_key(db),
                b"c/db/\x01\x02\x03/\x05\x06\x07\x08".as_slice(),
            ),
            (database_name_key("库/Db"), "c/dbn/库/Db".as_bytes()),
            (table_key(table), b"c/tb/\x08\x07\x06\x05\x04\x03\x02\x01"),
            (
                table_name_key(db, "表/T"),
                b"c/tbn/\x01\x02\x03/\x05\x06\x07\x08/\xe8\xa1\xa8/T",
            ),
            (
                drop_table_key(table),
                b"g/drop/\x08\x07\x06\x05\x04\x03\x02\x01",
            ),
            (
                orphan_table_key(table),
                b"g/orphan/\x08\x07\x06\x05\x04\x03\x02\x01",
            ),
            (
                orphan_database_key(db),
                b"g/orphandb/\x01\x02\x03/\x05\x06\x07\x08",
            ),
            (
                schema_history_key(table, 3),
                b"c/sch/\x08\x07\x06\x05\x04\x03\x02\x01/\x00\x00\x00\x00\x00\x00\x00\x03",
            ),
            (
                external_catalog_key(ExternalCatalogId(0x11)),
                b"c/ecat/\x00\x00\x00\x00\x00\x00\x00\x11",
            ),
            (external_catalog_name_key("ice"), b"c/ecatn/ice".as_slice()),
            (
                node_key(ferrolap_common::NodeId(0x0102_0304_0506_0708)),
                b"n/node/\x01\x02\x03\x04\x05\x06\x07\x08",
            ),
        ] {
            assert_eq!(node_prefix(), b"n/node/");
            assert_eq!(secret_prefix(), b"c/sec/");
            assert_eq!(secret_key("s3_prod").as_slice(), b"c/sec/s3_prod");
            assert_eq!(key.as_slice(), expected);
        }
    }
}
