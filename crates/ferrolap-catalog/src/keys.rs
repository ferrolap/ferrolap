use bytes::Bytes;

use ferrolap_common::TableId;

use crate::MetaKey;

/// `t/head/{table_id}` with the id as 8 big-endian bytes (`docs/design/metadata.md` §1.8).
pub fn table_head_key(table: TableId) -> MetaKey {
    let mut raw = b"t/head/".to_vec();
    raw.extend_from_slice(&table.0.to_be_bytes());
    MetaKey(Bytes::from(raw))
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
}
