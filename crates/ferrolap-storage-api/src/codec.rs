//! Per design decision A, table heads use compact JSON with `format_version = 1`.
//! Fields are written in deterministic order, starting with `format_version`.
//! The wire format uses no `Option` fields or `serde(default)`.

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;

use ferrolap_catalog::{MetaExpect, MetaKey};
use ferrolap_common::{Error, Result, Version};

use crate::{TABLE_HEAD_FORMAT_VERSION, TableHead};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableHeadWire {
    format_version: u32,
    version: Version,
    snapshot_path: String,
    data_epoch: u64,
}

/// Encode a table head as compact, versioned JSON.
pub fn encode_table_head(head: &TableHead) -> Result<Vec<u8>> {
    if head.format_version != TABLE_HEAD_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown TableHead format_version {}; refusing to write it",
            head.format_version
        )));
    }
    let wire = TableHeadWire {
        format_version: TABLE_HEAD_FORMAT_VERSION,
        version: head.version,
        snapshot_path: head.snapshot_path.clone(),
        data_epoch: head.data_epoch,
    };
    serde_json::to_vec(&wire).map_err(|err| Error::internal(format!("encode TableHead: {err}")))
}

/// Decode a versioned JSON table head. Invalid encodings return an internal error.
pub fn decode_table_head(bytes: &[u8]) -> Result<TableHead> {
    if bytes
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'{')
    {
        return Err(Error::internal("decode TableHead: expected a JSON object"));
    }

    #[derive(Deserialize)]
    struct VersionProbe {
        format_version: u64,
    }

    let probe: VersionProbe = serde_json::from_slice(bytes).map_err(|err| {
        let message = err.to_string();
        let message = message.replace("missing field `format_version`", "missing format_version");
        Error::internal(format!("decode TableHead: {message}"))
    })?;
    let version = probe.format_version;
    if version != u64::from(TABLE_HEAD_FORMAT_VERSION) {
        return Err(Error::internal(format!(
            "unknown TableHead format_version {version}; refusing to parse it as an older format"
        )));
    }
    let wire: TableHeadWire = serde_json::from_slice(bytes)
        .map_err(|err| Error::internal(format!("decode TableHead: {err}")))?;
    Ok(TableHead {
        format_version: wire.format_version,
        version: wire.version,
        snapshot_path: wire.snapshot_path,
        data_epoch: wire.data_epoch,
    })
}

/// CAS expectation for a table head.
///
/// `raw_from_get` is the byte string `MetaStore::get` returned. The commit
/// compares those bytes. This function does not decode or re-encode them.
pub fn table_head_expect_from_get(key: MetaKey, raw_from_get: Option<Bytes>) -> MetaExpect {
    MetaExpect {
        key,
        expected: raw_from_get,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(path: &str) -> TableHead {
        TableHead::new(Version(3), path, 9)
    }

    #[test]
    fn table_head_matches_golden_bytes() {
        let head = sample("snapshots/3");
        let encoded = encode_table_head(&head).unwrap();
        assert_eq!(
            encoded,
            br#"{"format_version":1,"version":3,"snapshot_path":"snapshots/3","data_epoch":9}"#,
        );
        assert_eq!(decode_table_head(&encoded).unwrap(), head);
    }

    #[test]
    fn table_head_rejects_duplicate_keys() {
        for bytes in [
            br#"{"format_version":2,"format_version":1,"version":1,"snapshot_path":"s","data_epoch":0}"#.as_slice(),
            br#"{"format_version":1,"version":1,"version":2,"snapshot_path":"s","data_epoch":0}"#.as_slice(),
        ] {
            let err = decode_table_head(bytes).unwrap_err();
            assert!(err.message().contains("duplicate field"));
        }
    }

    #[test]
    fn encode_decode_encode_is_stable_including_escapes() {
        let paths = ["plain", "say \"hi\"\n", "snow-雪", "a/b\\c"];
        for path in paths {
            let head = sample(path);
            let once = encode_table_head(&head).unwrap();
            let decoded = decode_table_head(&once).unwrap();
            let twice = encode_table_head(&decoded).unwrap();
            assert_eq!(once, twice);
            assert_eq!(decoded, head);
            let text = std::str::from_utf8(&once).unwrap();
            let version_at = text.find("\"version\":").unwrap();
            let path_at = text.find("\"snapshot_path\":").unwrap();
            let epoch_at = text.find("\"data_epoch\":").unwrap();
            assert!(text.starts_with("{\"format_version\":1,"));
            assert!(version_at < path_at && path_at < epoch_at);
            assert!(!text.contains(": "));
        }
    }

    #[test]
    fn unknown_or_missing_format_version_is_rejected() {
        let missing = br#"{"version":1,"snapshot_path":"s","data_epoch":0}"#;
        let err = decode_table_head(missing).unwrap_err();
        assert!(err.message().contains("missing format_version"));

        let future =
            br#"{"format_version":2,"version":1,"snapshot_path":"s","data_epoch":0,"extra":true}"#;
        let err = decode_table_head(future).unwrap_err();
        assert!(err.message().contains("unknown TableHead format_version 2"));
        assert!(err.message().contains("older format"));
    }

    #[test]
    fn expect_keeps_the_raw_get_bytes() {
        let head = sample("s");
        let compact = encode_table_head(&head).unwrap();
        let spaced =
            br#"{ "format_version": 1, "version": 3, "snapshot_path": "s", "data_epoch": 9 }"#;
        assert_ne!(spaced.as_slice(), compact.as_slice());
        let decoded = decode_table_head(spaced).unwrap();
        assert_eq!(decoded, head);
        assert_ne!(encode_table_head(&decoded).unwrap(), spaced);

        let raw = Bytes::from(spaced.to_vec());
        let key = MetaKey(Bytes::from_static(b"t/head/test"));
        let expect = table_head_expect_from_get(key.clone(), Some(raw.clone()));
        assert_eq!(expect.key, key);
        assert_eq!(expect.expected.as_ref(), Some(&raw));
        assert_ne!(expect.expected.unwrap().as_ref(), compact.as_slice());
    }
}
