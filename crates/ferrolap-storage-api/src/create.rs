use std::time::Duration;

use ferrolap_catalog::{
    CommitExtras, MetaExpect, MetaWrite, table_head_key, validate_storage_prefix,
};
use ferrolap_common::{DbId, Error, Result, TableId, Version};
use uuid::Uuid;

use crate::{TABLE_HEAD_FORMAT_VERSION, TableHead, encode_table_head};

/// Encodes the initial head as a conditional insert for the catalog's CREATE TABLE batch.
/// This performs no I/O and requires version zero, epoch zero, and the current head format.
pub fn initial_head_extras(table: TableId, head: &TableHead) -> Result<CommitExtras> {
    if head.version != Version(0)
        || head.data_epoch != 0
        || head.format_version != TABLE_HEAD_FORMAT_VERSION
    {
        return Err(Error::internal(
            "initial table head must have version zero, epoch zero, and the current format version",
        ));
    }

    let key = table_head_key(table);
    let value = encode_table_head(head)?;
    Ok(CommitExtras {
        expects: vec![MetaExpect {
            key: key.clone(),
            expected: None,
        }],
        writes: vec![MetaWrite::Put {
            key,
            value: value.into(),
        }],
    })
}

/// Checks the age of the UUIDv7 in an unpublished head's snapshot path without I/O.
/// DDL calls this after [`initial_head_extras`] and before the catalog batch.
/// Malformed paths return `Internal`. Ages above `max_age` return a retryable
/// `Conflict` with reason `CreateTooSlow`. Clock rollback counts as zero age.
pub fn check_create_age(head: &TableHead, now_ms: u64, max_age: Duration) -> Result<()> {
    let created_ms = snapshot_path_millis(&head.snapshot_path).ok_or_else(|| {
        Error::internal(format!(
            "invalid initial Snapshot path {:?}",
            head.snapshot_path
        ))
    })?;
    let age_ms = now_ms.saturating_sub(created_ms);
    if u128::from(age_ms) > max_age.as_millis() {
        return Err(Error::conflict(format!(
            "CreateTooSlow: initial Snapshot age {age_ms} ms exceeds {} ms",
            max_age.as_millis()
        ))
        .with_retryable(true));
    }
    Ok(())
}

/// Builds a snapshot path using the database ID only when the table is created.
///
/// The head's `snapshot_path` and GC tombstones' `storage_prefix` are authoritative
/// thereafter and must never be recomputed from the table's database ID.
/// A future cross-database RENAME changes only `db_id` and leaves objects at
/// their original paths. That operation is outside the scope of M1.
pub(crate) fn snapshot_path(db: DbId, table: TableId, version: Version, id: Uuid) -> String {
    format!(
        "db_{}/tbl_{}/snapshot/{:020}_{id}.json",
        db.0, table.0, version.0
    )
}

/// Extracts the table's actual object prefix from `<prefix>/snapshot/<file>`.
///
/// Returns the storage-root-relative prefix with its trailing slash. The file
/// name must be a 20-digit version followed by an underscore, a UUIDv7, and
/// `.json`. Malformed paths return `Internal`.
pub fn prefix_from_snapshot_path(snapshot_path: &str) -> Result<String> {
    let invalid = || Error::internal("invalid Snapshot path for table storage prefix");
    let (dir, file) = snapshot_path.rsplit_once('/').ok_or_else(invalid)?;
    let (prefix, component) = dir.rsplit_once('/').ok_or_else(invalid)?;
    if component != "snapshot" || snapshot_file_millis(file).is_none() {
        return Err(invalid());
    }
    let prefix = format!("{prefix}/");
    validate_storage_prefix(&prefix)?;
    Ok(prefix)
}

fn snapshot_path_millis(path: &str) -> Option<u64> {
    let (dir, file) = path.rsplit_once('/')?;
    if dir.rsplit('/').next()? != "snapshot" {
        return None;
    }
    snapshot_file_millis(file)
}

fn snapshot_file_millis(file: &str) -> Option<u64> {
    let (version, id) = file.strip_suffix(".json")?.split_once('_')?;
    if version.len() != 20 || !version.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    version.parse::<u64>().ok()?;
    uuid_v7_millis(id.parse().ok()?)
}

pub(crate) fn uuid_v7_millis(id: Uuid) -> Option<u64> {
    if id.get_version() != Some(uuid::Version::SortRand)
        || id.get_variant() != uuid::Variant::RFC4122
    {
        return None;
    }
    // UUIDv7 puts Unix milliseconds in the high 48 bits.
    Some((id.as_u128() >> 80) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MetaOp, decode_table_head};
    use ferrolap_common::ErrorKind;

    const CREATED_MS: u64 = 1_234;
    const INITIAL_PATH: &str =
        "db_8/tbl_3/snapshot/00000000000000000000_00000000-04d2-7000-8000-000000000001.json";

    #[test]
    fn initial_head_extras_encodes_one_conditional_insert() {
        let table = TableId(3);
        let head = TableHead::new(Version(0), INITIAL_PATH, 0);
        let extras = initial_head_extras(table, &head).unwrap();
        let key = table_head_key(table);
        assert_eq!(
            extras.expects,
            [MetaExpect {
                key: key.clone(),
                expected: None
            }]
        );
        assert_eq!(
            extras.writes,
            [MetaWrite::Put {
                key,
                value: encode_table_head(&head).unwrap().into(),
            }]
        );
        assert_eq!(extras, initial_head_extras(table, &head).unwrap());
    }

    #[test]
    fn initial_head_extras_rejects_non_initial_heads() {
        let head = TableHead::new(Version(0), INITIAL_PATH, 0);
        for invalid in [
            TableHead {
                version: Version(1),
                ..head.clone()
            },
            TableHead {
                data_epoch: 1,
                ..head.clone()
            },
            TableHead {
                format_version: TABLE_HEAD_FORMAT_VERSION + 1,
                ..head
            },
        ] {
            assert_eq!(
                initial_head_extras(TableId(3), &invalid)
                    .unwrap_err()
                    .kind(),
                &ErrorKind::Internal
            );
        }
    }

    #[test]
    fn snapshot_prefix_preserves_the_object_location() {
        assert_eq!(
            prefix_from_snapshot_path(INITIAL_PATH).unwrap(),
            "db_8/tbl_3/"
        );
        assert_eq!(
            prefix_from_snapshot_path(
                &INITIAL_PATH.replace("db_8/tbl_3", "layout/snapshot/tables/a")
            )
            .unwrap(),
            "layout/snapshot/tables/a/"
        );
    }

    #[test]
    fn snapshot_prefix_rejects_invalid_paths() {
        let (_, file) = INITIAL_PATH.rsplit_once('/').unwrap();
        for dir in [
            "snapshot",
            "/tbl_3/snapshot",
            "tbl_3//snapshot",
            "tbl_3/../snapshot",
            "tbl_3/./snapshot",
            "tbl_3/manifest",
            "tbl_3/snapshot/subdir",
        ] {
            let path = format!("{dir}/{file}");
            assert_eq!(
                prefix_from_snapshot_path(&path).unwrap_err().kind(),
                &ErrorKind::Internal,
                "{path:?}"
            );
        }
    }

    #[test]
    fn snapshot_prefix_and_create_age_reject_invalid_filenames() {
        for path in [
            "db_8/tbl_3/snapshot/current".to_owned(),
            "db_8/tbl_3/snapshot/".to_owned(),
            INITIAL_PATH.replace("-7000-", "-4000-"),
            INITIAL_PATH.replace("00000000000000000000_", "0_"),
            INITIAL_PATH.replace("00000000000000000000_", "18446744073709551616_"),
            INITIAL_PATH.replace(".json", ".bin"),
        ] {
            assert_eq!(
                prefix_from_snapshot_path(&path).unwrap_err().kind(),
                &ErrorKind::Internal,
                "{path:?}"
            );
            let head = TableHead::new(Version(0), path, 0);
            let error = check_create_age(&head, CREATED_MS, Duration::ZERO).unwrap_err();
            assert_eq!(error.kind(), &ErrorKind::Internal);
        }
    }

    #[test]
    fn drop_table_head_delete_uses_only_the_key() {
        let table = TableId(3);
        let unreadable = MetaOp::Put {
            key: table_head_key(table),
            value: bytes::Bytes::from_static(b"invalid table head"),
        };
        let MetaOp::Put { key, value } = unreadable else {
            unreachable!()
        };
        assert!(decode_table_head(&value).is_err());
        assert_eq!(
            MetaOp::Delete {
                key: table_head_key(table)
            },
            MetaOp::Delete { key }
        );
    }

    #[test]
    fn check_create_age_accepts_fresh_boundary_and_clock_rollback() {
        let head = TableHead::new(Version(0), INITIAL_PATH, 0);
        let max_age = Duration::from_millis(50);
        for now in [CREATED_MS + 49, CREATED_MS + 50, CREATED_MS - 1] {
            check_create_age(&head, now, max_age).unwrap();
        }
    }

    #[test]
    fn check_create_age_rejects_stale_head_with_retryable_conflict() {
        let head = TableHead::new(Version(0), INITIAL_PATH, 0);
        let error =
            check_create_age(&head, CREATED_MS + 51, Duration::from_millis(50)).unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Conflict);
        assert!(error.retryable());
        assert!(error.to_string().contains("CreateTooSlow"));
    }

    #[test]
    fn check_create_age_rejects_non_snapshot_directory() {
        let path = INITIAL_PATH.replace("/snapshot/", "/manifest/");
        let head = TableHead::new(Version(0), path, 0);
        let error = check_create_age(&head, CREATED_MS, Duration::ZERO).unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Internal);
    }
}
