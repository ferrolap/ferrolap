//! Shared load path for Stream Load and INSERT.
//!
//! Design: `docs/design/data-ingestion.md` (r6.1) and
//! `docs/design/phase1-standalone-mvp.md` §3.2 and §7.2.
//! This crate does not depend on `ferrolap-query`, any protocol crate, redb,
//! or the columnar format. Optional `kafka` feature links `rdkafka` (disabled in default builds).

#![deny(missing_docs)]

mod convert;
mod csv;
mod error_log;
mod execute;
mod ext;
mod files_csv;
mod files_json;
mod json;
mod options;
pub mod routine_load;
mod transform;

#[cfg(test)]
mod pipeline_tests;

#[cfg(test)]
pub(crate) use execute::{begin_batch_capture, end_batch_capture};

use arrow::datatypes::SchemaRef;
use ferrolap_catalog::TableMeta;
use ferrolap_common::files_messages::COLUMN_SEPARATOR_ONE_BYTE;
use ferrolap_common::{Error, Result};
use ferrolap_sql::{Ident, IdentifierPolicy, MySqlPolicy};
use ferrolap_storage_api::ensure_table_write;
use ferrolap_types::{VarcharCheck, check_varchar_chars};

/// Return the number of fields in the projected input schema.
pub fn projected_field_count(schema: &SchemaRef) -> usize {
    schema.fields().len()
}

/// Matches a load field name against a catalog column using MySQL rules.
pub fn column_name_matches(reference: &str, defined: &str) -> bool {
    MySqlPolicy.column_matches(&Ident::unquoted(reference), defined)
}

/// Folds a column or JSON key the same way [`column_name_matches`] does.
pub fn column_name_key(name: &str) -> String {
    MySqlPolicy::fold_column_name(name)
}

/// Check an ingested string against its VARCHAR character limit.
pub fn check_loaded_varchar(value: &str, limit: usize) -> VarcharCheck {
    check_varchar_chars(value, limit)
}

/// Check whether Stream Load supports the table's key model.
///
/// 阶段 1 与 SQL `INSERT` 使用同一准入规则 [`ensure_table_write`]：接受
/// Duplicate + `orientation=column`，以及 `PRIMARY KEY` / `UNIQUE KEY` +
/// `orientation=row`。`orientation=hybrid`、列存主键表等其余组合继续返回
/// `Unsupported`。主键 / 唯一键行表按 `InsertOnly` 写入：重复键使整个导入
/// 失败（`AlreadyExists(UniqueKey)`，协议层映射 1062 / 23000），不做覆盖写。
pub fn ensure_stream_load_allowed(table: &TableMeta) -> Result<()> {
    ensure_table_write(table)
}

/// 已废弃，请调用 [`run_stream_load`]。
///
/// 签名保持不变。先按阶段 1 的准入规则检查表模型（`orientation=hybrid`、
/// 列存主键表等返回 Unsupported），通过后返回脚手架错误。不要加 `deprecated` 属性：现有调用方在
/// `clippy -D warnings` 下仍要能编译。
pub fn execute_stream_load(table: &TableMeta) -> Result<()> {
    ensure_stream_load_allowed(table)?;
    Err(Error::unsupported(
        "Stream Load execution is not implemented in the phase-0 scaffold",
    ))
}

/// Decode a one-byte CSV `column_separator` for `FILES()`.
///
/// A one-byte string is that byte. `\t` is a tab. `\xNN` is one byte written
/// as two hex digits. Anything else, including a multi-byte result, is an
/// error. Stream Load parses its headers separately and can accept more than
/// one byte. `FILES()` calls this helper and still requires one byte.
pub fn parse_column_separator(raw: &str) -> Result<u8> {
    let byte = if let Some(hex) = raw.strip_prefix("\\x") {
        if hex.len() == 2 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            u8::from_str_radix(hex, 16).ok()
        } else {
            None
        }
    } else if raw == "\\t" {
        Some(b'\t')
    } else {
        let mut bytes = raw.bytes();
        match (bytes.next(), bytes.next()) {
            (Some(byte), None) => Some(byte),
            _ => None,
        }
    };
    byte.ok_or_else(|| Error::invalid_argument(COLUMN_SEPARATOR_ONE_BYTE))
}

/// Default request-body ceiling (10 GiB) when the caller has no configured limit.
///
/// Pass it as [`StreamLoadJob::max_bytes`]. This crate does not read `HttpConfig`.
pub const DEFAULT_STREAM_LOAD_MAX_BYTES: u64 = 10u64 << 30;

pub use csv::{MAX_CSV_ROW_BYTES, MAX_RECORD_BYTES};
pub use error_log::{import_detail_memory_bytes, import_reject_for_memory};
pub use execute::{
    BeforeCommitHook, LoadHeaderInput, LoadResponse, LoadStatus, StreamLoadJob,
    existing_job_status, run_stream_load, stream_load_job_from_headers,
};
pub use ext::LoadTxnExt;
pub use files_csv::{
    FilesCsvDialect, FilesCsvTable, decode_files_csv, parse_files_csv_byte, parse_files_skip_header,
};
pub use files_json::{FilesJsonFormat, FilesJsonTable, decode_files_json};
pub use options::{LoadOptions, TimeoutLimits, parse_load_headers};

/// 已废弃，请调用 [`run_stream_load`]。
///
/// `two_phase_commit: true` 由 [`parse_load_headers`] 返回 Unsupported。
/// 本函数保留原签名和原错误，供仍直接调用它的代码使用。
pub fn prepare_two_phase() -> Result<()> {
    Err(Error::unsupported(
        "two_phase_commit is not implemented in phase 0",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::{ColumnMeta, KeysType, Orientation, TableMeta};
    use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId};
    use ferrolap_types::LogicalType;

    fn table(keys: KeysType, orientation: Orientation) -> TableMeta {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(8),
            "t",
            vec![ColumnMeta {
                id: ColumnId(1),
                name: "id".to_owned(),
                logical_type: LogicalType::BigInt,
                nullable: true,
                comment: None,
            }],
        );
        table.keys_type = keys;
        table.orientation = orientation;
        if matches!(keys, KeysType::PrimaryKeys | KeysType::UniqueKeys) {
            table.primary_key = vec![ColumnId(1)];
        }
        table
    }

    #[test]
    fn section_6_8_load_field_names_use_mysql_case_folding() {
        assert!(column_name_matches("A", "a"));
        assert!(column_name_matches("Straße", "STRASSE"));
        assert!(!column_name_matches("é", "e"));
    }

    #[test]
    fn pk_load_is_unsupported_and_not_success() {
        // 阶段 1：PRIMARY KEY / UNIQUE KEY 行表通过 Stream Load 准入，
        // 与 SQL INSERT 相同；脚手架入口随后返回“未实现执行”的错误。
        for keys in [KeysType::PrimaryKeys, KeysType::UniqueKeys] {
            ensure_stream_load_allowed(&table(keys, Orientation::Row)).unwrap();
            let err = execute_stream_load(&table(keys, Orientation::Row)).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
            assert!(err.message().contains("scaffold"), "{}", err.message());
            assert!(!err.message().contains("phase 0"), "{}", err.message());
        }
        ensure_stream_load_allowed(&table(KeysType::DupKeys, Orientation::Column)).unwrap();

        // 其余组合继续 Unsupported，且不报告唯一键冲突。
        for (keys, orientation) in [
            (KeysType::UniqueKeys, Orientation::Column),
            (KeysType::PrimaryKeys, Orientation::Column),
            (KeysType::PrimaryKeys, Orientation::Hybrid),
            (KeysType::DupKeys, Orientation::Hybrid),
            (KeysType::DupKeys, Orientation::Row),
        ] {
            let err = ensure_stream_load_allowed(&table(keys, orientation)).unwrap_err();
            assert_eq!(
                err.kind(),
                &ErrorKind::Unsupported,
                "{keys:?} {orientation:?}"
            );
            assert!(!matches!(err.kind(), ErrorKind::AlreadyExists(_)));
            let err = execute_stream_load(&table(keys, orientation)).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
        }
        let duplicate =
            execute_stream_load(&table(KeysType::DupKeys, Orientation::Column)).unwrap_err();
        assert!(
            !duplicate
                .message()
                .contains("phase 0 has not implemented primary key")
        );
        assert!(
            prepare_two_phase()
                .unwrap_err()
                .message()
                .contains("two_phase_commit")
        );
        assert!(matches!(
            check_loaded_varchar("é", 1),
            VarcharCheck::Ok { chars: 1, .. }
        ));
    }

    #[test]
    fn column_separator_is_one_byte_with_tab_and_hex_escapes() {
        assert_eq!(parse_column_separator(",").unwrap(), b',');
        assert_eq!(parse_column_separator("|").unwrap(), b'|');
        assert_eq!(parse_column_separator("\\t").unwrap(), b'\t');
        assert_eq!(parse_column_separator("\t").unwrap(), b'\t');
        assert_eq!(parse_column_separator("\\x2c").unwrap(), b',');
        assert_eq!(parse_column_separator("\\x2C").unwrap(), b',');
        assert_eq!(parse_column_separator("\\x09").unwrap(), b'\t');
        for raw in ["", "ab", ",,", "\\x2", "\\xzz", "\\n", "，"] {
            let err = parse_column_separator(raw).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{raw:?}");
            assert_eq!(
                err.message(),
                ferrolap_common::files_messages::COLUMN_SEPARATOR_ONE_BYTE,
                "{raw:?}"
            );
        }
    }
}
