//! SQL dialect, identifier policy, and statement parsing.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.8 and §7.1.
//! This crate does not depend on DataFusion. Write-path rejection of
//! primary-key and unique-key tables stays in `ferrolap-storage-api`.

use ferrolap_catalog::{KeysType, Orientation};
use ferrolap_common::{Error, Result};
use ferrolap_types::{VarcharCheck, check_varchar_chars};
use sqlparser::ast::Statement;
use sqlparser::dialect::{Dialect, MySqlDialect};
use sqlparser::parser::Parser;

/// Session identifier rules. MySQL is the phase-0 policy. PostgreSQL is reserved.
pub trait IdentifierPolicy: Send + Sync {
    fn normalize_database(&self, ident: &str) -> String;
    fn normalize_table(&self, ident: &str) -> String;
    fn column_matches(&self, reference: &str, defined: &str) -> bool;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MySqlPolicy;

impl IdentifierPolicy for MySqlPolicy {
    fn normalize_database(&self, ident: &str) -> String {
        ident.to_owned()
    }

    fn normalize_table(&self, ident: &str) -> String {
        ident.to_owned()
    }

    fn column_matches(&self, reference: &str, defined: &str) -> bool {
        reference.eq_ignore_ascii_case(defined)
    }
}

/// Unquoted identifiers are lowercased. Quote handling arrives with the
/// PostgreSQL frontend, which is not a phase-0 crate.
#[derive(Clone, Copy, Debug, Default)]
pub struct PgPolicy;

impl IdentifierPolicy for PgPolicy {
    fn normalize_database(&self, ident: &str) -> String {
        ident.to_ascii_lowercase()
    }

    fn normalize_table(&self, ident: &str) -> String {
        ident.to_ascii_lowercase()
    }

    fn column_matches(&self, reference: &str, defined: &str) -> bool {
        reference.eq_ignore_ascii_case(defined)
    }
}

#[derive(Debug, Default)]
pub struct FerrolapDialect;

impl Dialect for FerrolapDialect {
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        MySqlDialect {}.is_delimited_identifier_start(ch)
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        MySqlDialect {}.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        MySqlDialect {}.is_identifier_part(ch)
    }
}

pub fn parse_statements(sql: &str) -> Result<Vec<Statement>> {
    Parser::parse_sql(&FerrolapDialect, sql).map_err(|err| Error::parse(err.to_string()))
}

pub fn check_varchar_literal(value: &str, limit: usize) -> VarcharCheck {
    check_varchar_chars(value, limit)
}

/// Catalog records the key model the user wrote. This helper only classifies it.
pub fn is_duplicate_column(keys: KeysType, orientation: Orientation) -> bool {
    keys == KeysType::DupKeys && orientation == Orientation::Column
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_tables_are_case_sensitive_and_columns_are_not() {
        let policy = MySqlPolicy;
        assert_ne!(policy.normalize_table("A"), policy.normalize_table("a"));
        assert!(policy.column_matches("A", "a"));
        assert_eq!(PgPolicy.normalize_table("Foo"), "foo");
    }

    #[test]
    fn parses_a_select_without_datafusion() {
        let statements = parse_statements("SELECT 1").unwrap();
        assert_eq!(statements.len(), 1);
        assert!(is_duplicate_column(KeysType::DupKeys, Orientation::Column));
        assert!(!is_duplicate_column(
            KeysType::PrimaryKeys,
            Orientation::Row
        ));
        assert!(matches!(
            check_varchar_literal("ab", 1),
            VarcharCheck::TooManyChars { .. }
        ));
    }
}
