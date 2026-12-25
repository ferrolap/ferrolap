//! Routine Load SQL statement parsing (`CREATE / PAUSE / RESUME / STOP / SHOW ROUTINE LOAD`).

use std::collections::BTreeMap;

use ferrolap_common::{Error, Result};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

/// Qualified or unqualified Routine Load job name (`[db.]job_name`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutineLoadName {
    /// Optional database name. `None` uses the session's current database.
    pub database: Option<String>,
    /// Job name within the database.
    pub name: String,
}

/// Parsed `CREATE ROUTINE LOAD` statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateRoutineLoadStmt {
    /// Job identifier (`[db.]job_name`).
    pub job: RoutineLoadName,
    /// Target table name in the job's database.
    pub table: String,
    /// Optional ordered column mapping list from `COLUMNS (...)`.
    pub columns: Vec<String>,
    /// Job properties from `PROPERTIES (...)` (ASCII-lowercased keys).
    pub properties: BTreeMap<String, String>,
    /// Kafka source properties from `FROM KAFKA (...)` (ASCII-lowercased keys).
    pub kafka_properties: BTreeMap<String, String>,
}

/// Parsed `SHOW [ALL] ROUTINE LOAD [FOR [db.]job_name]` statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShowRoutineLoadStmt {
    /// Whether `ALL` was specified (includes `STOPPED` jobs).
    pub all: bool,
    /// Optional job filter from `FOR [db.]job_name`.
    pub job: Option<RoutineLoadName>,
}

/// All Routine Load SQL statements supported in Phase 1 (S1-L7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoutineLoadStmt {
    /// `CREATE ROUTINE LOAD ...`
    Create(CreateRoutineLoadStmt),
    /// `PAUSE ROUTINE LOAD FOR [db.]job`
    Pause(RoutineLoadName),
    /// `RESUME ROUTINE LOAD FOR [db.]job`
    Resume(RoutineLoadName),
    /// `STOP ROUTINE LOAD FOR [db.]job`
    Stop(RoutineLoadName),
    /// `SHOW [ALL] ROUTINE LOAD [FOR [db.]job]`
    Show(ShowRoutineLoadStmt),
}

/// Try to parse a Routine Load statement at the parser's current position.
///
/// Returns `Ok(None)` and rewinds the parser if the leading tokens do not match
/// any Routine Load statement form.
pub(crate) fn try_parse_routine_load(parser: &mut Parser<'_>) -> Result<Option<RoutineLoadStmt>> {
    if consume_words(parser, &["CREATE", "ROUTINE", "LOAD"]) {
        return parse_create_routine_load(parser).map(Some);
    }
    if consume_words(parser, &["PAUSE", "ROUTINE", "LOAD"]) {
        return parse_job_action(parser, "PAUSE")
            .map(RoutineLoadStmt::Pause)
            .map(Some);
    }
    if consume_words(parser, &["RESUME", "ROUTINE", "LOAD"]) {
        return parse_job_action(parser, "RESUME")
            .map(RoutineLoadStmt::Resume)
            .map(Some);
    }
    if consume_words(parser, &["STOP", "ROUTINE", "LOAD"]) {
        return parse_job_action(parser, "STOP")
            .map(RoutineLoadStmt::Stop)
            .map(Some);
    }
    if consume_words(parser, &["SHOW", "ALL", "ROUTINE", "LOAD"]) {
        return parse_show_routine_load(parser, true).map(Some);
    }
    if consume_words(parser, &["SHOW", "ROUTINE", "LOAD"]) {
        return parse_show_routine_load(parser, false).map(Some);
    }
    Ok(None)
}

fn parse_create_routine_load(parser: &mut Parser<'_>) -> Result<RoutineLoadStmt> {
    let job = parse_routine_load_name(parser)?;
    if !consume_words(parser, &["ON"]) {
        return Err(Error::parse("CREATE ROUTINE LOAD requires ON <table_name>"));
    }
    let table = parse_single_ident(parser, "table name")?;

    let mut columns = Vec::new();
    if consume_words(parser, &["COLUMNS"]) {
        columns = parse_column_list(parser)?;
    }

    let mut properties = BTreeMap::new();
    if consume_words(parser, &["PROPERTIES"]) {
        properties = parse_kv_map(parser, "PROPERTIES")?;
    }

    if !consume_words(parser, &["FROM", "KAFKA"]) {
        return Err(Error::parse(
            "CREATE ROUTINE LOAD requires FROM KAFKA (...)",
        ));
    }
    let kafka_properties = parse_kv_map(parser, "FROM KAFKA")?;

    Ok(RoutineLoadStmt::Create(CreateRoutineLoadStmt {
        job,
        table,
        columns,
        properties,
        kafka_properties,
    }))
}

fn parse_job_action(parser: &mut Parser<'_>, verb: &str) -> Result<RoutineLoadName> {
    if !consume_words(parser, &["FOR"]) {
        return Err(Error::parse(format!(
            "{verb} ROUTINE LOAD requires FOR [db.]job_name"
        )));
    }
    parse_routine_load_name(parser)
}

fn parse_show_routine_load(parser: &mut Parser<'_>, all: bool) -> Result<RoutineLoadStmt> {
    let job = if consume_words(parser, &["FOR"]) {
        Some(parse_routine_load_name(parser)?)
    } else {
        None
    };
    Ok(RoutineLoadStmt::Show(ShowRoutineLoadStmt { all, job }))
}

fn parse_routine_load_name(parser: &mut Parser<'_>) -> Result<RoutineLoadName> {
    let first = parse_single_ident(parser, "routine load job name")?;
    if parser.consume_token(&Token::Period) {
        let second = parse_single_ident(parser, "routine load job name")?;
        Ok(RoutineLoadName {
            database: Some(first),
            name: second,
        })
    } else {
        Ok(RoutineLoadName {
            database: None,
            name: first,
        })
    }
}

fn parse_single_ident(parser: &mut Parser<'_>, what: &str) -> Result<String> {
    let token = parser.next_token();
    match token.token {
        Token::Word(word) if !word.value.is_empty() => Ok(word.value),
        other => Err(Error::parse(format!("expected {what}, found {other}"))),
    }
}

fn parse_column_list(parser: &mut Parser<'_>) -> Result<Vec<String>> {
    parser
        .expect_token(&Token::LParen)
        .map_err(|e| Error::parse(e.to_string()))?;
    let mut columns = Vec::new();
    if parser.consume_token(&Token::RParen) {
        return Ok(columns);
    }
    loop {
        columns.push(parse_single_ident(parser, "column name")?);
        if parser.consume_token(&Token::Comma) {
            continue;
        }
        parser
            .expect_token(&Token::RParen)
            .map_err(|e| Error::parse(e.to_string()))?;
        break;
    }
    Ok(columns)
}

fn parse_kv_map(parser: &mut Parser<'_>, clause: &str) -> Result<BTreeMap<String, String>> {
    parser
        .expect_token(&Token::LParen)
        .map_err(|e| Error::parse(format!("{clause} requires (...): {e}")))?;
    let mut map = BTreeMap::new();
    if parser.consume_token(&Token::RParen) {
        return Ok(map);
    }
    loop {
        let key = parse_string_or_ident(parser, &format!("{clause} key"))?;
        parser
            .expect_token(&Token::Eq)
            .map_err(|e| Error::parse(format!("expected '=' in {clause}: {e}")))?;
        let value = parse_string_value(parser, &format!("{clause} value"))?;
        let lowered = key.trim().to_ascii_lowercase();
        if lowered.is_empty() {
            return Err(Error::invalid_argument(format!(
                "{clause} key must not be empty"
            )));
        }
        if map.insert(lowered.clone(), value).is_some() {
            return Err(Error::invalid_argument(format!(
                "duplicate property '{lowered}' in {clause}"
            )));
        }
        if parser.consume_token(&Token::Comma) {
            if parser.consume_token(&Token::RParen) {
                break;
            }
            continue;
        }
        parser
            .expect_token(&Token::RParen)
            .map_err(|e| Error::parse(format!("expected ')' in {clause}: {e}")))?;
        break;
    }
    Ok(map)
}

fn parse_string_or_ident(parser: &mut Parser<'_>, what: &str) -> Result<String> {
    let token = parser.next_token();
    match token.token {
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => Ok(s),
        Token::Word(w) => Ok(w.value),
        other => Err(Error::parse(format!("expected {what}, found {other}"))),
    }
}

fn parse_string_value(parser: &mut Parser<'_>, what: &str) -> Result<String> {
    let token = parser.next_token();
    match token.token {
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => Ok(s),
        Token::Number(n, _) => Ok(n),
        Token::Word(w) => Ok(w.value),
        other => Err(Error::parse(format!("expected {what}, found {other}"))),
    }
}

fn consume_words(parser: &mut Parser<'_>, words: &[&str]) -> bool {
    for (idx, expected) in words.iter().enumerate() {
        let token = parser.peek_nth_token(idx);
        let matched = matches!(
            &token.token,
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(expected)
        );
        if !matched {
            return false;
        }
    }
    for _ in words {
        let _ = parser.next_token();
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ParsedStatement, parse_statements, statement_kind};
    use ferrolap_common::StmtKind;

    #[test]
    fn parse_create_routine_load_full() {
        let sql = r#"
            CREATE ROUTINE LOAD mydb.orders_rl ON orders
            COLUMNS (id, amount)
            PROPERTIES (
                "format" = "csv",
                "column_separator" = ",",
                "strict_mode" = "true",
                "max_error_number" = "10"
            )
            FROM KAFKA (
                "kafka_broker_list" = "127.0.0.1:9092",
                "kafka_topic" = "orders_topic",
                "property.security.protocol" = "plaintext"
            )
        "#;
        let stmts = parse_statements(sql).unwrap();
        assert_eq!(stmts.len(), 1);
        let ParsedStatement::RoutineLoad(RoutineLoadStmt::Create(stmt)) = &stmts[0] else {
            panic!("expected CREATE ROUTINE LOAD, got {:?}", stmts[0]);
        };
        assert_eq!(stmt.job.database.as_deref(), Some("mydb"));
        assert_eq!(stmt.job.name, "orders_rl");
        assert_eq!(stmt.table, "orders");
        assert_eq!(stmt.columns, vec!["id", "amount"]);
        assert_eq!(
            stmt.properties.get("format").map(String::as_str),
            Some("csv")
        );
        assert_eq!(
            stmt.kafka_properties.get("kafka_topic").map(String::as_str),
            Some("orders_topic")
        );
        assert_eq!(statement_kind(sql), StmtKind::Ddl);
    }

    #[test]
    fn parse_pause_resume_stop_show_routine_load() {
        for (sql, expected_kind) in [
            ("PAUSE ROUTINE LOAD FOR orders_rl", StmtKind::Ddl),
            ("RESUME ROUTINE LOAD FOR mydb.orders_rl", StmtKind::Ddl),
            ("STOP ROUTINE LOAD FOR orders_rl", StmtKind::Ddl),
            ("SHOW ROUTINE LOAD", StmtKind::Other),
            ("SHOW ALL ROUTINE LOAD", StmtKind::Other),
            ("SHOW ROUTINE LOAD FOR mydb.orders_rl", StmtKind::Other),
        ] {
            let stmts = parse_statements(sql).unwrap();
            assert_eq!(stmts.len(), 1, "sql: {sql}");
            assert!(matches!(stmts[0], ParsedStatement::RoutineLoad(_)));
            assert_eq!(statement_kind(sql), expected_kind);
        }
    }

    #[test]
    fn duplicate_property_in_create_routine_load_is_rejected() {
        let sql = r#"
            CREATE ROUTINE LOAD j1 ON t1
            PROPERTIES ('format' = 'csv', 'FORMAT' = 'json')
            FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 'tp')
        "#;
        let err = parse_statements(sql).unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::InvalidArgument);
    }
}
