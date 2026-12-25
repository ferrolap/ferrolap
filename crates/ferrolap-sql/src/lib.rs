//! SQL dialect, identifier policy, and statement parsing.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.8 and §7.1.
//! This crate does not depend on DataFusion. Write-path rejection of
//! primary-key and unique-key tables stays in `ferrolap-storage-api`.

#![deny(missing_docs)]

mod ddl;
mod routine_load;

use std::any::TypeId;
use std::cell::{Cell, RefCell};

pub use ddl::{ShowTableName, show_table_name, table_name};
pub use ferrolap_catalog::{AddColumnDefinition, ColumnPosition, Ddl, TableDefinition, TableName};
use ferrolap_catalog::{KeysType, Orientation};
use ferrolap_common::{Error, Result, StmtKind};
use ferrolap_types::{VarcharCheck, check_varchar_chars};
pub use routine_load::{
    CreateRoutineLoadStmt, RoutineLoadName, RoutineLoadStmt, ShowRoutineLoadStmt,
};
use sqlparser::ast::{
    BinaryOperator, DateTimeField, Expr, Ident as SqlIdent, Insert, KillType, ObjectName,
    ShowStatementFilter, Statement, Value,
};
use sqlparser::dialect::{Dialect, MySqlDialect};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer, TokenizerError};

/// A SQL identifier with its original spelling and quoting information.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ident {
    /// Identifier text without its surrounding delimiters.
    pub value: String,
    /// Whether the identifier was delimited by quotes.
    pub quoted: bool,
}

impl Ident {
    /// Constructs an unquoted identifier.
    pub fn unquoted(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            quoted: false,
        }
    }

    /// Constructs a quoted identifier from the text inside its delimiters.
    pub fn quoted(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            quoted: true,
        }
    }
}

impl From<&sqlparser::ast::Ident> for Ident {
    fn from(ident: &sqlparser::ast::Ident) -> Self {
        Self {
            value: ident.value.clone(),
            quoted: ident.quote_style.is_some(),
        }
    }
}

/// Session identifier rules. MySQL is the phase-0 policy. PostgreSQL is reserved.
///
/// Case-insensitive column matching approximates Unicode default case folding
/// with standard-library uppercase followed by lowercase conversion. Adopting
/// a complete folding table requires separate dependency and license review.
pub trait IdentifierPolicy: Send + Sync {
    /// Returns the catalog lookup name for a database identifier.
    fn normalize_database(&self, ident: &Ident) -> String;

    /// Returns the catalog lookup name for a table identifier.
    fn normalize_table(&self, ident: &Ident) -> String;

    /// Compares a column reference with the spelling stored in the catalog.
    fn column_matches(&self, reference: &Ident, defined: &str) -> bool;
}

/// Approximates Unicode case folding without locale-specific rules (such as
/// Turkish casing) or Unicode normalization.
fn fold(value: &str) -> String {
    value.to_uppercase().to_lowercase()
}

/// MySQL rules with case-sensitive database and table names and
/// case-insensitive column matching, regardless of quoting.
#[derive(Clone, Copy, Debug, Default)]
pub struct MySqlPolicy;

impl MySqlPolicy {
    /// Column folding used by [`IdentifierPolicy::column_matches`].
    ///
    /// Callers that compare many names should fold each name once.
    pub fn fold_column_name(name: &str) -> String {
        fold(name)
    }
}

impl IdentifierPolicy for MySqlPolicy {
    fn normalize_database(&self, ident: &Ident) -> String {
        ident.value.clone()
    }

    fn normalize_table(&self, ident: &Ident) -> String {
        ident.value.clone()
    }

    fn column_matches(&self, reference: &Ident, defined: &str) -> bool {
        fold(&reference.value) == fold(defined)
    }
}

/// PostgreSQL policy reserved for the future frontend.
///
/// Unquoted identifiers are lowercased and quoted identifiers retain their
/// spelling. Column references are compared exactly with the stored catalog name
/// after applying these rules to the reference.
#[derive(Clone, Copy, Debug, Default)]
pub struct PgPolicy;

impl IdentifierPolicy for PgPolicy {
    fn normalize_database(&self, ident: &Ident) -> String {
        self.normalize_table(ident)
    }

    fn normalize_table(&self, ident: &Ident) -> String {
        if ident.quoted {
            ident.value.clone()
        } else {
            ident.value.to_lowercase()
        }
    }

    fn column_matches(&self, reference: &Ident, defined: &str) -> bool {
        if reference.quoted {
            reference.value == defined
        } else {
            reference.value.to_lowercase() == defined
        }
    }
}

/// Ferrolap SQL dialect for the shared statement parser.
///
/// Use [parse_statements] to obtain the Ferrolap DDL payload and error kinds.
#[derive(Debug, Default)]
pub struct FerrolapDialect {
    // sqlparser's hook can return only its own AST and error types.
    // #274: the source location of the DDL's first token, not a parser index.
    ddl: RefCell<Option<(Location, Result<Ddl>)>>,
    show_table_status: RefCell<Option<(usize, ShowTableStatus)>>,
    show_load: RefCell<Option<(usize, Result<ShowLoad>)>>,
    show_external_catalogs: Cell<Option<usize>>,
    show_secrets: Cell<Option<usize>>,
    show_compute_nodes: Cell<Option<usize>>,
    parsing_ddl: Cell<bool>,
    tokenizing_show_like_pattern: Cell<bool>,
}

impl Dialect for FerrolapDialect {
    fn dialect(&self) -> TypeId {
        if self.parsing_ddl.get() {
            TypeId::of::<MySqlDialect>()
        } else {
            TypeId::of::<Self>()
        }
    }

    fn parse_statement(
        &self,
        parser: &mut Parser<'_>,
    ) -> Option<std::result::Result<Statement, ParserError>> {
        let start = parser.get_current_index();
        // S1-E9: intercept REPLACE INTO without switching to MySqlDialect.
        if is_replace_into(parser) {
            let replace_token = parser.next_token();
            return Some(match parser.parse_insert(replace_token) {
                Ok(Statement::Insert(mut insert)) => {
                    insert.replace_into = true;
                    Ok(Statement::Insert(insert))
                }
                Ok(other) => Ok(other),
                Err(error) => Err(error),
            });
        }
        if parser.parse_keywords(&[Keyword::SHOW, Keyword::TABLE, Keyword::STATUS]) {
            return Some(parse_show_table_status(self, parser, start));
        }
        if is_show_load(parser) {
            parser.next_token();
            parser.next_token();
            return Some(parse_show_load(self, parser, start));
        }
        if words_match_show_compute_nodes(parser) {
            self.show_compute_nodes.set(Some(start));
            return Some(Ok(Statement::ShowVariable {
                variable: vec![SqlIdent::new("COMPUTE"), SqlIdent::new("NODES")],
            }));
        }
        if parser.parse_keywords(&[Keyword::SHOW, Keyword::EXTERNAL, Keyword::CATALOGS])
            || words_match_show_external_catalogs(parser)
        {
            self.show_external_catalogs.set(Some(start));
            return Some(Ok(Statement::ShowVariable {
                variable: vec![SqlIdent::new("EXTERNAL"), SqlIdent::new("CATALOGS")],
            }));
        }
        if words_match_show_secrets(parser) {
            self.show_secrets.set(Some(start));
            return Some(Ok(Statement::ShowVariable {
                variable: vec![SqlIdent::new("SECRETS")],
            }));
        }
        if parser.parse_keywords(&[Keyword::SHOW, Keyword::VARIABLES]) {
            return Some(parse_show_variables(parser, false, false));
        }
        if parser.parse_keywords(&[Keyword::SHOW, Keyword::SESSION, Keyword::VARIABLES]) {
            return Some(parse_show_variables(parser, true, false));
        }
        if parser.parse_keywords(&[Keyword::SHOW, Keyword::GLOBAL, Keyword::VARIABLES]) {
            return Some(parse_show_variables(parser, false, true));
        }
        // #274: get_current_index() names the previously consumed token, so a
        // DDL right after EXPLAIN reports the same index as the statement
        // start. The location of the DDL keyword itself tells top-level DDL
        // apart from DDL nested behind EXPLAIN, DESC or DESCRIBE.
        let ddl_location = parser.peek_token_ref().span.start;
        // Reuse MySQL column and constraint parsing inside the intercepted DDL.
        let was_parsing_ddl = self.parsing_ddl.replace(true);
        let parsed = ddl::parse(parser);
        self.parsing_ddl.set(was_parsing_ddl);
        Some(match parsed? {
            Ok((ast, ddl)) => {
                self.ddl.replace(Some((ddl_location, Ok(ddl))));
                Ok(ast)
            }
            Err(ddl::DdlError::Syntax(error)) => Err(error),
            Err(ddl::DdlError::Validation(error)) => {
                let parser_error = ParserError::ParserError(error.message().to_owned());
                self.ddl.replace(Some((ddl_location, Err(error))));
                Err(parser_error)
            }
        })
    }

    fn parse_prefix(
        &self,
        parser: &mut Parser<'_>,
    ) -> Option<std::result::Result<Expr, ParserError>> {
        if !parser.parse_keyword(Keyword::INTERVAL) {
            return None;
        }
        Some(parser.parse_interval().map(|mut expr| {
            // sqlparser recognizes the simple qualifiers. Consume MySQL's
            // compound qualifiers when no simple qualifier was present.
            if let Expr::Interval(interval) = &mut expr
                && interval.leading_field.is_none()
                && let Token::Word(word) = &parser.peek_token_ref().token
                && word.quote_style.is_none()
            {
                let unit = word.value.to_ascii_uppercase();
                if matches!(
                    unit.as_str(),
                    "SECOND_MICROSECOND"
                        | "MINUTE_MICROSECOND"
                        | "MINUTE_SECOND"
                        | "HOUR_MICROSECOND"
                        | "HOUR_SECOND"
                        | "HOUR_MINUTE"
                        | "DAY_MICROSECOND"
                        | "DAY_SECOND"
                        | "DAY_MINUTE"
                        | "DAY_HOUR"
                        | "YEAR_MONTH"
                ) {
                    parser.next_token();
                    interval.leading_field = Some(DateTimeField::Custom(SqlIdent::new(unit)));
                }
            }
            expr
        }))
    }

    fn supports_string_literal_backslash_escape(&self) -> bool {
        self.tokenizing_show_like_pattern.get()
    }

    fn ignores_wildcard_escapes(&self) -> bool {
        self.tokenizing_show_like_pattern.get()
    }

    fn supports_set_names(&self) -> bool {
        true
    }

    fn supports_limit_comma(&self) -> bool {
        // LIMIT <offset>, <count>. Design: query-engine.md — non-DDL
        // statements follow the MySQL dialect rules.
        true
    }

    fn supports_table_versioning(&self) -> bool {
        // M9-3B: FOR SYSTEM_TIME AS OF / TIMESTAMP AS OF / VERSION AS OF.
        true
    }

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

fn is_replace_into(parser: &Parser<'_>) -> bool {
    matches!(
        &parser.peek_token_ref().token,
        Token::Word(word) if word.keyword == Keyword::REPLACE
    ) && matches!(
        &parser.peek_nth_token_ref(1).token,
        Token::Word(word) if word.keyword == Keyword::INTO
    )
}

fn parse_show_variables(
    parser: &mut Parser<'_>,
    session: bool,
    global: bool,
) -> std::result::Result<Statement, ParserError> {
    let filter = if parser.parse_keyword(Keyword::LIKE) {
        Some(ShowStatementFilter::Like(parser.parse_literal_string()?))
    } else {
        parser.parse_show_statement_filter()?
    };
    Ok(Statement::ShowVariables {
        filter,
        global,
        session,
    })
}

fn words_match_show_secrets(parser: &mut Parser<'_>) -> bool {
    let is_show = matches!(&parser.peek_nth_token_ref(0).token,
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("SHOW"));
    let is_secrets = matches!(&parser.peek_nth_token_ref(1).token,
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("SECRETS"));
    if is_show && is_secrets {
        parser.next_token();
        parser.next_token();
        true
    } else {
        false
    }
}

fn words_match_show_compute_nodes(parser: &mut Parser<'_>) -> bool {
    // `NODES` is not a sqlparser keyword, so match the three unquoted words.
    if !(unquoted_word(parser, 0, "SHOW")
        && unquoted_word(parser, 1, "COMPUTE")
        && unquoted_word(parser, 2, "NODES"))
    {
        return false;
    }
    parser.next_token();
    parser.next_token();
    parser.next_token();
    true
}

fn unquoted_word(parser: &Parser<'_>, offset: usize, expected: &str) -> bool {
    matches!(
        &parser.peek_nth_token_ref(offset).token,
        Token::Word(word)
            if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(expected)
    )
}

fn words_match_show_external_catalogs(_parser: &mut Parser<'_>) -> bool {
    // Fallback if Keyword::CATALOGS is unavailable in this sqlparser version.
    false
}
fn is_show_load(parser: &Parser<'_>) -> bool {
    matches!(
        &parser.peek_token_ref().token,
        Token::Word(word) if word.keyword == Keyword::SHOW
    ) && matches!(
        &parser.peek_nth_token_ref(1).token,
        Token::Word(word) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("LOAD")
    )
}

fn parse_show_load(
    dialect: &FerrolapDialect,
    parser: &mut Parser<'_>,
    start: usize,
) -> std::result::Result<Statement, ParserError> {
    let database = if parser
        .parse_one_of_keywords(&[Keyword::FROM, Keyword::IN])
        .is_some()
    {
        Some(parser.parse_object_name(false)?)
    } else {
        None
    };
    let label = if parser.parse_keyword(Keyword::WHERE) {
        let expr = parser.parse_expr()?;
        match extract_show_load_label(expr) {
            Ok(label) => Some(label),
            Err(error) => {
                let parser_error = ParserError::ParserError(error.message().to_owned());
                dialect.show_load.replace(Some((start, Err(error))));
                return Err(parser_error);
            }
        }
    } else if parser.parse_keyword(Keyword::LIKE) {
        let error = Error::unsupported("SHOW LOAD only supports WHERE LABEL = '<label>'");
        let parser_error = ParserError::ParserError(error.message().to_owned());
        dialect.show_load.replace(Some((start, Err(error))));
        return Err(parser_error);
    } else {
        None
    };
    dialect
        .show_load
        .replace(Some((start, Ok(ShowLoad { database, label }))));
    // Placeholder only; parse_statements replaces it with ParsedStatement::ShowLoad.
    Ok(Statement::ShowVariable {
        variable: vec![SqlIdent::new("LOAD")],
    })
}

fn extract_show_load_label(expr: Expr) -> Result<String> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = expr
    else {
        return Err(Error::unsupported(
            "SHOW LOAD only supports WHERE LABEL = '<label>'",
        ));
    };
    let Expr::Identifier(ident) = *left else {
        return Err(Error::unsupported(
            "SHOW LOAD only supports WHERE LABEL = '<label>'",
        ));
    };
    if !ident.value.eq_ignore_ascii_case("label") {
        return Err(Error::unsupported(
            "SHOW LOAD only supports WHERE LABEL = '<label>'",
        ));
    }
    match *right {
        Expr::Value(value) => match value.value {
            Value::SingleQuotedString(label) | Value::DoubleQuotedString(label) => Ok(label),
            _ => Err(Error::unsupported(
                "SHOW LOAD only supports WHERE LABEL = '<label>'",
            )),
        },
        _ => Err(Error::unsupported(
            "SHOW LOAD only supports WHERE LABEL = '<label>'",
        )),
    }
}

/// Maximum byte length of an `INSERT ... WITH LABEL` transaction label.
pub const MAX_INSERT_LABEL_LEN: usize = 128;

/// Validates a label supplied to `INSERT INTO ... WITH LABEL`.
///
/// Labels must be non-empty, at most 128 bytes long, and contain only ASCII
/// letters, digits, `_`, `-`, or `.`.
pub fn validate_insert_label(label: &str) -> Result<()> {
    if label.is_empty() {
        return Err(Error::invalid_argument("INSERT label must not be empty"));
    }
    if label.len() > MAX_INSERT_LABEL_LEN {
        return Err(Error::invalid_argument(format!(
            "INSERT label exceeds maximum length of {MAX_INSERT_LABEL_LEN} bytes"
        )));
    }
    if !label
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(Error::invalid_argument(
            "INSERT label may contain only ASCII letters, digits, '_', '-', and '.'",
        ));
    }
    Ok(())
}

type StrippedInsertLabels = (Vec<TokenWithSpan>, Vec<(usize, String)>);

fn strip_insert_labels(tokens: Vec<TokenWithSpan>) -> Result<StrippedInsertLabels> {
    let mut non_ws: Vec<usize> = Vec::new();
    for (idx, tok) in tokens.iter().enumerate() {
        if !matches!(tok.token, Token::Whitespace(_)) {
            non_ws.push(idx);
        }
    }

    let mut remove_indices = Vec::new();
    let mut labels = Vec::new();
    let mut stmt_index = 0usize;
    let mut pos = 0usize;
    let mut depth = 0usize;

    while pos < non_ws.len() {
        let first_tok = &tokens[non_ws[pos]].token;
        if matches!(first_tok, Token::SemiColon | Token::EOF) {
            pos += 1;
            continue;
        }
        // Check whether this statement begins with:
        // INSERT INTO <object_name> WITH LABEL <ident_or_string>
        if matches!(
            first_tok,
            Token::Word(w) if w.keyword == Keyword::INSERT
        ) && pos + 1 < non_ws.len()
            && matches!(
                &tokens[non_ws[pos + 1]].token,
                Token::Word(w) if w.keyword == Keyword::INTO
            )
        {
            let mut cur = pos + 2;
            if cur < non_ws.len() && matches!(&tokens[non_ws[cur]].token, Token::Word(_)) {
                cur += 1;
                while cur + 1 < non_ws.len()
                    && matches!(&tokens[non_ws[cur]].token, Token::Period)
                    && matches!(&tokens[non_ws[cur + 1]].token, Token::Word(_))
                {
                    cur += 2;
                }
                if cur + 1 < non_ws.len()
                    && matches!(
                        &tokens[non_ws[cur]].token,
                        Token::Word(w) if w.keyword == Keyword::WITH
                    )
                    && matches!(
                        &tokens[non_ws[cur + 1]].token,
                        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("LABEL")
                    )
                {
                    // Avoid misclassifying a CTE literally named `label`:
                    // `INSERT INTO t WITH label AS (...) SELECT ...`
                    let is_cte = cur + 2 < non_ws.len()
                        && matches!(
                            &tokens[non_ws[cur + 2]].token,
                            Token::Word(w) if w.keyword == Keyword::AS
                        );
                    if !is_cte {
                        if cur + 2 >= non_ws.len() {
                            return Err(Error::parse(
                                "expected label identifier or string after WITH LABEL",
                            ));
                        }
                        let label = match &tokens[non_ws[cur + 2]].token {
                            Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => {
                                s.clone()
                            }
                            Token::Word(w)
                                if !(w.quote_style.is_none()
                                    && matches!(
                                        w.keyword,
                                        Keyword::VALUES
                                            | Keyword::SELECT
                                            | Keyword::WITH
                                            | Keyword::DEFAULT
                                            | Keyword::INTO
                                            | Keyword::FROM
                                    )) =>
                            {
                                w.value.clone()
                            }
                            other => {
                                return Err(Error::parse(format!(
                                    "expected label identifier or string after WITH LABEL, found {other}"
                                )));
                            }
                        };
                        validate_insert_label(&label)?;
                        remove_indices.push(non_ws[cur]);
                        remove_indices.push(non_ws[cur + 1]);
                        remove_indices.push(non_ws[cur + 2]);
                        labels.push((stmt_index, label));
                    }
                }
            }
        }

        // Advance to the next top-level semicolon or EOF.
        while pos < non_ws.len() {
            match &tokens[non_ws[pos]].token {
                Token::LParen => depth = depth.saturating_add(1),
                Token::RParen => depth = depth.saturating_sub(1),
                Token::SemiColon if depth == 0 => {
                    pos += 1;
                    break;
                }
                Token::EOF => {
                    pos += 1;
                    break;
                }
                _ => {}
            }
            pos += 1;
        }
        stmt_index += 1;
    }

    if remove_indices.is_empty() {
        return Ok((tokens, labels));
    }

    let mut drop_iter = remove_indices.into_iter().peekable();
    let filtered = tokens
        .into_iter()
        .enumerate()
        .filter_map(|(idx, tok)| {
            if drop_iter.peek() == Some(&idx) {
                drop_iter.next();
                None
            } else {
                Some(tok)
            }
        })
        .collect();
    Ok((filtered, labels))
}

fn parse_show_table_status(
    dialect: &FerrolapDialect,
    parser: &mut Parser<'_>,
    start: usize,
) -> std::result::Result<Statement, ParserError> {
    let database = if parser
        .parse_one_of_keywords(&[Keyword::FROM, Keyword::IN])
        .is_some()
    {
        Some(parser.parse_object_name(false)?)
    } else {
        None
    };
    let like = if parser.parse_keyword(Keyword::LIKE) {
        Some(parser.parse_literal_string()?)
    } else {
        None
    };
    dialect
        .show_table_status
        .replace(Some((start, ShowTableStatus { database, like })));
    // Placeholder only; parse_statements replaces it with ParsedStatement::ShowTableStatus.
    Ok(Statement::ShowVariable {
        variable: vec![SqlIdent::new("TABLE"), SqlIdent::new("STATUS")],
    })
}

fn tokenize_sql_partial(
    dialect: &FerrolapDialect,
    sql: &str,
) -> (Vec<TokenWithSpan>, Option<TokenizerError>) {
    enum Prefix {
        Start,
        Show,
        Scope,
        Variables,
        Like,
        Other,
    }

    let mut prefix = Prefix::Start;
    let mut tokens = Vec::new();
    // The mapper runs before the tokenizer reads the next token, so comments
    // and whitespace can be skipped without scanning the SQL text ourselves.
    let result = Tokenizer::new(dialect, sql).tokenize_with_location_into_buf_with_mapper(
        &mut tokens,
        |token| {
            let keyword = match &token.token {
                Token::Whitespace(_) => return token,
                Token::SemiColon => {
                    prefix = Prefix::Start;
                    dialect.tokenizing_show_like_pattern.set(false);
                    return token;
                }
                Token::Word(word) => word.keyword,
                _ => Keyword::NoKeyword,
            };
            prefix = match (&prefix, keyword) {
                (Prefix::Start, Keyword::SHOW) => Prefix::Show,
                (Prefix::Show, Keyword::SESSION | Keyword::GLOBAL) => Prefix::Scope,
                (Prefix::Show | Prefix::Scope, Keyword::VARIABLES) => Prefix::Variables,
                (Prefix::Variables, Keyword::LIKE) => Prefix::Like,
                _ => Prefix::Other,
            };
            dialect
                .tokenizing_show_like_pattern
                .set(matches!(prefix, Prefix::Like));
            token
        },
    );
    dialect.tokenizing_show_like_pattern.set(false);
    (tokens, result.err())
}

fn tokenize_sql(
    dialect: &FerrolapDialect,
    sql: &str,
) -> std::result::Result<Vec<TokenWithSpan>, TokenizerError> {
    let (tokens, error) = tokenize_sql_partial(dialect, sql);
    match error {
        Some(error) => Err(error),
        None => Ok(tokens),
    }
}

/// Parsed `SHOW TABLE STATUS` (session builds the MySQL column shape).
///
/// sqlparser 0.62 folds this into `ShowVariable` and drops the `LIKE` string,
/// so the dialect captures FROM/IN and LIKE here instead.
#[derive(Clone, Debug, PartialEq)]
pub struct ShowTableStatus {
    /// Optional database from `FROM` / `IN`. Absent means the session database.
    pub database: Option<ObjectName>,
    /// Optional `LIKE` pattern over table names.
    pub like: Option<String>,
}

/// Parsed `SHOW LOAD [FROM|IN db] [WHERE LABEL = '<label>']`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShowLoad {
    /// Optional database from `FROM` / `IN`. Absent means the session database.
    pub database: Option<ObjectName>,
    /// Optional exact label filter from `WHERE LABEL = '<label>'`.
    pub label: Option<String>,
}

/// A Ferrolap DDL statement or a statement handled by the shared SQL parser.
#[derive(Debug, PartialEq)]
pub enum ParsedStatement {
    /// Validated catalog and storage operation.
    Ddl(Ddl),
    /// `SHOW TABLE STATUS [FROM|IN db] [LIKE 'pattern']`.
    ShowTableStatus(ShowTableStatus),
    /// `SHOW EXTERNAL CATALOGS`.
    ShowExternalCatalogs,
    /// `SHOW LOAD [FROM|IN db] [WHERE LABEL = '<label>']`.
    ShowLoad(ShowLoad),
    /// `INSERT INTO ... WITH LABEL <label> ...`.
    InsertWithLabel {
        /// Parsed `INSERT` AST.
        insert: Box<Insert>,
        /// Validated transaction label.
        label: String,
    },
    /// `SHOW SECRETS`.
    ShowSecrets,
    /// Routine Load DDL or SHOW statement.
    RoutineLoad(RoutineLoadStmt),
    /// `SHOW COMPUTE NODES`.
    ShowComputeNodes,
    /// A statement using sqlparser's standard AST.
    Sql(Box<Statement>),
}

/// Parses SQL text into statements, validating the Ferrolap DDL subset.
pub fn parse_statements(sql: &str) -> Result<Vec<ParsedStatement>> {
    let dialect = FerrolapDialect::default();
    let tokens = tokenize_sql(&dialect, sql)
        .map_err(|error| Error::parse(ParserError::from(error).to_string()))?;
    let (tokens, insert_labels) = strip_insert_labels(tokens)?;
    let mut label_iter = insert_labels.into_iter().peekable();
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    let mut statements = Vec::new();
    loop {
        while parser.consume_token(&Token::SemiColon) {}
        if parser.peek_token_ref().token == Token::EOF {
            return Ok(statements);
        }
        let stmt_idx = statements.len();
        let insert_label = if label_iter.peek().is_some_and(|(idx, _)| *idx == stmt_idx) {
            label_iter.next().map(|(_, label)| label)
        } else {
            None
        };
        let start = parser.get_current_index();
        let start_location = parser.peek_token_ref().span.start;
        // #274 defense in depth: EXPLAIN, DESC and DESCRIBE never run DDL.
        let explain_prefix = matches!(
            &parser.peek_token_ref().token,
            Token::Word(word)
                if word.quote_style.is_none()
                    && matches!(
                        word.keyword,
                        Keyword::EXPLAIN | Keyword::DESC | Keyword::DESCRIBE
                    )
        );
        if let Some(rl) = routine_load::try_parse_routine_load(&mut parser)? {
            statements.push(ParsedStatement::RoutineLoad(rl));
            if !matches!(parser.peek_token_ref().token, Token::SemiColon | Token::EOF) {
                let error = parser
                    .expected::<()>("end of statement", parser.peek_token())
                    .unwrap_err();
                return Err(Error::parse(error.to_string()));
            }
            continue;
        }
        let ast = parser.parse_statement();
        let show_external = dialect.show_external_catalogs.take();
        let show_load = dialect.show_load.take();
        let show_secrets = dialect.show_secrets.take();
        let show_compute = dialect.show_compute_nodes.take();
        let statement = match (
            dialect.ddl.take(),
            dialect.show_table_status.take(),
            show_external,
            show_load,
            show_secrets,
            show_compute,
        ) {
            (Some((at, ddl)), _, _, _, _, _) if at == start_location && !explain_prefix => {
                ParsedStatement::Ddl(ddl?)
            }
            (Some((_, Err(error))), _, _, _, _, _) => return Err(error),
            (Some((_, Ok(_))), _, _, _, _, _) => {
                return Err(Error::unsupported(
                    "nested Ferrolap DDL is unsupported in M2",
                ));
            }
            (_, Some((at, show)), _, _, _, _) if at == start => {
                ParsedStatement::ShowTableStatus(show)
            }
            (_, _, Some(at), _, _, _) if at == start => ParsedStatement::ShowExternalCatalogs,
            (_, _, _, Some((at, show)), _, _) if at == start => ParsedStatement::ShowLoad(show?),
            (_, _, _, Some((_, Err(error))), _, _) => return Err(error),
            (_, _, _, _, Some(at), _) if at == start => ParsedStatement::ShowSecrets,
            (_, _, _, _, _, Some(at)) if at == start => ParsedStatement::ShowComputeNodes,
            _ => {
                let ast = ast.map_err(|error| Error::parse(error.to_string()))?;
                ddl::validate_sql(&ast)?;
                if let Some(label) = insert_label {
                    let Statement::Insert(insert) = ast else {
                        return Err(Error::parse(
                            "WITH LABEL is only valid on INSERT INTO statements",
                        ));
                    };
                    ParsedStatement::InsertWithLabel {
                        insert: Box::new(insert),
                        label,
                    }
                } else {
                    ParsedStatement::Sql(Box::new(ast))
                }
            }
        };
        let secret_statement = matches!(
            &statement,
            ParsedStatement::Ddl(Ddl::CreateSecret { .. } | Ddl::DropSecret { .. })
        );
        statements.push(statement);
        if !matches!(parser.peek_token_ref().token, Token::SemiColon | Token::EOF) {
            let error = parser
                .expected::<()>("end of statement", parser.peek_token())
                .unwrap_err();
            if secret_statement {
                return Err(Error::parse(ddl::secret_syntax_message(&error.to_string())));
            }
            return Err(Error::parse(error.to_string()));
        }
    }
}

/// 查询指标用的语句类别。
///
/// 只看最后一条能解析出来的语句：`INSERT` 为 insert，查询和 `EXPLAIN` 为 select，
/// DDL 为 ddl。空文本、解析失败和其余语句为 other。
pub fn statement_kind(sql: &str) -> StmtKind {
    let Ok(mut statements) = parse_statements(sql) else {
        return StmtKind::Other;
    };
    let Some(statement) = statements.pop() else {
        return StmtKind::Other;
    };
    match statement {
        ParsedStatement::Ddl(_) => StmtKind::Ddl,
        ParsedStatement::RoutineLoad(RoutineLoadStmt::Show(_)) => StmtKind::Other,
        ParsedStatement::RoutineLoad(_) => StmtKind::Ddl,
        ParsedStatement::ShowTableStatus(_)
        | ParsedStatement::ShowExternalCatalogs
        | ParsedStatement::ShowLoad(_)
        | ParsedStatement::ShowSecrets
        | ParsedStatement::ShowComputeNodes => StmtKind::Other,
        ParsedStatement::InsertWithLabel { .. } => StmtKind::Insert,
        ParsedStatement::Sql(ast) => match ast.as_ref() {
            Statement::Insert(_) => StmtKind::Insert,
            Statement::Query(_) | Statement::Explain { .. } => StmtKind::Select,
            _ => StmtKind::Other,
        },
    }
}

/// 解析协议路径的 KILL，保留可能超出整数范围的十进制连接编号。
/// MySQL 方言的通用解析器拒绝 MUTATION，此处识别后交给协议会话返回 1235。
pub fn protocol_kill(sql: &str) -> Result<Option<(KillType, String)>> {
    if !sql
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("KILL"))
    {
        return Ok(None);
    }
    let dialect = FerrolapDialect::default();
    let tokens = tokenize_sql(&dialect, sql)
        .map_err(|error| Error::parse(ParserError::from(error).to_string()))?;
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    if !parser.parse_keyword(Keyword::KILL) {
        return Ok(None);
    }
    let mode = match parser.parse_one_of_keywords(&[
        Keyword::CONNECTION,
        Keyword::QUERY,
        Keyword::MUTATION,
    ]) {
        Some(Keyword::QUERY) => KillType::Query,
        Some(Keyword::MUTATION) => KillType::Mutation,
        _ => KillType::Connection,
    };
    let negative = parser.consume_token(&Token::Minus);
    let token = parser.next_token();
    let Token::Number(mut id, false) = token.token else {
        return Err(Error::parse("expected a decimal connection id"));
    };
    if !id.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::parse("expected a decimal connection id"));
    }
    if negative {
        id.insert(0, '-');
    }
    while parser.consume_token(&Token::SemiColon) {}
    if parser.peek_token_ref().token != Token::EOF {
        return Err(Error::parse("expected end of KILL statement"));
    }
    Ok(Some((mode, id)))
}

/// COM_QUERY 文本按顶层分号拆分的结果。
#[derive(Debug)]
pub struct SplitSql<'a> {
    /// 词法错误之前已经在顶层分号处完整结束的语句。
    pub statements: Vec<&'a str>,
    /// 与 statements 逐条对应的原始片段，保留空白和注释，排除分隔分号。
    pub originals: Vec<&'a str>,
    /// 后续片段上的词法错误（若有）。已拆出的语句不受影响。
    pub error: Option<Error>,
    /// 发生词法错误的原始片段。
    pub error_sql: Option<&'a str>,
}

/// 将 COM_QUERY 文本按顶层分号拆成多条语句。
///
/// 使用与 [`parse_statements`] 相同的 Ferrolap 词法器（含 `SHOW LIKE` 模式规则）。
/// 只在括号深度为零的分号处切开；引号、反引号与注释内的分号不会断开。
/// 只含空白或注释的片段会被跳过。单条语句末尾的分号仍只得到一条语句。
/// 词法失败时仍返回错误之前已经结束的语句。
pub fn split_statements(sql: &str) -> SplitSql<'_> {
    let dialect = FerrolapDialect::default();
    let (tokens, lex_error) = tokenize_sql_partial(&dialect, sql);
    let mut cursor = OffsetCursor::new(sql);
    let mut out = Vec::new();
    let mut originals = Vec::new();
    let mut segment_start = 0;
    let mut start = None;
    let mut end = None;
    let mut depth = 0usize;
    for token in tokens {
        match &token.token {
            Token::Whitespace(_) => {}
            Token::EOF => break,
            Token::LParen => {
                depth = depth.saturating_add(1);
                touch(&mut start, &mut end, &mut cursor, token.span);
            }
            Token::RParen => {
                depth = depth.saturating_sub(1);
                touch(&mut start, &mut end, &mut cursor, token.span);
            }
            Token::SemiColon if depth == 0 => {
                let separator = cursor.offset(token.span.start);
                if let (Some(s), Some(e)) = (start, end) {
                    out.push(&sql[s..e]);
                    originals.push(&sql[segment_start..separator]);
                }
                segment_start = separator + 1;
                start = None;
                end = None;
            }
            _ => touch(&mut start, &mut end, &mut cursor, token.span),
        }
    }
    // 词法错误发生在尚未被顶层分号结束的片段上，不能把半截语句当成已完成结果。
    if lex_error.is_none()
        && let (Some(s), Some(e)) = (start, end)
    {
        out.push(&sql[s..e]);
        originals.push(&sql[segment_start..]);
    }
    SplitSql {
        statements: out,
        originals,
        error_sql: lex_error.as_ref().map(|_| &sql[segment_start..]),
        error: lex_error.map(|error| Error::parse(ParserError::from(error).to_string())),
    }
}

fn touch(
    start: &mut Option<usize>,
    end: &mut Option<usize>,
    cursor: &mut OffsetCursor<'_>,
    span: sqlparser::tokenizer::Span,
) {
    let s = cursor.offset(span.start);
    let e = cursor.offset(span.end);
    if start.is_none() {
        *start = Some(s);
    }
    *end = Some(e);
}

/// 按 token 出现顺序向前扫描行/列，将位置转为字节偏移（线性）。
///
/// `Span.end` 按词法器示例视为开区间终点。
struct OffsetCursor<'a> {
    sql: &'a str,
    byte: usize,
    line: u64,
    column: u64,
}

impl<'a> OffsetCursor<'a> {
    fn new(sql: &'a str) -> Self {
        Self {
            sql,
            byte: 0,
            line: 1,
            column: 1,
        }
    }

    fn offset(&mut self, loc: sqlparser::tokenizer::Location) -> usize {
        if loc.line == 0 || loc.column == 0 {
            return 0;
        }
        while self.byte < self.sql.len() {
            if self.line == loc.line && self.column == loc.column {
                return self.byte;
            }
            if self.line > loc.line || (self.line == loc.line && self.column > loc.column) {
                break;
            }
            let ch = self.sql[self.byte..]
                .chars()
                .next()
                .expect("byte is in range");
            self.byte += ch.len_utf8();
            if ch == '\n' {
                self.line += 1;
                self.column = 1;
            } else {
                self.column += 1;
            }
        }
        self.byte
    }
}

/// Check a string literal against its VARCHAR character limit.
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
    fn show_table_status_keeps_from_and_like() {
        let statements =
            parse_statements(r#"SHOW TABLE STATUS FROM `m7_gui_smoke` LIKE 'orders'"#).unwrap();
        assert_eq!(statements.len(), 1);
        let ParsedStatement::ShowTableStatus(show) = &statements[0] else {
            panic!("expected ShowTableStatus, got {:?}", statements[0]);
        };
        let db = show.database.as_ref().expect("FROM database");
        assert_eq!(db.0.len(), 1);
        assert_eq!(db.0[0].as_ident().unwrap().value, "m7_gui_smoke");
        assert_eq!(show.like.as_deref(), Some("orders"));

        let bare = parse_statements("SHOW TABLE STATUS").unwrap();
        let ParsedStatement::ShowTableStatus(show) = &bare[0] else {
            panic!("expected ShowTableStatus");
        };
        assert!(show.database.is_none());
        assert!(show.like.is_none());

        let from_only = parse_statements("SHOW TABLE STATUS IN app").unwrap();
        let ParsedStatement::ShowTableStatus(show) = &from_only[0] else {
            panic!("expected ShowTableStatus");
        };
        assert_eq!(
            show.database.as_ref().unwrap().0[0]
                .as_ident()
                .unwrap()
                .value,
            "app"
        );
        assert!(show.like.is_none());
    }

    #[test]
    fn show_like_escapes_are_scoped_to_the_pattern_token() {
        let select = parse_statements(r"SELECT 'a\b'").unwrap();
        let statements = parse_statements(
            r#"SELECT 'a\b'; SHOW /* scope */ GLOBAL VARIABLES LIKE /* pattern */ "auto\"commit"; SELECT 'a\b'"#,
        )
        .unwrap();
        assert_eq!(&statements[..1], &select);
        let ParsedStatement::Sql(show) = &statements[1] else {
            panic!("expected SHOW VARIABLES");
        };
        assert!(matches!(
            show.as_ref(),
            Statement::ShowVariables {
                filter: Some(ShowStatementFilter::Like(pattern)),
                global: true,
                ..
            } if pattern == "auto\"commit"
        ));
        assert_eq!(&statements[2..], &select);
        assert!(parse_statements(r"SELECT 'auto\'commit'").is_err());
    }

    // MVP §6.8 is spelled section_6_8 in Rust test names.
    #[test]
    fn section_6_8_mysql_database_names_are_case_sensitive() {
        for ident in [Ident::unquoted("Db1"), Ident::quoted("Db1")] {
            assert_eq!(MySqlPolicy.normalize_database(&ident), "Db1");
        }
        assert_eq!(
            MySqlPolicy.normalize_database(&Ident::unquoted("db1")),
            "db1"
        );
    }

    #[test]
    fn section_6_8_mysql_table_names_are_case_sensitive() {
        for ident in [Ident::unquoted("Orders"), Ident::quoted("Orders")] {
            assert_eq!(MySqlPolicy.normalize_table(&ident), "Orders");
        }
        assert_eq!(
            MySqlPolicy.normalize_table(&Ident::unquoted("orders")),
            "orders"
        );
    }

    #[test]
    fn section_6_8_mysql_columns_and_aliases_ignore_case_and_quotes() {
        for reference in [Ident::unquoted("FOO"), Ident::quoted("FOO")] {
            assert!(MySqlPolicy.column_matches(&reference, "Foo"));
            assert!(!MySqlPolicy.column_matches(&reference, "Food"));
        }
    }

    #[test]
    fn section_6_8_sqlparser_conversion_preserves_quoting_and_spelling() {
        for (sql, expected) in [
            ("Foo", Ident::unquoted("Foo")),
            ("`Order ID`", Ident::quoted("Order ID")),
            ("`SELECT`", Ident::quoted("SELECT")),
            ("`列名`", Ident::quoted("列名")),
            ("`a``b`", Ident::quoted("a`b")),
        ] {
            let parsed = Parser::new(&FerrolapDialect::default())
                .try_with_sql(sql)
                .unwrap()
                .parse_identifier()
                .unwrap();
            assert_eq!(Ident::from(&parsed), expected);
        }

        let dialect = sqlparser::dialect::PostgreSqlDialect {};
        let parsed = Parser::new(&dialect)
            .try_with_sql("\"Foo\"")
            .unwrap()
            .parse_identifier()
            .unwrap();
        assert_eq!(Ident::from(&parsed), Ident::quoted("Foo"));
    }

    #[test]
    fn section_6_8_pg_quoted_database_and_table_names_keep_case() {
        for (ident, expected) in [
            (Ident::unquoted("FÓO"), "fóo"),
            (Ident::quoted("FÓO"), "FÓO"),
        ] {
            assert_eq!(PgPolicy.normalize_database(&ident), expected);
            assert_eq!(PgPolicy.normalize_table(&ident), expected);
        }
    }

    #[test]
    fn section_6_8_pg_columns_match_catalog_names_after_reference_normalization() {
        assert!(PgPolicy.column_matches(&Ident::unquoted("Foo"), "foo"));
        assert!(!PgPolicy.column_matches(&Ident::unquoted("foo"), "Foo"));
        assert!(PgPolicy.column_matches(&Ident::quoted("Foo"), "Foo"));
        assert!(!PgPolicy.column_matches(&Ident::quoted("Foo"), "foo"));
    }

    #[test]
    fn section_6_8_unicode_column_folding_through_trait_objects() {
        let mysql: &dyn IdentifierPolicy = &MySqlPolicy;
        for (reference, defined) in [
            ("É", "é"),
            ("ß", "SS"),
            ("Σ", "σ"),
            ("Σ", "ς"),
            ("σ", "ς"),
            ("ΟΣ", "Οσ"),
        ] {
            assert!(mysql.column_matches(&Ident::unquoted(reference), defined));
        }
        assert!(mysql.column_matches(&Ident::quoted("ß"), "SS"));
        for policy in [&MySqlPolicy as &dyn IdentifierPolicy, &PgPolicy] {
            assert!(!policy.column_matches(&Ident::unquoted("é"), "e"));
            assert_eq!(policy.normalize_database(&Ident::quoted("Db")), "Db");
            assert_eq!(policy.normalize_table(&Ident::quoted("Tbl")), "Tbl");
        }
        assert!(!PgPolicy.column_matches(&Ident::quoted("ß"), "SS"));
    }

    #[test]
    fn mysql_unicode_folding_approximation_boundaries() {
        // 冻结列名折叠的等价边界。升级工具链若改变结果，须先单独裁定。
        assert!(!MySqlPolicy.column_matches(&Ident::unquoted("ẞ"), "ß"));
        assert!(MySqlPolicy.column_matches(&Ident::unquoted("I"), "ı"));
        assert!(MySqlPolicy.column_matches(&Ident::unquoted("i"), "ı"));
        assert!(!MySqlPolicy.column_matches(&Ident::unquoted("İ"), "i"));
        assert!(MySqlPolicy.column_matches(&Ident::unquoted("İ"), "i\u{307}"));
        assert!(!MySqlPolicy.column_matches(&Ident::unquoted("é"), "e\u{301}"));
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

    fn split_ok(sql: &str) -> Vec<&str> {
        let split = split_statements(sql);
        assert!(split.error.is_none(), "{sql:?}: {:?}", split.error);
        split.statements
    }

    #[test]
    fn split_statements_keeps_a_trailing_semicolon_as_one_statement() {
        assert_eq!(split_ok("SELECT 1"), vec!["SELECT 1"]);
        assert_eq!(split_ok("SELECT 1;"), vec!["SELECT 1"]);
        assert_eq!(split_ok("  SELECT 1 ;  "), vec!["SELECT 1"]);
        assert_eq!(split_ok("SELECT 1; SELECT 2"), vec!["SELECT 1", "SELECT 2"]);
        assert_eq!(
            split_ok("SELECT 1; ; SELECT 2;"),
            vec!["SELECT 1", "SELECT 2"]
        );
    }

    #[test]
    fn split_statements_does_not_split_on_quoted_or_commented_semicolons() {
        assert_eq!(
            split_ok("SELECT 'a;b'; SELECT 2"),
            vec!["SELECT 'a;b'", "SELECT 2"]
        );
        assert_eq!(split_ok("SELECT 1 FROM `t;x`"), vec!["SELECT 1 FROM `t;x`"]);
        assert_eq!(
            split_ok("SELECT /* ; */ 1; SELECT 2"),
            vec!["SELECT /* ; */ 1", "SELECT 2"]
        );
        assert_eq!(
            split_ok(r#"SHOW VARIABLES LIKE 'a;b'"#),
            vec![r#"SHOW VARIABLES LIKE 'a;b'"#]
        );
        assert_eq!(
            split_ok(r#"SHOW VARIABLES LIKE 'a;b'; SELECT 1"#),
            vec![r#"SHOW VARIABLES LIKE 'a;b'"#, "SELECT 1"]
        );
        assert_eq!(split_ok("SELECT '中;文'"), vec!["SELECT '中;文'"]);
    }

    #[test]
    fn split_statements_skips_comment_only_segments_and_keeps_statements_before_a_lex_error() {
        assert!(split_ok("  ;  /* x */  ").is_empty());
        assert!(split_ok("-- only comment").is_empty());
        let first = split_statements("SELECT 'unterminated");
        assert!(first.statements.is_empty());
        assert!(first.error.is_some());
        let partial = split_statements("SELECT 1; SELECT 'unterminated");
        assert_eq!(partial.statements, vec!["SELECT 1"]);
        assert!(partial.error.is_some());
        assert_eq!(split_ok("SELECT (1; 2)"), vec!["SELECT (1; 2)"]);
    }

    #[test]
    fn statement_kind_uses_the_last_parsed_statement() {
        use ferrolap_common::StmtKind;

        assert_eq!(statement_kind("SELECT 1"), StmtKind::Select);
        assert_eq!(statement_kind("EXPLAIN SELECT 1"), StmtKind::Select);
        assert_eq!(statement_kind("INSERT INTO t VALUES (1)"), StmtKind::Insert);
        assert_eq!(statement_kind("CREATE DATABASE d"), StmtKind::Ddl);
        assert_eq!(statement_kind("KILL QUERY 1"), StmtKind::Other);
        assert_eq!(statement_kind("not sql"), StmtKind::Other);
        assert_eq!(statement_kind("   ;  ; "), StmtKind::Other);
        assert_eq!(
            statement_kind("SELECT 1; INSERT INTO t VALUES (1)"),
            StmtKind::Insert
        );
    }

    #[test]
    fn parses_table_version_clauses() {
        use sqlparser::ast::{Query, SetExpr, Statement, TableFactor, TableVersion};

        fn table_version(sql: &str) -> TableVersion {
            let statements = parse_statements(sql).unwrap();
            assert_eq!(statements.len(), 1);
            let ParsedStatement::Sql(stmt) = &statements[0] else {
                panic!("expected SQL statement");
            };
            let Statement::Query(query) = stmt.as_ref() else {
                panic!("expected query");
            };
            let Query { body, .. } = query.as_ref();
            let SetExpr::Select(select) = body.as_ref() else {
                panic!("expected select");
            };
            let TableFactor::Table {
                version: Some(version),
                ..
            } = &select.from[0].relation
            else {
                panic!("expected table version clause");
            };
            version.clone()
        }

        assert!(matches!(
            table_version("SELECT * FROM t VERSION AS OF 10"),
            TableVersion::VersionAsOf(_)
        ));
        assert!(matches!(
            table_version("SELECT * FROM t FOR SYSTEM_TIME AS OF 1000"),
            TableVersion::ForSystemTimeAsOf(_)
        ));
        assert!(matches!(
            table_version("SELECT * FROM t TIMESTAMP AS OF 1000"),
            TableVersion::TimestampAsOf(_)
        ));
    }

    #[test]
    fn parses_mysql_limit_offset_comma() {
        let statements = parse_statements("SELECT 1 LIMIT 0, 200").unwrap();
        assert_eq!(statements.len(), 1);
        let ParsedStatement::Sql(statement) = &statements[0] else {
            panic!("expected SQL statement");
        };
        let Statement::Query(query) = statement.as_ref() else {
            panic!("expected Query");
        };
        assert!(
            matches!(
                query.limit_clause,
                Some(sqlparser::ast::LimitClause::OffsetCommaLimit { .. })
            ),
            "expected LIMIT <offset>, <count>, got {:?}",
            query.limit_clause
        );
        // Existing LIMIT forms still parse.
        parse_statements("SELECT 1 LIMIT 200").unwrap();
        parse_statements("SELECT 1 LIMIT 200 OFFSET 0").unwrap();
    }

    #[test]
    fn replace_into_parses_with_replace_into_flag() {
        let mut statements = parse_statements("REPLACE INTO t VALUES (1, 'a')").unwrap();
        assert_eq!(statements.len(), 1);
        let ParsedStatement::Sql(ast) = statements.pop().unwrap() else {
            panic!("expected SQL statement");
        };
        match ast.as_ref() {
            Statement::Insert(insert) => assert!(insert.replace_into, "{insert:?}"),
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    #[test]
    fn insert_ignore_and_bare_replace_still_fail_to_parse() {
        let err = parse_statements("INSERT IGNORE INTO t VALUES (1)").unwrap_err();
        assert!(
            matches!(err.kind(), ferrolap_common::ErrorKind::Parse),
            "{err}"
        );
        let err = parse_statements("REPLACE t VALUES (1)").unwrap_err();
        assert!(
            matches!(err.kind(), ferrolap_common::ErrorKind::Parse),
            "{err}"
        );
    }

    #[test]
    fn parses_insert_with_label_variants() {
        let stmts =
            parse_statements("INSERT INTO d.t WITH LABEL batch_001 VALUES (1, 'a')").unwrap();
        assert_eq!(stmts.len(), 1);
        match &stmts[0] {
            ParsedStatement::InsertWithLabel { insert, label } => {
                assert_eq!(label, "batch_001");
                assert!(insert.columns.is_empty());
                assert!(insert.source.is_some());
            }
            other => panic!("expected InsertWithLabel, got {other:?}"),
        }
        assert_eq!(
            statement_kind("INSERT INTO d.t WITH LABEL batch_001 VALUES (1, 'a')"),
            StmtKind::Insert
        );

        let stmts =
            parse_statements("INSERT INTO t WITH LABEL 'batch-001.v2' (id, name) SELECT 1, 'a'")
                .unwrap();
        match &stmts[0] {
            ParsedStatement::InsertWithLabel { insert, label } => {
                assert_eq!(label, "batch-001.v2");
                assert_eq!(insert.columns.len(), 2);
            }
            other => panic!("expected InsertWithLabel, got {other:?}"),
        }

        // CTE named `label` is not misparsed as WITH LABEL.
        let stmts =
            parse_statements("INSERT INTO t WITH label AS (SELECT 1 AS id) SELECT id FROM label")
                .unwrap();
        assert!(matches!(stmts[0], ParsedStatement::Sql(_)));
    }

    #[test]
    fn validates_insert_with_label_rules() {
        for bad in [
            "INSERT INTO t WITH LABEL '' VALUES (1)",
            "INSERT INTO t WITH LABEL 'bad label' VALUES (1)",
            "INSERT INTO t WITH LABEL 'a/b' VALUES (1)",
            "INSERT INTO t WITH LABEL '中文' VALUES (1)",
        ] {
            let err = parse_statements(bad).unwrap_err();
            assert_eq!(
                err.kind(),
                &ferrolap_common::ErrorKind::InvalidArgument,
                "{bad}: {err}"
            );
        }
        let max_ok = "a".repeat(MAX_INSERT_LABEL_LEN);
        assert!(
            parse_statements(&format!("INSERT INTO t WITH LABEL '{max_ok}' VALUES (1)")).is_ok()
        );
        let too_long = "a".repeat(MAX_INSERT_LABEL_LEN + 1);
        let err = parse_statements(&format!("INSERT INTO t WITH LABEL '{too_long}' VALUES (1)"))
            .unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::InvalidArgument);

        let missing = parse_statements("INSERT INTO t WITH LABEL VALUES (1)").unwrap_err();
        assert_eq!(missing.kind(), &ferrolap_common::ErrorKind::Parse);
    }

    #[test]
    fn parses_show_load_and_rejects_unsupported_where() {
        let stmts = parse_statements("SHOW LOAD").unwrap();
        assert_eq!(
            stmts,
            vec![ParsedStatement::ShowLoad(ShowLoad {
                database: None,
                label: None,
            })]
        );
        assert_eq!(statement_kind("SHOW LOAD"), StmtKind::Other);

        let stmts = parse_statements("SHOW LOAD FROM d WHERE LABEL = 'batch_001'").unwrap();
        match &stmts[0] {
            ParsedStatement::ShowLoad(show) => {
                assert_eq!(show.database.as_ref().unwrap().to_string(), "d");
                assert_eq!(show.label.as_deref(), Some("batch_001"));
            }
            other => panic!("expected ShowLoad, got {other:?}"),
        }

        let stmts = parse_statements("show load in my_db where label = 'b-1.2'").unwrap();
        match &stmts[0] {
            ParsedStatement::ShowLoad(show) => {
                assert_eq!(show.database.as_ref().unwrap().to_string(), "my_db");
                assert_eq!(show.label.as_deref(), Some("b-1.2"));
            }
            other => panic!("expected ShowLoad, got {other:?}"),
        }

        for unsupported in [
            "SHOW LOAD FROM d WHERE LABEL LIKE 'batch%'",
            "SHOW LOAD FROM d WHERE LABEL = 'a' AND STATE = 'VISIBLE'",
            "SHOW LOAD FROM d WHERE STATE = 'VISIBLE'",
            "SHOW LOAD LIKE 'batch%'",
        ] {
            let err = parse_statements(unsupported).unwrap_err();
            assert_eq!(
                err.kind(),
                &ferrolap_common::ErrorKind::Unsupported,
                "{unsupported}: {err}"
            );
        }
    }
}
