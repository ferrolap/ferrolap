use std::collections::BTreeMap;
use std::ops::ControlFlow;

use ferrolap_catalog::{
    AddColumnDefinition, BucketScheme, ColumnMeta, ColumnPosition, Ddl,
    EXTERNAL_CATALOG_PROPERTY_KEYS, ExternalCatalogKind, KeysType, Orientation, SecretPayload,
    TableDefinition, TableName, ViewDefinition, validate_external_catalog_properties,
    validate_secret_name,
};
use ferrolap_common::{ColumnId, Error, ErrorKind, Result};
use ferrolap_types::LogicalType;
use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::ast::{
    AlterTable, AlterTableOperation, CharacterLength, ColumnDef, ColumnOption, CreateTableOptions,
    DataType, ExactNumberInfo, ObjectName, ObjectType, Statement, TableConstraint, Visit, Visitor,
};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan};

use crate::{Ident, IdentifierPolicy, MySqlPolicy};

pub(super) enum DdlError {
    Syntax(ParserError),
    Validation(Error),
}

impl From<ParserError> for DdlError {
    fn from(value: ParserError) -> Self {
        Self::Syntax(value)
    }
}

impl From<Error> for DdlError {
    fn from(value: Error) -> Self {
        Self::Validation(value)
    }
}

type ParsedDdl = std::result::Result<(Statement, Ddl), DdlError>;

fn words_match(parser: &Parser<'_>, words: &[&str]) -> bool {
    words.iter().enumerate().all(|(i, word)| {
        matches!(&parser.peek_nth_token_ref(i).token,
            Token::Word(token) if token.quote_style.is_none() && token.value.eq_ignore_ascii_case(word))
    })
}

fn consume_words(parser: &mut Parser<'_>, words: &[&str]) -> bool {
    if !words_match(parser, words) {
        return false;
    }
    for _ in words {
        parser.next_token();
    }
    true
}

const UPDATE: (&[&str], &str, &str) = (&["UPDATE"], "UPDATE", "phase 1–2");
const DELETE: (&[&str], &str, &str) = (&["DELETE"], "DELETE", "phase 1 for primary-key DELETE");
const INSERT_OVERWRITE: (&[&str], &str, &str) =
    (&["INSERT", "OVERWRITE"], "INSERT OVERWRITE", "late phase 1");

pub(super) fn validate_sql(statement: &Statement) -> Result<()> {
    struct DmlValidator;

    impl Visitor for DmlValidator {
        type Break = Error;

        fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Error> {
            match statement {
                Statement::Update(update) => {
                    if let Err(error) = validate_simple_update(update) {
                        return ControlFlow::Break(error);
                    }
                    ControlFlow::Continue(())
                }
                Statement::Delete(delete) => {
                    if let Err(error) = validate_simple_delete(delete) {
                        return ControlFlow::Break(error);
                    }
                    ControlFlow::Continue(())
                }
                Statement::Insert(insert) if insert.overwrite => {
                    ControlFlow::Break(unsupported(INSERT_OVERWRITE.1, INSERT_OVERWRITE.2))
                }
                Statement::Directory {
                    overwrite: true, ..
                } => ControlFlow::Break(unsupported(INSERT_OVERWRITE.1, INSERT_OVERWRITE.2)),
                _ => ControlFlow::Continue(()),
            }
        }
    }

    // sqlparser visits the statements inside SetExpr as well as EXPLAIN.
    match statement.visit(&mut DmlValidator) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

fn validate_simple_update(update: &sqlparser::ast::Update) -> Result<()> {
    if update.returning.is_some() {
        return Err(unsupported(UPDATE.1, UPDATE.2));
    }
    if update.from.is_some() || !update.table.joins.is_empty() {
        return Err(unsupported(
            UPDATE.1,
            "no JOIN in UPDATE; phase 1 is primary-key equality only",
        ));
    }
    if update.selection.is_none() {
        return Err(unsupported(
            UPDATE.1,
            "UPDATE requires a WHERE primary-key predicate",
        ));
    }
    if update.limit.is_some() || !update.order_by.is_empty() {
        return Err(unsupported(
            UPDATE.1,
            "no LIMIT in UPDATE; phase 1 is primary-key equality only",
        ));
    }
    if selection_has_subquery(update.selection.as_ref()) {
        return Err(unsupported(
            UPDATE.1,
            "no subquery in UPDATE; phase 1 is primary-key equality only",
        ));
    }
    Ok(())
}

fn validate_simple_delete(delete: &sqlparser::ast::Delete) -> Result<()> {
    if delete.returning.is_some() {
        return Err(unsupported(DELETE.1, DELETE.2));
    }
    if delete
        .using
        .as_ref()
        .is_some_and(|tables| !tables.is_empty())
        || !delete.tables.is_empty()
    {
        return Err(unsupported(
            DELETE.1,
            "no JOIN in DELETE; phase 1 is primary-key equality only",
        ));
    }
    if delete_from_has_join(delete) {
        return Err(unsupported(
            DELETE.1,
            "no JOIN in DELETE; phase 1 is primary-key equality only",
        ));
    }
    if delete.selection.is_none() {
        return Err(unsupported(
            DELETE.1,
            "DELETE requires a WHERE primary-key predicate",
        ));
    }
    if delete.limit.is_some() || !delete.order_by.is_empty() {
        return Err(unsupported(
            DELETE.1,
            "no LIMIT in DELETE; phase 1 is primary-key equality only",
        ));
    }
    if selection_has_subquery(delete.selection.as_ref()) {
        return Err(unsupported(
            DELETE.1,
            "no subquery in DELETE; phase 1 is primary-key equality only",
        ));
    }
    Ok(())
}

fn delete_from_has_join(delete: &sqlparser::ast::Delete) -> bool {
    use sqlparser::ast::FromTable;
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    tables.len() != 1 || !tables[0].joins.is_empty()
}

fn selection_has_subquery(selection: Option<&sqlparser::ast::Expr>) -> bool {
    use sqlparser::ast::{Expr, Visit as _};
    struct SubqueryFinder;
    impl Visitor for SubqueryFinder {
        type Break = ();
        fn pre_visit_query(&mut self, _: &sqlparser::ast::Query) -> ControlFlow<()> {
            ControlFlow::Break(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }
    match selection {
        Some(expr) => matches!(expr.visit(&mut SubqueryFinder), ControlFlow::Break(())),
        None => false,
    }
}

pub(super) fn parse(parser: &mut Parser<'_>) -> Option<ParsedDdl> {
    if words_match(parser, &["ALTER", "TABLE"]) {
        assert!(consume_words(parser, &["ALTER", "TABLE"]));
        return Some(alter_table(parser));
    }
    for (words, feature, stage) in [
        (&["CREATE", "INDEX"][..], "CREATE INDEX", "phase 2"),
        (
            &["CREATE", "UNIQUE", "INDEX"][..],
            "CREATE UNIQUE INDEX",
            SECONDARY_UNIQUE_STAGE,
        ),
        (
            &["CREATE", "MATERIALIZED", "VIEW"][..],
            "CREATE MATERIALIZED VIEW",
            "phase 4",
        ),
        (
            &["CREATE", "DYNAMIC", "TABLE"][..],
            "CREATE DYNAMIC TABLE",
            "phase 4",
        ),
        INSERT_OVERWRITE,
    ] {
        if words_match(parser, words) {
            return Some(Err(unsupported(feature, stage).into()));
        }
    }
    if words_match(parser, &["CREATE", "VIEW"])
        || words_match(parser, &["CREATE", "OR", "REPLACE", "VIEW"])
    {
        assert!(consume_words(parser, &["CREATE"]));
        Some(create_view(parser))
    } else if consume_words(parser, &["CREATE", "TABLE"]) {
        Some(create_table(parser))
    } else if consume_words(parser, &["CREATE", "EXTERNAL", "CATALOG"]) {
        Some(create_external_catalog(parser))
    } else if consume_words(parser, &["DROP", "EXTERNAL", "CATALOG"]) {
        Some(drop_external_catalog(parser))
    } else if consume_words(parser, &["CREATE", "SECRET"]) {
        Some(sanitize_secret_syntax(create_secret(parser)))
    } else if consume_words(parser, &["DROP", "SECRET"]) {
        Some(sanitize_secret_syntax(drop_secret(parser)))
    } else if consume_words(parser, &["CREATE", "DATABASE"]) {
        Some(create_database(parser))
    } else if consume_words(parser, &["DROP", "DATABASE"]) {
        Some(drop_object(parser, ObjectType::Database))
    } else if consume_words(parser, &["DROP", "TABLE"]) {
        Some(drop_object(parser, ObjectType::Table))
    } else if consume_words(parser, &["DROP", "VIEW"]) {
        Some(drop_object(parser, ObjectType::View))
    } else if parser.parse_keyword(Keyword::TRUNCATE) {
        Some(truncate(parser))
    } else if consume_words(parser, &["ADMIN", "COMPACT", "TABLE"]) {
        Some(admin_compact_table(parser))
    } else {
        None
    }
}

fn admin_compact_table(parser: &mut Parser<'_>) -> ParsedDdl {
    let name = parser.parse_object_name(false)?;
    let ddl = Ddl::AdminCompactTable {
        name: table_name(&name)?,
    };
    Ok((
        Statement::Commit {
            chain: false,
            end: false,
            modifier: None,
        },
        ddl,
    ))
}

fn unsupported(feature: &str, stage: &str) -> Error {
    Error::unsupported(format!("{feature} is unsupported in M2 ({stage})"))
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::InvalidArgument, message)
}

fn database_name(name: &ObjectName) -> Result<String> {
    if let [part] = name.0.as_slice()
        && let Some(ident) = part.as_ident()
    {
        return Ok(MySqlPolicy.normalize_database(&Ident::from(ident)));
    }
    Err(invalid("expected an unqualified database name"))
}

/// Resolve an unqualified or database-qualified table name with MySQL identifier rules.
pub fn table_name(name: &ObjectName) -> Result<TableName> {
    let (database, part) = match name.0.as_slice() {
        [table] => (None, table),
        [db, table] => {
            let db = db
                .as_ident()
                .ok_or_else(|| invalid("expected a database identifier"))?;
            (
                Some(MySqlPolicy.normalize_database(&Ident::from(db))),
                table,
            )
        }
        _ => {
            return Err(invalid(
                "expected a table name with at most one database qualifier",
            ));
        }
    };
    let table = part
        .as_ident()
        .ok_or_else(|| invalid("expected a table identifier"))?;
    Ok(TableName {
        database,
        table: MySqlPolicy.normalize_table(&Ident::from(table)),
    })
}

fn create_view(parser: &mut Parser<'_>) -> ParsedDdl {
    let stmt = parser.parse_create()?;
    let Statement::CreateView(view) = &stmt else {
        return Err(invalid("expected CREATE VIEW").into());
    };
    if view.materialized {
        return Err(unsupported("CREATE MATERIALIZED VIEW", "phase 4").into());
    }
    if view.or_alter
        || view.secure
        || view.temporary
        || view.copy_grants
        || view.with_no_schema_binding
        || view.to.is_some()
        || view.comment.is_some()
        || view.params.is_some()
        || !view.cluster_by.is_empty()
        || !matches!(view.options, CreateTableOptions::None)
    {
        return Err(unsupported("CREATE VIEW options", "no planned phase").into());
    }
    if view.or_replace && view.if_not_exists {
        return Err(invalid("OR REPLACE and IF NOT EXISTS cannot be combined").into());
    }
    let mut columns = Vec::with_capacity(view.columns.len());
    for column in &view.columns {
        if column.data_type.is_some() || column.options.is_some() {
            return Err(invalid("view column list may only contain names").into());
        }
        columns.push(column.name.value.clone());
    }
    let ddl = Ddl::CreateView(ViewDefinition {
        name: table_name(&view.name)?,
        or_replace: view.or_replace,
        if_not_exists: view.if_not_exists,
        columns,
        query: view.query.to_string(),
    });
    Ok((stmt, ddl))
}

fn create_database(parser: &mut Parser<'_>) -> ParsedDdl {
    let stmt = parser.parse_create_database()?;
    let Statement::CreateDatabase {
        db_name,
        if_not_exists,
        location,
        managed_location,
        clone,
        default_charset,
        default_collation,
        ..
    } = &stmt
    else {
        unreachable!("parse_create_database always returns CREATE DATABASE")
    };
    if location.is_some()
        || managed_location.is_some()
        || clone.is_some()
        || default_charset.is_some()
        || default_collation.is_some()
    {
        return Err(unsupported("CREATE DATABASE options", "no planned phase").into());
    }
    let ddl = Ddl::CreateDatabase {
        name: database_name(db_name)?,
        if_not_exists: *if_not_exists,
    };
    Ok((stmt, ddl))
}

fn drop_object(parser: &mut Parser<'_>, object_type: ObjectType) -> ParsedDdl {
    let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
    let name = parser.parse_object_name(false)?;
    let ddl = if object_type == ObjectType::Database {
        Ddl::DropDatabase {
            name: database_name(&name)?,
            if_exists,
            force: consume_words(parser, &["FORCE"]),
        }
    } else if object_type == ObjectType::View {
        Ddl::DropView {
            name: table_name(&name)?,
            if_exists,
        }
    } else {
        Ddl::DropTable {
            name: table_name(&name)?,
            if_exists,
        }
    };
    Ok((
        Statement::Drop {
            object_type,
            if_exists,
            names: vec![name],
            cascade: false,
            restrict: false,
            purge: false,
            temporary: false,
            table: None,
        },
        ddl,
    ))
}

fn truncate(parser: &mut Parser<'_>) -> ParsedDdl {
    let ast = parser.parse_truncate()?;
    let [target] = ast.table_names.as_slice() else {
        return Err(unsupported("multi-table TRUNCATE", "no planned phase").into());
    };
    if ast.partitions.is_some() {
        return Err(unsupported("TRUNCATE PARTITION", "phase 1").into());
    }
    if target.only || target.has_asterisk || ast.on_cluster.is_some() {
        return Err(unsupported("TRUNCATE TABLE options", "no planned phase").into());
    }
    let ddl = Ddl::TruncateTable {
        name: table_name(&target.name)?,
        if_exists: ast.if_exists,
    };
    Ok((Statement::Truncate(ast), ddl))
}

fn alter_table(parser: &mut Parser<'_>) -> ParsedDdl {
    if parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]) {
        return Err(unsupported("ALTER TABLE IF EXISTS", "no planned phase").into());
    }
    let name = parser.parse_object_name(false)?;
    let table = table_name(&name)?;

    if consume_words(parser, &["ADD"]) {
        let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        let _column_keyword = parser.parse_keyword(Keyword::COLUMN);
        // IF NOT EXISTS may also appear after COLUMN.
        let if_not_exists =
            if_not_exists || parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        return alter_add_column(parser, name, table, if_not_exists);
    }
    if consume_words(parser, &["DROP"]) {
        let _column_keyword = parser.parse_keyword(Keyword::COLUMN);
        let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        return alter_drop_column(parser, name, table, if_exists);
    }
    Err(unsupported(
        "ALTER TABLE",
        "phase 0 unsupported; only ADD/DROP COLUMN is supported in M7",
    )
    .into())
}

fn alter_add_column(
    parser: &mut Parser<'_>,
    name: ObjectName,
    table: TableName,
    if_not_exists: bool,
) -> ParsedDdl {
    let def = parser.parse_column_def()?;
    // Reject multi-column ADD: comma after column def means another operation.
    if matches!(parser.peek_token_ref().token, Token::Comma) {
        return Err(unsupported("ALTER TABLE with multiple operations", "no planned phase").into());
    }
    let position = parse_column_position(parser)?;
    let column = validate_add_column(&def, position)?;
    let ddl = Ddl::AlterTableAddColumn {
        name: table,
        if_not_exists,
        column,
    };
    let ast = Statement::AlterTable(AlterTable {
        name,
        if_exists: false,
        only: false,
        operations: vec![AlterTableOperation::AddColumn {
            column_keyword: true,
            if_not_exists,
            column_def: def,
            column_position: None,
        }],
        location: None,
        on_cluster: None,
        table_type: None,
        end_token: AttachedToken::empty(),
    });
    Ok((ast, ddl))
}

fn alter_drop_column(
    parser: &mut Parser<'_>,
    name: ObjectName,
    table: TableName,
    if_exists: bool,
) -> ParsedDdl {
    let column = parser.parse_identifier()?;
    if matches!(parser.peek_token_ref().token, Token::Comma) {
        return Err(
            unsupported("ALTER TABLE DROP with multiple columns", "no planned phase").into(),
        );
    }
    if consume_words(parser, &["CASCADE"]) || consume_words(parser, &["RESTRICT"]) {
        return Err(unsupported("DROP COLUMN CASCADE/RESTRICT", "no planned phase").into());
    }
    let ddl = Ddl::AlterTableDropColumn {
        name: table,
        if_exists,
        column: column.value.clone(),
    };
    let ast = Statement::AlterTable(AlterTable {
        name,
        if_exists: false,
        only: false,
        operations: vec![AlterTableOperation::DropColumn {
            has_column_keyword: true,
            column_names: vec![column],
            if_exists,
            drop_behavior: None,
        }],
        location: None,
        on_cluster: None,
        table_type: None,
        end_token: AttachedToken::empty(),
    });
    Ok((ast, ddl))
}

fn parse_column_position(parser: &mut Parser<'_>) -> std::result::Result<ColumnPosition, DdlError> {
    if parser.parse_keyword(Keyword::FIRST) {
        return Ok(ColumnPosition::First);
    }
    if parser.parse_keyword(Keyword::AFTER) {
        let ident = parser.parse_identifier()?;
        return Ok(ColumnPosition::After(ident.value));
    }
    Ok(ColumnPosition::End)
}

fn validate_add_column(def: &ColumnDef, position: ColumnPosition) -> Result<AddColumnDefinition> {
    let mut nullable = None;
    let mut comment = None;
    for option in &def.options {
        match &option.option {
            ColumnOption::Null if nullable.is_none() && option.name.is_none() => {
                nullable = Some(true);
            }
            ColumnOption::NotNull if nullable.is_none() && option.name.is_none() => {
                return Err(unsupported("ADD COLUMN NOT NULL", "no planned phase"));
            }
            ColumnOption::Comment(text) if comment.is_none() && option.name.is_none() => {
                comment = Some(text.clone());
            }
            ColumnOption::Unique(_) => return Err(secondary_unique()),
            ColumnOption::Default(_) => {
                return Err(unsupported("ADD COLUMN DEFAULT", "no planned phase"));
            }
            other => {
                return Err(unsupported(
                    &format!("column option {other}"),
                    "no planned phase",
                ));
            }
        }
    }
    Ok(AddColumnDefinition {
        name: def.name.value.clone(),
        logical_type: logical_type(def)?,
        nullable: nullable.unwrap_or(true),
        comment,
        position,
    })
}

fn create_table(parser: &mut Parser<'_>) -> ParsedDdl {
    let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let name = parser.parse_object_name(false)?;
    if !matches!(parser.peek_token_ref().token, Token::LParen) {
        return parser
            .expected("column definitions", parser.peek_token())
            .map_err(DdlError::from);
    }
    let (defs, constraints) = parser.parse_columns()?;
    if constraints.iter().any(|constraint| {
        matches!(
            constraint,
            TableConstraint::Unique(_) | TableConstraint::UniqueUsingIndex(_)
        )
    }) {
        return Err(secondary_unique().into());
    }
    if !constraints.is_empty() {
        return Err(unsupported("in-schema table constraints", "no planned phase").into());
    }

    let mut keys_type = KeysType::DupKeys;
    let mut key_names = None;
    let mut hash_columns = None;
    let mut distribution_seen = false;
    let mut buckets = None;
    let mut orientation = None;
    while !matches!(parser.peek_token_ref().token, Token::SemiColon | Token::EOF) {
        for (words, feature, stage) in [
            (&["PARTITION", "BY"][..], "PARTITION BY", "phase 1"),
            (&["AGGREGATE", "KEY"], "AGGREGATE KEY", "phase 1–2"),
            (
                &["ORDER", "BY"],
                "CREATE TABLE ORDER BY",
                "no planned phase",
            ),
        ] {
            if words_match(parser, words) {
                return Err(unsupported(feature, stage).into());
            }
        }
        if let Some(model) = parse_key_model(parser) {
            if key_names.is_some() {
                return Err(secondary_unique().into());
            }
            keys_type = model;
            key_names = Some(column_names(parser)?);
        } else if consume_words(parser, &["DISTRIBUTED", "BY"]) {
            if distribution_seen {
                return Err(invalid("duplicate DISTRIBUTED BY clause").into());
            }
            distribution_seen = true;
            if consume_words(parser, &["HASH"]) {
                hash_columns = Some(column_names(parser)?);
            } else if !consume_words(parser, &["RANDOM"]) {
                return parser
                    .expected("HASH or RANDOM", parser.peek_token())
                    .map_err(DdlError::from);
            }
        } else if consume_words(parser, &["BUCKETS"]) {
            if buckets.is_some() {
                return Err(invalid("duplicate BUCKETS clause").into());
            }
            buckets = Some(bucket_count(parser)?);
        } else if consume_words(parser, &["PROPERTIES"]) {
            if orientation.is_some() {
                return Err(invalid("duplicate PROPERTIES clause").into());
            }
            orientation = Some(parse_properties(parser)?);
        } else {
            return parser
                .expected(
                    "a CREATE TABLE clause or end of statement",
                    parser.peek_token(),
                )
                .map_err(DdlError::from);
        }
    }

    let columns = validate_columns(&defs)?;
    let key = validate_keys(keys_type, key_names.as_deref(), &columns, &defs)?;
    let buckets = buckets.unwrap_or_else(BucketScheme::default_bucket_count);
    let bucket_scheme = match hash_columns {
        Some(names) => BucketScheme::Hash {
            columns: resolve_columns(&names, &columns)?,
            buckets,
        },
        None => BucketScheme::Random { buckets },
    };
    let orientation = orientation.unwrap_or(match keys_type {
        KeysType::DupKeys => Orientation::Column,
        _ => Orientation::Row,
    });
    let ddl = Ddl::CreateTable(TableDefinition {
        name: table_name(&name)?,
        if_not_exists,
        keys_type,
        key,
        orientation,
        bucket_scheme,
        columns,
    });
    let ast = CreateTableBuilder::new(name)
        .if_not_exists(if_not_exists)
        .columns(defs)
        .build();
    Ok((Statement::CreateTable(ast), ddl))
}

fn parse_key_model(parser: &mut Parser<'_>) -> Option<KeysType> {
    [
        ("DUPLICATE", KeysType::DupKeys),
        ("PRIMARY", KeysType::PrimaryKeys),
        ("UNIQUE", KeysType::UniqueKeys),
    ]
    .into_iter()
    .find_map(|(word, model)| consume_words(parser, &[word, "KEY"]).then_some(model))
}

fn column_names(parser: &mut Parser<'_>) -> std::result::Result<Vec<Ident>, ParserError> {
    parser.expect_token(&Token::LParen)?;
    if parser.consume_token(&Token::RParen) {
        return Ok(Vec::new());
    }
    let names =
        parser.parse_comma_separated(|p| p.parse_identifier().map(|name| Ident::from(&name)))?;
    parser.expect_token(&Token::RParen)?;
    Ok(names)
}

fn bucket_count(parser: &mut Parser<'_>) -> std::result::Result<u32, DdlError> {
    let negative = parser.consume_token(&Token::Minus);
    let token = parser.next_token();
    let Token::Number(value, _) = &token.token else {
        return parser
            .expected("integer bucket count", token)
            .map_err(DdlError::from);
    };
    value
        .parse::<u32>()
        .ok()
        .filter(|count| !negative && *count > 0)
        .ok_or_else(|| invalid("BUCKETS must be a positive 32-bit integer").into())
}

fn property_string(parser: &mut Parser<'_>) -> std::result::Result<String, ParserError> {
    let token = parser.next_token();
    match token {
        TokenWithSpan {
            token: Token::SingleQuotedString(s) | Token::DoubleQuotedString(s),
            ..
        } => Ok(s),
        token => parser.expected("quoted property name or value", token),
    }
}

fn parse_properties(parser: &mut Parser<'_>) -> std::result::Result<Orientation, DdlError> {
    parser.expect_token(&Token::LParen)?;
    let props = parser.parse_comma_separated(|parser| {
        let key = property_string(parser)?;
        parser.expect_token(&Token::Eq)?;
        Ok((key, property_string(parser)?))
    })?;
    parser.expect_token(&Token::RParen)?;
    let mut orientation = None;
    for (key, value) in props {
        if !key.eq_ignore_ascii_case("orientation") {
            return Err(invalid(format!("unknown table property '{key}'")).into());
        }
        if orientation.is_some() {
            return Err(invalid("duplicate orientation property").into());
        }
        orientation = Some(match value.to_ascii_lowercase().as_str() {
            "column" => Orientation::Column,
            "row" => Orientation::Row,
            "hybrid" => Orientation::Hybrid,
            _ => return Err(invalid(format!("invalid orientation '{value}'")).into()),
        });
    }
    orientation.ok_or_else(|| invalid("expected the orientation property").into())
}

const SECONDARY_UNIQUE_STAGE: &str = "unsupported in phase 1; no committed later phase";

fn secondary_unique() -> Error {
    unsupported(
        "multiple table keys or secondary UNIQUE constraints",
        SECONDARY_UNIQUE_STAGE,
    )
}

fn validate_columns(defs: &[ColumnDef]) -> Result<Vec<ColumnMeta>> {
    let mut columns: Vec<ColumnMeta> = Vec::with_capacity(defs.len());
    for (index, def) in defs.iter().enumerate() {
        if columns
            .iter()
            .any(|col| MySqlPolicy.column_matches(&Ident::from(&def.name), &col.name))
        {
            return Err(invalid(format!("duplicate column '{}'", def.name.value)));
        }
        let mut nullable = None;
        let mut comment = None;
        for option in &def.options {
            match &option.option {
                ColumnOption::Null | ColumnOption::NotNull
                    if nullable.is_none() && option.name.is_none() =>
                {
                    nullable = Some(matches!(option.option, ColumnOption::Null));
                }
                ColumnOption::Comment(text) if comment.is_none() && option.name.is_none() => {
                    comment = Some(text.clone());
                }
                ColumnOption::Unique(_) => return Err(secondary_unique()),
                other => {
                    return Err(unsupported(
                        &format!("column option {other}"),
                        "no planned phase",
                    ));
                }
            }
        }
        columns.push(ColumnMeta {
            id: ColumnId(index as u64 + 1),
            name: def.name.value.clone(),
            logical_type: logical_type(def)?,
            nullable: nullable.unwrap_or(true),
            comment,
        });
    }
    if columns.is_empty() {
        return Err(invalid("CREATE TABLE requires at least one column"));
    }
    Ok(columns)
}

fn logical_type(def: &ColumnDef) -> Result<LogicalType> {
    use DataType as Sql;
    use LogicalType as Ty;

    let invalid_type = || {
        invalid(format!(
            "column '{}' has unsupported or invalid type {}",
            def.name.value, def.data_type
        ))
    };
    let chars = |length, default: Option<u32>| match length {
        Some(CharacterLength::IntegerLength { length, unit: None }) => u32::try_from(length)
            .ok()
            .filter(|len| *len > 0)
            .ok_or_else(invalid_type),
        None => default.ok_or_else(invalid_type),
        _ => Err(invalid_type()),
    };
    Ok(match &def.data_type {
        Sql::Bool | Sql::Boolean => Ty::Boolean,
        Sql::TinyInt(_) => Ty::TinyInt,
        Sql::SmallInt(_) => Ty::SmallInt,
        Sql::Int(_) | Sql::Integer(_) => Ty::Int,
        Sql::BigInt(_) => Ty::BigInt,
        Sql::Float(_) | Sql::Real => Ty::Float32,
        Sql::Double(_) | Sql::DoublePrecision => Ty::Float64,
        Sql::Decimal(info) | Sql::Numeric(info) => {
            let (precision, scale) = match *info {
                ExactNumberInfo::None => (10, 0),
                ExactNumberInfo::Precision(p) => (p, 0),
                ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
            };
            if !(1..=38).contains(&precision) || !(0..=precision as i64).contains(&scale) {
                return Err(invalid_type());
            }
            Ty::Decimal {
                precision: precision as u8,
                scale: scale as i8,
            }
        }
        Sql::Date => Ty::Date,
        Sql::Datetime(None | Some(0..=6)) => Ty::Datetime,
        Sql::Char(size) | Sql::Character(size) => Ty::Char {
            chars: chars(*size, Some(1))?,
        },
        Sql::Varchar(size) | Sql::CharVarying(size) | Sql::CharacterVarying(size) => Ty::Varchar {
            chars: chars(*size, None)?,
        },
        Sql::String(None) | Sql::Text => Ty::String,
        Sql::Varbinary(_) => Ty::Varbinary,
        Sql::JSON => Ty::Json,
        _ => return Err(invalid_type()),
    })
}

fn resolve_columns(names: &[Ident], columns: &[ColumnMeta]) -> Result<Vec<ColumnId>> {
    if names.is_empty() {
        return Err(invalid("expected at least one key or distribution column"));
    }
    let mut ids = Vec::with_capacity(names.len());
    for name in names {
        let column = columns
            .iter()
            .find(|col| MySqlPolicy.column_matches(name, &col.name))
            .ok_or_else(|| invalid(format!("unknown column '{}'", name.value)))?;
        if ids.contains(&column.id) {
            return Err(invalid(format!("repeated column '{}'", name.value)));
        }
        ids.push(column.id);
    }
    Ok(ids)
}

fn validate_keys(
    model: KeysType,
    names: Option<&[Ident]>,
    columns: &[ColumnMeta],
    defs: &[ColumnDef],
) -> Result<Vec<ColumnId>> {
    let key = match names {
        Some(names) => resolve_columns(names, columns)?,
        None => columns.iter().take(3).map(|col| col.id).collect(),
    };
    if model == KeysType::DupKeys
        && !columns
            .iter()
            .map(|col| col.id)
            .take(key.len())
            .eq(key.iter().copied())
    {
        return Err(invalid(
            "DUPLICATE KEY must match the first K columns in definition order",
        ));
    }
    for id in &key {
        let i = (id.0 - 1) as usize;
        let column = &columns[i];
        let ty = &defs[i].data_type;
        let allowed = match column.logical_type {
            LogicalType::Float32
            | LogicalType::Float64
            | LogicalType::Json
            | LogicalType::String
            | LogicalType::Varbinary => false,
            LogicalType::Decimal { precision, .. } => {
                precision == 38 && model != KeysType::PrimaryKeys
            }
            _ => true,
        };
        if !allowed {
            let key_name = match model {
                KeysType::DupKeys => "DUPLICATE KEY",
                KeysType::PrimaryKeys => "PRIMARY KEY",
                KeysType::UniqueKeys => "UNIQUE KEY",
                KeysType::AggregateKeys => unreachable!("AGGREGATE KEY is rejected during parsing"),
            };
            return Err(invalid(format!(
                "column '{}' of type {ty} cannot be used in {key_name}",
                column.name
            )));
        }
        if model == KeysType::PrimaryKeys && column.nullable {
            return Err(invalid(format!(
                "PRIMARY KEY column '{}' of type {ty} must be NOT NULL",
                column.name
            )));
        }
    }
    Ok(key)
}

/// M9-4B：`SHOW` / `DESC` 的表名，允许三段名 `<catalog>.<namespace>.<table>`。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShowTableName {
    /// 未限定或一段库名限定的内部表名（沿用 [`table_name`] 规则）。
    Internal(TableName),
    /// 三段名指向的外部表。
    External {
        /// 外部目录名。
        catalog: String,
        /// 命名空间。
        namespace: String,
        /// 表名。
        table: String,
    },
}

/// 解析 `DESC` / `SHOW COLUMNS` / `SHOW CREATE TABLE` 的表名：一、二段名沿用
/// [`table_name`]；三段名解析为外部表。其他语句不使用本函数。
pub fn show_table_name(name: &ObjectName) -> Result<ShowTableName> {
    if let [catalog, namespace, table] = name.0.as_slice() {
        let part = |p: &sqlparser::ast::ObjectNamePart, what: &str| -> Result<String> {
            p.as_ident()
                .map(|ident| ident.value.clone())
                .ok_or_else(|| invalid(format!("expected a {what} identifier")))
        };
        return Ok(ShowTableName::External {
            catalog: part(catalog, "catalog")?,
            namespace: part(namespace, "namespace")?,
            table: part(table, "table")?,
        });
    }
    table_name(name).map(ShowTableName::Internal)
}

fn create_external_catalog(parser: &mut Parser<'_>) -> ParsedDdl {
    let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let name = parser.parse_object_name(false)?;
    let name = database_name(&name)?;
    if !consume_words(parser, &["PROPERTIES"]) {
        return Err(invalid("CREATE EXTERNAL CATALOG requires PROPERTIES (...)").into());
    }
    let properties = parse_external_catalog_properties(parser)?;
    let type_value = properties
        .get("type")
        .ok_or_else(|| invalid("CREATE EXTERNAL CATALOG PROPERTIES requires type"))?;
    let kind = ExternalCatalogKind::from_type_property(type_value).ok_or_else(|| {
        invalid(format!(
            "unsupported external catalog type '{type_value}'; expected iceberg_filesystem or iceberg_rest"
        ))
    })?;
    // M9-2C §4.1 / M9-8A: static checks at parse time so illegal catalogs never reach MetaStore.
    validate_external_catalog_properties(kind, &properties)?;
    let ddl = Ddl::CreateExternalCatalog {
        name,
        if_not_exists,
        kind,
        properties,
    };
    Ok((
        Statement::Commit {
            chain: false,
            end: false,
            modifier: None,
        },
        ddl,
    ))
}

/// 把 CREATE SECRET / DROP SECRET 的语法错误换成固定消息。
///
/// sqlparser 的 expected 会把当前 token 原文写进错误。属性值漏写引号时，
/// 这个 token 可能是明文凭证，因此这里丢掉原文，只保留行号和列号。
fn sanitize_secret_syntax(result: ParsedDdl) -> ParsedDdl {
    match result {
        Err(DdlError::Syntax(error)) => Err(DdlError::Syntax(ParserError::ParserError(
            secret_syntax_message(&error.to_string()),
        ))),
        other => other,
    }
}

pub(crate) fn secret_syntax_message(text: &str) -> String {
    let mut message = String::from("invalid CREATE SECRET or DROP SECRET syntax");
    if let Some(location) = secret_syntax_location(text) {
        message.push_str(location);
    }
    message
}

fn secret_syntax_location(text: &str) -> Option<&str> {
    let start = text.rfind(" at Line: ")?;
    let location = &text[start..];
    let rest = location.strip_prefix(" at Line: ")?;
    let (line, column) = rest.split_once(", Column: ")?;
    if line.is_empty()
        || column.is_empty()
        || !line.bytes().all(|b| b.is_ascii_digit())
        || !column.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some(location)
}

fn create_secret(parser: &mut Parser<'_>) -> ParsedDdl {
    let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let raw_name = parser.parse_object_name(false)?;
    let name = database_name(&raw_name)?;
    validate_secret_name(&name)?;
    let properties = parse_secret_properties(parser)?;
    let payload = SecretPayload::from_properties(&properties)?;
    let ddl = Ddl::CreateSecret {
        name,
        if_not_exists,
        payload,
    };
    Ok((
        Statement::Commit {
            chain: false,
            end: false,
            modifier: None,
        },
        ddl,
    ))
}

fn drop_secret(parser: &mut Parser<'_>) -> ParsedDdl {
    let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
    let raw_name = parser.parse_object_name(false)?;
    let name = database_name(&raw_name)?;
    validate_secret_name(&name)?;
    let ddl = Ddl::DropSecret { name, if_exists };
    Ok((
        Statement::Commit {
            chain: false,
            end: false,
            modifier: None,
        },
        ddl,
    ))
}

fn parse_secret_properties(
    parser: &mut Parser<'_>,
) -> std::result::Result<BTreeMap<String, String>, DdlError> {
    parser.expect_token(&Token::LParen)?;
    let mut properties = BTreeMap::new();
    if parser.consume_token(&Token::RParen) {
        return Err(invalid("CREATE SECRET requires at least one property").into());
    }
    loop {
        let key = parse_property_string(parser)?;
        parser.expect_token(&Token::Eq)?;
        let value = parse_property_string(parser)?;
        let normalized_key = key.trim().to_ascii_lowercase();
        if properties.insert(normalized_key.clone(), value).is_some() {
            return Err(invalid(format!("duplicate secret property '{normalized_key}'")).into());
        }
        if parser.consume_token(&Token::RParen) {
            break;
        }
        parser.expect_token(&Token::Comma)?;
    }
    Ok(properties)
}

fn drop_external_catalog(parser: &mut Parser<'_>) -> ParsedDdl {
    let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
    let name = parser.parse_object_name(false)?;
    let ddl = Ddl::DropExternalCatalog {
        name: database_name(&name)?,
        if_exists,
    };
    Ok((
        Statement::Commit {
            chain: false,
            end: false,
            modifier: None,
        },
        ddl,
    ))
}

fn parse_external_catalog_properties(
    parser: &mut Parser<'_>,
) -> std::result::Result<BTreeMap<String, String>, DdlError> {
    parser.expect_token(&Token::LParen)?;
    let mut properties = BTreeMap::new();
    if parser.consume_token(&Token::RParen) {
        return Ok(properties);
    }
    loop {
        let key = parse_property_string(parser)?;
        if !EXTERNAL_CATALOG_PROPERTY_KEYS
            .iter()
            .any(|allowed| *allowed == key)
        {
            return Err(invalid(format!("unsupported external catalog property '{key}'")).into());
        }
        parser.expect_token(&Token::Eq)?;
        let value = parse_property_string(parser)?;
        if properties.insert(key.clone(), value).is_some() {
            return Err(invalid(format!("duplicate external catalog property '{key}'")).into());
        }
        if parser.consume_token(&Token::RParen) {
            break;
        }
        parser.expect_token(&Token::Comma)?;
    }
    Ok(properties)
}

fn parse_property_string(parser: &mut Parser<'_>) -> std::result::Result<String, DdlError> {
    match &parser.peek_token_ref().token {
        Token::SingleQuotedString(value) | Token::DoubleQuotedString(value) => {
            let value = value.clone();
            parser.next_token();
            Ok(value)
        }
        Token::Word(word) if word.quote_style.is_some() => {
            let value = word.value.clone();
            parser.next_token();
            Ok(value)
        }
        _ => Err(parser
            .expected::<()>("string property", parser.peek_token())
            .unwrap_err()
            .into()),
    }
}

#[cfg(test)]
mod tests {
    use ferrolap_catalog::PartitionScheme;
    use ferrolap_common::{DbId, TableId};
    use ferrolap_types::BUCKET_SCHEME_V1;

    use crate::{ParsedStatement, parse_statements};

    use super::*;

    fn definition(sql: &str) -> TableDefinition {
        let mut statements = parse_statements(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(statements.len(), 1);
        match statements.pop().unwrap() {
            ParsedStatement::Ddl(Ddl::CreateTable(definition)) => definition,
            other => panic!("expected CREATE TABLE, got {other:?}"),
        }
    }

    fn invalid_sql(sql: &str, parts: &[&str]) {
        let error = parse_statements(sql).unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::InvalidArgument, "{sql}: {error}");
        for part in parts {
            assert!(error.message().contains(part), "{sql}: {error}");
        }
    }

    #[test]
    fn duplicate_keys_default_to_first_three_without_changing_nullability() {
        assert_eq!(definition("CREATE TABLE t (a INT)").key, [ColumnId(1)]);
        let bounded = definition("CREATE TABLE t (a INT, b DATE NOT NULL, c CHAR(2), d FLOAT)");
        assert_eq!(bounded.key, [ColumnId(1), ColumnId(2), ColumnId(3)]);
        assert_eq!(bounded.orientation, Orientation::Column);
        assert!(bounded.columns[0].nullable);
        assert!(!bounded.columns[1].nullable);
        let meta = bounded.into_meta(DbId(2), TableId(7));
        assert_eq!(meta.partition_scheme, PartitionScheme::Default);
        assert_eq!(meta.bucket_scheme_version, BUCKET_SCHEME_V1);
        assert_eq!(meta.clustering_key, [ColumnId(1), ColumnId(2), ColumnId(3)]);
        assert!(meta.primary_key.is_empty());
    }

    #[test]
    fn explicit_duplicate_keys_require_ordered_nonempty_prefix_and_can_exceed_three() {
        let wide =
            definition("CREATE TABLE t (A INT, b INT, c INT, d INT) DUPLICATE KEY (a,b,c,d)");
        assert_eq!(
            wide.key,
            [ColumnId(1), ColumnId(2), ColumnId(3), ColumnId(4)]
        );
        assert_eq!(
            definition("CREATE TABLE t (A INT, b FLOAT) DUPLICATE KEY (a)").key,
            [ColumnId(1)]
        );
        for names in ["b", "a,c", "b,a"] {
            invalid_sql(
                &format!("CREATE TABLE t (a INT, b INT, c INT) DUPLICATE KEY ({names})"),
                &["first K"],
            );
        }
        invalid_sql("CREATE TABLE t (a INT) DUPLICATE KEY ()", &["at least one"]);
    }

    #[test]
    fn invalid_key_types_are_reported_without_skipping_columns() {
        for ty in [
            "FLOAT",
            "DOUBLE",
            "JSON",
            "STRING",
            "VARBINARY",
            "DECIMAL(37,2)",
            "DECIMAL(39,2)",
        ] {
            invalid_sql(
                &format!("CREATE TABLE t (a INT, Bad {ty}, c INT, d INT)"),
                &["Bad", ty.split('(').next().unwrap()],
            );
        }
        invalid_sql(
            "CREATE TABLE t (bad STRING) UNIQUE KEY(bad)",
            &["bad", "STRING"],
        );
        invalid_sql(
            "CREATE TABLE t (bad STRING NOT NULL) PRIMARY KEY(bad)",
            &["bad", "STRING"],
        );
        let allowed = definition("CREATE TABLE t (a DECIMAL(38,8), b VARCHAR(20), c DATETIME)");
        assert_eq!(allowed.key.len(), 3);
    }

    #[test]
    fn primary_and_unique_keys_use_the_written_columns_and_default_to_row() {
        invalid_sql(
            "CREATE TABLE t (id INT) PRIMARY KEY(id)",
            &["id", "INT", "NOT NULL"],
        );
        invalid_sql(
            "CREATE TABLE t (id DECIMAL(38,2) NOT NULL) PRIMARY KEY(id)",
            &["id", "DECIMAL"],
        );
        for (sql, model) in [
            (
                "CREATE TABLE t (payload STRING, id BIGINT NOT NULL) PRIMARY KEY(ID)",
                KeysType::PrimaryKeys,
            ),
            (
                "CREATE TABLE t (payload STRING, id DECIMAL(38,2)) UNIQUE KEY(id)",
                KeysType::UniqueKeys,
            ),
        ] {
            let meta = definition(sql).into_meta(DbId(2), TableId(7));
            assert_eq!(meta.keys_type, model);
            assert_eq!(meta.orientation, Orientation::Row);
            assert_eq!(meta.clustering_key, [ColumnId(2)]);
            assert_eq!(meta.primary_key, [ColumnId(2)]);
        }
    }

    #[test]
    fn distribution_defaults_and_validates_bucket_counts_and_columns() {
        let default = BucketScheme::default_bucket_count();
        for (clause, expected) in [
            ("", BucketScheme::Random { buckets: default }),
            ("BUCKETS 1", BucketScheme::Random { buckets: 1 }),
            (
                "DISTRIBUTED BY RANDOM BUCKETS 4000000000",
                BucketScheme::Random {
                    buckets: 4_000_000_000,
                },
            ),
            (
                "DISTRIBUTED BY HASH (b, a)",
                BucketScheme::Hash {
                    columns: vec![ColumnId(2), ColumnId(1)],
                    buckets: default,
                },
            ),
            (
                "DISTRIBUTED BY HASH (a) BUCKETS 8",
                BucketScheme::Hash {
                    columns: vec![ColumnId(1)],
                    buckets: 8,
                },
            ),
        ] {
            assert_eq!(
                definition(&format!("CREATE TABLE t (A INT, b INT) {clause}")).bucket_scheme,
                expected
            );
        }
        for count in ["0", "-1", "4294967296"] {
            invalid_sql(
                &format!("CREATE TABLE t (a INT) DISTRIBUTED BY RANDOM BUCKETS {count}"),
                &["BUCKETS"],
            );
        }
        invalid_sql(
            "CREATE TABLE t (a INT) DISTRIBUTED BY HASH (unknown)",
            &["unknown"],
        );
        invalid_sql(
            "CREATE TABLE t (a INT) DISTRIBUTED BY HASH (a,A)",
            &["repeated"],
        );
    }

    #[test]
    fn comments_properties_and_case_sensitive_object_names() {
        let table = definition(
            "CREATE TABLE IF NOT EXISTS `Db`.`Table Name` (`A B` INT COMMENT 'a; comment') \
             PROPERTIES (\"orientation\"=\"hybrid\")",
        );
        assert!(table.if_not_exists);
        assert_eq!(table.name.database.as_deref(), Some("Db"));
        assert_eq!(table.name.table, "Table Name");
        assert_eq!(table.columns[0].name, "A B");
        assert_eq!(table.columns[0].comment.as_deref(), Some("a; comment"));
        assert_eq!(table.orientation, Orientation::Hybrid);
        invalid_sql("CREATE TABLE t (`A` INT, a INT)", &["duplicate column"]);
        for key in ["clustering_key", "replication_num"] {
            invalid_sql(
                &format!("CREATE TABLE t (a INT) PROPERTIES ('{key}' = 'a')"),
                &[key],
            );
        }
        invalid_sql(
            "CREATE TABLE t (a INT) PROPERTIES ('orientation' = 'unset')",
            &["orientation", "unset"],
        );
    }

    #[test]
    fn parses_database_and_table_existence_flags_and_mixed_statements() {
        let statements = parse_statements(
            "; CREATE DATABASE IF NOT EXISTS `Db`; SELECT 1; DROP DATABASE IF EXISTS `Db` FORCE; \
             DROP TABLE IF EXISTS `Db`.`T`; /* comment */ TRUNCATE TABLE `T`;",
        )
        .unwrap();
        assert_eq!(statements.len(), 5);
        assert!(
            matches!(&statements[0], ParsedStatement::Ddl(Ddl::CreateDatabase { name, if_not_exists: true }) if name == "Db")
        );
        assert!(
            matches!(&statements[1], ParsedStatement::Sql(ast) if matches!(ast.as_ref(), Statement::Query(_)))
        );
        assert!(
            matches!(&statements[2], ParsedStatement::Ddl(Ddl::DropDatabase { name, if_exists: true, force: true }) if name == "Db")
        );
        assert!(
            matches!(&statements[3], ParsedStatement::Ddl(Ddl::DropTable { name, if_exists: true }) if name.database.as_deref() == Some("Db") && name.table == "T")
        );
        assert!(
            matches!(&statements[4], ParsedStatement::Ddl(Ddl::TruncateTable { name, if_exists: false }) if name.table == "T")
        );
        assert_eq!(
            parse_statements("DROP DATABASE Db garbage")
                .unwrap_err()
                .kind(),
            &ErrorKind::Parse
        );
    }

    #[test]
    fn parses_admin_compact_table() {
        let statements = parse_statements("ADMIN COMPACT TABLE `Db`.`T`").unwrap();
        assert!(
            matches!(&statements[0], ParsedStatement::Ddl(Ddl::AdminCompactTable { name }) if name.database.as_deref() == Some("Db") && name.table == "T")
        );
        let statements = parse_statements("admin compact table t").unwrap();
        assert!(
            matches!(&statements[0], ParsedStatement::Ddl(Ddl::AdminCompactTable { name }) if name.database.is_none() && name.table == "t")
        );
        assert_eq!(
            parse_statements("ADMIN COMPACT t").unwrap_err().kind(),
            &ErrorKind::Parse
        );
    }

    #[test]
    fn parses_create_and_drop_view() {
        let statements = parse_statements(
            "CREATE VIEW receipts (vendor_no, total) AS SELECT 1, 2;              CREATE OR REPLACE VIEW `Db`.`V` AS SELECT 3;              DROP VIEW IF EXISTS `Db`.`V`;",
        )
        .unwrap();
        assert_eq!(statements.len(), 3);
        match &statements[0] {
            ParsedStatement::Ddl(Ddl::CreateView(view)) => {
                assert_eq!(view.name.table, "receipts");
                assert!(!view.or_replace);
                assert!(!view.if_not_exists);
                assert_eq!(view.columns, ["vendor_no", "total"]);
                assert!(
                    view.query.to_ascii_lowercase().contains("select"),
                    "{}",
                    view.query
                );
            }
            other => panic!("expected CREATE VIEW, got {other:?}"),
        }
        match &statements[1] {
            ParsedStatement::Ddl(Ddl::CreateView(view)) => {
                assert_eq!(view.name.database.as_deref(), Some("Db"));
                assert_eq!(view.name.table, "V");
                assert!(view.or_replace);
                assert!(view.columns.is_empty());
            }
            other => panic!("expected CREATE OR REPLACE VIEW, got {other:?}"),
        }
        assert!(matches!(
            &statements[2],
            ParsedStatement::Ddl(Ddl::DropView { name, if_exists: true })
                if name.database.as_deref() == Some("Db") && name.table == "V"
        ));
        invalid_sql(
            "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1",
            &["OR REPLACE", "IF NOT EXISTS"],
        );
    }

    #[test]
    fn parses_alter_add_and_drop_column() {
        let statements = parse_statements(
            "ALTER TABLE t ADD COLUMN b INT;              ALTER TABLE t ADD IF NOT EXISTS `C` BIGINT NULL FIRST;              ALTER TABLE t ADD d DATE AFTER b;              ALTER TABLE db.t DROP COLUMN IF EXISTS b;              ALTER TABLE t DROP a",
        )
        .unwrap();
        assert_eq!(statements.len(), 5);
        match &statements[0] {
            ParsedStatement::Ddl(Ddl::AlterTableAddColumn {
                name,
                if_not_exists: false,
                column,
            }) => {
                assert_eq!(name.table, "t");
                assert_eq!(column.name, "b");
                assert!(column.nullable);
                assert_eq!(column.position, ColumnPosition::End);
            }
            other => panic!("expected ADD COLUMN, got {other:?}"),
        }
        match &statements[1] {
            ParsedStatement::Ddl(Ddl::AlterTableAddColumn {
                if_not_exists: true,
                column,
                ..
            }) => {
                assert_eq!(column.name, "C");
                assert_eq!(column.position, ColumnPosition::First);
            }
            other => panic!("expected ADD IF NOT EXISTS, got {other:?}"),
        }
        match &statements[2] {
            ParsedStatement::Ddl(Ddl::AlterTableAddColumn { column, .. }) => {
                assert_eq!(column.name, "d");
                assert_eq!(column.position, ColumnPosition::After("b".into()));
            }
            other => panic!("expected ADD AFTER, got {other:?}"),
        }
        match &statements[3] {
            ParsedStatement::Ddl(Ddl::AlterTableDropColumn {
                name,
                if_exists: true,
                column,
            }) => {
                assert_eq!(name.database.as_deref(), Some("db"));
                assert_eq!(column, "b");
            }
            other => panic!("expected DROP IF EXISTS, got {other:?}"),
        }
        match &statements[4] {
            ParsedStatement::Ddl(Ddl::AlterTableDropColumn {
                if_exists: false,
                column,
                ..
            }) => assert_eq!(column, "a"),
            other => panic!("expected DROP, got {other:?}"),
        }

        let err = parse_statements("ALTER TABLE t ADD COLUMN b INT NOT NULL").unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("NOT NULL"), "{err}");
        let err = parse_statements("ALTER TABLE t ADD COLUMN b INT DEFAULT NULL").unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        let err = parse_statements("ALTER TABLE t DROP COLUMN a, b").unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        let err = parse_statements("ALTER TABLE t ADD COLUMN b INT, ADD COLUMN c INT").unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
    }

    #[test]
    fn unsupported_ddl_and_dml_report_planned_phases() {
        for (sql, feature, stage) in [
            (
                "CREATE TABLE t (a INT) PARTITION BY RANGE(a)",
                "PARTITION BY",
                "phase 1",
            ),
            (
                "CREATE TABLE t (a INT) AGGREGATE KEY(a)",
                "AGGREGATE KEY",
                "phase 1–2",
            ),
            (
                "ALTER TABLE t RENAME TO u",
                "ALTER TABLE",
                "phase 0 unsupported; only ADD/DROP COLUMN is supported in M7",
            ),
            (
                "ALTER TABLE IF EXISTS t ADD COLUMN b INT",
                "ALTER TABLE IF EXISTS",
                "no planned phase",
            ),
            ("CREATE INDEX idx ON t(a)", "CREATE INDEX", "phase 2"),
            (
                "CREATE UNIQUE INDEX idx ON t(a)",
                "CREATE UNIQUE INDEX",
                "unsupported in phase 1; no committed later phase",
            ),
            (
                "CREATE MATERIALIZED VIEW v AS SELECT 1",
                "CREATE MATERIALIZED VIEW",
                "phase 4",
            ),
            (
                "CREATE DYNAMIC TABLE t AS SELECT 1",
                "CREATE DYNAMIC TABLE",
                "phase 4",
            ),
            ("UPDATE t SET a = 1", "UPDATE", "WHERE primary-key"),
            ("DELETE FROM t", "DELETE", "WHERE primary-key"),
            ("UPDATE t SET a = 1 FROM u", "UPDATE", "no JOIN"),
            ("DELETE FROM t WHERE id = 1 LIMIT 1", "DELETE", "no LIMIT"),
            ("INSERT OVERWRITE t SELECT 1", "INSERT OVERWRITE", "phase 1"),
            (
                "CREATE TABLE t (a INT) ORDER BY(a)",
                "ORDER BY",
                "no planned phase",
            ),
            (
                "CREATE TABLE t (a INT, b INT) UNIQUE KEY(a) UNIQUE KEY(b)",
                "secondary UNIQUE",
                "unsupported in phase 1; no committed later phase",
            ),
            (
                "CREATE TABLE t (a INT, UNIQUE KEY u(a))",
                "secondary UNIQUE",
                "unsupported in phase 1; no committed later phase",
            ),
            (
                "CREATE TABLE t (a INT UNIQUE)",
                "secondary UNIQUE",
                "unsupported in phase 1; no committed later phase",
            ),
        ] {
            let error = parse_statements(sql).unwrap_err();
            assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
            assert!(error.message().contains(feature), "{sql}: {error}");
            assert!(error.message().contains(stage), "{sql}: {error}");
        }
    }
    #[test]
    fn with_and_explain_preserve_dml_restrictions() {
        for dml in [
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "INSERT OVERWRITE t SELECT 1",
            "INSERT OVERWRITE DIRECTORY 'out' SELECT * FROM c",
        ] {
            let plain = parse_statements(dml).unwrap_err();
            for prefix in [
                "WITH c AS (SELECT 1) ",
                "EXPLAIN ",
                "EXPLAIN ANALYZE ",
                "EXPLAIN WITH c AS (SELECT 1) ",
                "EXPLAIN ANALYZE WITH c AS (SELECT 1) ",
            ] {
                let sql = format!("{prefix}{dml}");
                let error = parse_statements(&sql).unwrap_err();
                assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
                assert_eq!(error.message(), plain.message(), "{sql}");
            }
        }
    }

    #[test]
    fn parenthesized_queries_preserve_dml_restrictions() {
        for dml in [
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "INSERT OVERWRITE t SELECT 1",
            "INSERT OVERWRITE DIRECTORY 'out' SELECT * FROM c",
        ] {
            let plain = parse_statements(dml).unwrap_err();
            for sql in [
                format!("({dml})"),
                format!("(WITH c AS (SELECT 1) {dml})"),
                format!("((WITH c AS (SELECT 1) {dml}))"),
                format!("EXPLAIN ({dml})"),
                format!("EXPLAIN (WITH c AS (SELECT 1) {dml})"),
                format!("EXPLAIN ANALYZE ((WITH c AS (SELECT 1) {dml}))"),
            ] {
                let error = parse_statements(&sql)
                    .err()
                    .unwrap_or_else(|| panic!("{sql} should be rejected"));
                assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
                assert_eq!(error.message(), plain.message(), "{sql}");
            }
        }
    }

    #[test]
    fn nested_queries_preserve_dml_restrictions() {
        for (sql, dml) in [
            (
                "SELECT 1 UNION ALL (WITH c AS (SELECT 1) UPDATE t SET a = 1)",
                "UPDATE t SET a = 1",
            ),
            (
                "WITH c AS (DELETE FROM t RETURNING a) SELECT * FROM c",
                "DELETE FROM t RETURNING a",
            ),
            (
                "EXPLAIN ((WITH c AS (SELECT 1) INSERT OVERWRITE t SELECT * FROM c) EXCEPT SELECT 2)",
                "INSERT OVERWRITE t SELECT 1",
            ),
            (
                "SELECT * FROM (WITH c AS (SELECT 1) INSERT OVERWRITE DIRECTORY 'out' SELECT * FROM c) AS d",
                "INSERT OVERWRITE DIRECTORY 'out' SELECT 1",
            ),
            (
                "INSERT INTO t SELECT (WITH c AS (DELETE FROM t RETURNING a) SELECT * FROM c)",
                "DELETE FROM t RETURNING a",
            ),
        ] {
            let plain = parse_statements(dml).unwrap_err();
            let error = parse_statements(sql).unwrap_err();
            assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
            assert_eq!(error.message(), plain.message(), "{sql}");
        }
    }

    #[test]
    fn simple_primary_key_update_and_delete_parse() {
        for sql in [
            "UPDATE t SET a = 1 WHERE id = 1",
            "UPDATE db.t SET a = 1, b = 2 WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
            "DELETE FROM db.t WHERE id IN (1, 2, 3)",
        ] {
            let statements = parse_statements(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(statements.len(), 1, "{sql}");
            match statements[0] {
                ParsedStatement::Sql(_) => {}
                _ => panic!("{sql}: expected Sql statement"),
            }
        }
    }

    #[test]
    fn nested_queries_allow_supported_statements() {
        for sql in [
            "(SELECT 1)",
            "((WITH c AS (SELECT 1) SELECT * FROM c))",
            "(WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c)",
            "EXPLAIN (SELECT 1)",
            "EXPLAIN ANALYZE ((SELECT 1))",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "EXPLAIN SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN WITH c AS (SELECT 1) SELECT * FROM c",
            "EXPLAIN ANALYZE WITH c AS (SELECT 1) SELECT * FROM c",
            "SELECT 1 UNION SELECT 2",
            "EXPLAIN (WITH c AS (SELECT 1 UNION ALL SELECT 2) SELECT * FROM c)",
            "INSERT INTO t SELECT * FROM (SELECT 1 UNION ALL SELECT 2) AS d",
        ] {
            assert!(matches!(
                parse_statements(sql)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"))
                    .as_slice(),
                [ParsedStatement::Sql(_)]
            ));
        }
    }
    #[test]
    fn parses_create_external_catalog_properties() {
        let statements = parse_statements(
            "CREATE EXTERNAL CATALOG IF NOT EXISTS ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='/tmp/wh')",
        )
        .unwrap();
        match &statements[0] {
            ParsedStatement::Ddl(Ddl::CreateExternalCatalog {
                name,
                if_not_exists: true,
                kind: ExternalCatalogKind::IcebergFilesystem,
                properties,
            }) => {
                assert_eq!(name, "ice");
                assert_eq!(
                    properties.get("warehouse").map(String::as_str),
                    Some("/tmp/wh")
                );
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn rejects_illegal_external_catalog_properties_at_parse() {
        // M9-8A §2.3：iceberg_rest uri 接受 https://；其他 scheme 仍为 InvalidArgument。
        let https_ok = parse_statements(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='https://127.0.0.1/v1', 'warehouse'='/tmp/wh')",
        )
        .unwrap();
        assert!(matches!(
            https_ok.as_slice(),
            [ParsedStatement::Ddl(Ddl::CreateExternalCatalog { .. })]
        ));
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='ftp://127.0.0.1/v1', 'warehouse'='/tmp/wh')",
            &["http:// or https://"],
        );
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='http://user:pass@127.0.0.1/v1', 'warehouse'='/tmp/wh')",
            &["userinfo"],
        );
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1')",
            &["warehouse"],
        );
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1', 'warehouse'='')",
            &["warehouse"],
        );
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1', 'warehouse'='s3://bkt/wh')",
            &["storage.endpoint"],
        );
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1', 'warehouse'='/tmp/wh', 'token'='a', 'credential'='b')",
            &["token", "credential"],
        );
        invalid_sql(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='s3://bkt/wh')",
            &["storage.endpoint"],
        );
    }

    #[test]
    fn parses_create_drop_show_secret_ddl_and_redacts_debug() {
        let stmts = crate::parse_statements(
            "CREATE SECRET IF NOT EXISTS s3_prod (                'type' = 's3',                 'access_key' = 'AKIA_EXAMPLE',                 'secret_key' = 'TOP_SECRET_VALUE',                 'region' = 'us-west-2',                 'endpoint' = 'http://127.0.0.1:9000',                 'allow_http' = 'true'            );             CREATE SECRET kafka_prod (                'type' = 'kafka',                 'sasl_mechanism' = 'SCRAM-SHA-256',                 'sasl_username' = 'kafka_u',                 'sasl_password' = 'kafka_secret_pw'            );             SHOW SECRETS;             DROP SECRET IF EXISTS s3_prod;             DROP SECRET kafka_prod;",
        )
        .unwrap();
        assert_eq!(stmts.len(), 5);
        match &stmts[0] {
            crate::ParsedStatement::Ddl(Ddl::CreateSecret {
                name,
                if_not_exists,
                payload,
            }) => {
                assert_eq!(name, "s3_prod");
                assert!(*if_not_exists);
                assert_eq!(payload.kind(), ferrolap_catalog::SecretKind::S3);
                let dbg = format!("{:?}", stmts[0]);
                assert!(!dbg.contains("TOP_SECRET_VALUE"));
                assert!(!dbg.contains("AKIA_EXAMPLE"));
            }
            other => panic!("unexpected: {other:?}"),
        }
        match &stmts[1] {
            crate::ParsedStatement::Ddl(Ddl::CreateSecret {
                name,
                if_not_exists,
                payload,
            }) => {
                assert_eq!(name, "kafka_prod");
                assert!(!if_not_exists);
                assert_eq!(payload.kind(), ferrolap_catalog::SecretKind::Kafka);
                let dbg = format!("{:?}", stmts[1]);
                assert!(!dbg.contains("kafka_secret_pw"));
            }
            other => panic!("unexpected: {other:?}"),
        }
        assert_eq!(stmts[2], crate::ParsedStatement::ShowSecrets);
        assert_eq!(
            stmts[3],
            crate::ParsedStatement::Ddl(Ddl::DropSecret {
                name: "s3_prod".to_owned(),
                if_exists: true,
            })
        );
        assert_eq!(
            stmts[4],
            crate::ParsedStatement::Ddl(Ddl::DropSecret {
                name: "kafka_prod".to_owned(),
                if_exists: false,
            })
        );

        // 非法类型、缺字段、多余字段、重复字段均报错
        for bad in [
            "CREATE SECRET s1 ('type' = 'gcs', 'access_key' = 'a', 'secret_key' = 'b')",
            "CREATE SECRET s1 ('type' = 's3', 'access_key' = 'a')",
            "CREATE SECRET s1 ('type' = 's3', 'access_key' = 'a', 'secret_key' = 'b', 'extra' = '1')",
            "CREATE SECRET s1 ('type' = 's3', 'access_key' = 'a', 'access_key' = 'b', 'secret_key' = 'c')",
            "CREATE SECRET s1 ('type' = 'kafka', 'sasl_mechanism' = 'PLAIN', 'sasl_username' = 'u')",
        ] {
            let err = crate::parse_statements(bad).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{bad}");
        }
    }

    #[test]
    fn secret_syntax_errors_do_not_echo_unquoted_property_values() {
        for sql in [
            "CREATE SECRET s1 ('type' = 's3', 'access_key' = 'AKOK', 'secret_key' = LEAKVALUE_UNQUOTED)",
            "CREATE SECRET s1 ('type' = 's3', 'access_key' = 'AKOK', 'secret_key' = 'x' LEAKVALUE_UNQUOTED)",
            "DROP SECRET s1 LEAKVALUE_UNQUOTED",
            "CREATE SECRET s1 (LEAKVALUE_UNQUOTED = 's3')",
        ] {
            let err = parse_statements(sql).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Parse, "{sql}: {err}");
            assert!(
                !err.message().contains("LEAKVALUE_UNQUOTED"),
                "{sql}: {err}"
            );
            assert!(
                err.message()
                    .contains("invalid CREATE SECRET or DROP SECRET syntax"),
                "{sql}: {err}"
            );
        }
    }
}
