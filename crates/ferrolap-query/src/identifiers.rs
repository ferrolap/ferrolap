use std::collections::BTreeMap;
use std::ops::ControlFlow;

use datafusion::catalog::TableFunctionArgs;
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult};
use datafusion::execution::SessionState;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::sql::planner::object_name_to_table_reference;
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_sql::{Ident as PolicyIdent, IdentifierPolicy, MySqlPolicy};
use sqlparser::ast::{
    BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, JoinConstraint, JoinOperator, ObjectName, ObjectNamePart,
    OrderByKind, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator,
    TableAlias, TableFactor, TableWithJoins, Visit, VisitMut, Visitor, VisitorMut, With,
};

use crate::iceberg::SnapshotSelector;
use crate::table_version::table_version_to_selector;

use super::information_schema;
use super::{catalog::Schemas, query_error};
type Ctes = BTreeMap<String, Vec<Ident>>;

fn matches(reference: &Ident, defined: &Ident) -> bool {
    MySqlPolicy.column_matches(&PolicyIdent::from(reference), &defined.value)
}

fn unique<T>(mut candidates: impl Iterator<Item = T>, name: &Ident) -> Result<Option<T>> {
    let first = candidates.next();
    if candidates.next().is_some() {
        return Err(Error::new(
            ErrorKind::AmbiguousColumn,
            format!("column or alias '{name}' is ambiguous"),
        ));
    }
    Ok(first)
}

pub(super) fn check_read_only(query: &Query) -> Result<()> {
    struct ReadOnly;
    impl Visitor for ReadOnly {
        type Break = Error;

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Error> {
            fn read_only(body: &SetExpr) -> bool {
                match body {
                    SetExpr::Insert(_)
                    | SetExpr::Update(_)
                    | SetExpr::Delete(_)
                    | SetExpr::Merge(_) => false,
                    SetExpr::SetOperation { left, right, .. } => {
                        read_only(left) && read_only(right)
                    }
                    _ => true,
                }
            }
            if !read_only(&query.body) || !query.locks.is_empty() {
                return ControlFlow::Break(Error::unsupported("expected a read-only SELECT"));
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Error> {
            if select.into.is_some() {
                return ControlFlow::Break(Error::unsupported(
                    "SELECT INTO is not implemented in M2",
                ));
            }
            ControlFlow::Continue(())
        }
    }
    flow_result(query.visit(&mut ReadOnly))
}

/// Table name plus optional snapshot selector from a version clause (M9-3B).
pub(super) type TableRefs = BTreeMap<ObjectName, SnapshotSelector>;

// Resolve CTE aliases before DataFusion's exact-name lookup. Collect only
// catalog tables, so table-valued function names never become snapshot lookups.
//
// When `database` is the virtual `information_schema` (any ASCII case), rewrite
// unqualified virtual view names to canonical lowercase. Qualified virtual
// schema/view names are always rewritten to canonical form.
//
// Version clauses are folded into SnapshotSelector and stripped from the AST
// before DataFusion planning. Conflicting selectors for the same table name in
// one statement are rejected.
pub(super) fn resolve_tables(
    query: &mut Query,
    database: Option<&str>,
) -> Result<TableRefs> {
    collect_tables(query, None, database)
}

// Like `resolve_tables`, but also qualifies every unqualified catalog table with
// the view's own database, so a view binds and plans the same way no matter
// which database (if any) the caller has selected. CTE names keep their scope.
pub(super) fn resolve_view_tables(
    query: &mut Query,
    database: &str,
) -> Result<TableRefs> {
    collect_tables(query, Some(Ident::new(database)), None)
}

fn canonicalize_information_schema_name(name: &mut ObjectName, current_db: Option<&str>) {
    match name.0.as_mut_slice() {
        [
            ObjectNamePart::Identifier(db),
            ObjectNamePart::Identifier(table),
        ] => {
            if information_schema::matches_schema_name(&db.value) {
                db.value = information_schema::SCHEMA_NAME.to_owned();
                if let Some(view) = information_schema::canonical_view_name(&table.value) {
                    table.value = view.to_owned();
                }
            }
        }
        [ObjectNamePart::Identifier(table)] => {
            if current_db.is_some_and(information_schema::matches_schema_name)
                && let Some(view) = information_schema::canonical_view_name(&table.value)
            {
                table.value = view.to_owned();
            }
        }
        _ => {}
    }
}

fn collect_tables(
    query: &mut Query,
    qualify: Option<Ident>,
    current_db: Option<&str>,
) -> Result<TableRefs> {
    struct Names<'a> {
        ctes: Vec<Ident>,
        frames: Vec<(usize, Option<With>)>,
        tables: TableRefs,
        qualify: Option<Ident>,
        current_db: Option<&'a str>,
    }
    impl<'a> VisitorMut for Names<'a> {
        type Break = Error;

        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Error> {
            let base = self.ctes.len();
            let mut with = query.with.take();
            if let Some(with) = &mut with {
                for cte in &mut with.cte_tables {
                    if with.recursive
                        && let SetExpr::SetOperation {
                            op: SetOperator::Union,
                            left,
                            right,
                            ..
                        } = cte.query.body.as_mut()
                    {
                        VisitMut::visit(left, self)?;
                        self.ctes.push(cte.alias.name.clone());
                        VisitMut::visit(right, self)?;
                    } else {
                        VisitMut::visit(&mut cte.query, self)?;
                        self.ctes.push(cte.alias.name.clone());
                    }
                }
            }
            self.frames.push((base, with));
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Error> {
            let (base, with) = self.frames.pop().expect("query scope");
            self.ctes.truncate(base);
            query.with = with;
            ControlFlow::Continue(())
        }

        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Error> {
            let TableFactor::Table {
                name,
                args: None,
                version,
                ..
            } = factor
            else {
                return ControlFlow::Continue(());
            };

            // Fold and strip the version clause before DataFusion sees the AST.
            let selector = match version.take() {
                None => SnapshotSelector::Current,
                Some(v) => match table_version_to_selector(&v) {
                    Ok(sel) => sel,
                    Err(error) => return ControlFlow::Break(error),
                },
            };

            if let [ObjectNamePart::Identifier(ident)] = name.0.as_mut_slice()
                && let Some(cte) = self.ctes.iter().rev().find(|cte| matches(ident, cte))
            {
                *ident = cte.clone();
                // CTE references cannot carry a version clause.
                if selector != SnapshotSelector::Current {
                    return ControlFlow::Break(Error::unsupported(
                        "table version clause on a CTE reference is unsupported",
                    ));
                }
            } else {
                if let Some(database) = &self.qualify
                    && name.0.len() == 1
                {
                    name.0
                        .insert(0, ObjectNamePart::Identifier(database.clone()));
                }
                canonicalize_information_schema_name(name, self.current_db);
                if let Some(existing) = self.tables.get(name) {
                    if *existing != selector {
                        return ControlFlow::Break(Error::invalid_argument(format!(
                            "table '{name}' is referenced with conflicting version clauses in one statement"
                        )));
                    }
                } else {
                    self.tables.insert(name.clone(), selector);
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut names = Names {
        ctes: Vec::new(),
        frames: Vec::new(),
        tables: BTreeMap::new(),
        qualify,
        current_db,
    };
    flow_result(VisitMut::visit(query, &mut names))?;
    Ok(names.tables)
}

pub(super) fn rewrite(
    query: &mut Query,
    database: Option<&str>,
    schemas: &Schemas,
    state: &SessionState,
) -> Result<()> {
    Binder {
        database,
        schemas,
        state,
    }
    .query(query, &Ctes::new(), &[])?;
    Ok(())
}

#[derive(Clone)]
struct Column {
    name: Ident,
    expr: Expr,
}

impl Column {
    fn project(self) -> SelectItem {
        if column_ident(&self.expr).is_some_and(|name| name.value == self.name.value) {
            SelectItem::UnnamedExpr(self.expr)
        } else {
            SelectItem::ExprWithAlias {
                expr: self.expr,
                alias: self.name,
            }
        }
    }
}

struct Relation {
    qualifier: Vec<Ident>,
    alias: bool,
    columns: Vec<Column>,
}

#[derive(Default)]
struct Scope {
    relations: Vec<Relation>,
    visible: Vec<Column>,
    merged: bool,
}

impl Scope {
    fn add(&mut self, mut other: Self) {
        self.relations.append(&mut other.relations);
        self.visible.append(&mut other.visible);
        self.merged |= other.merged;
    }

    fn relation(&self, qualifier: &[Ident]) -> Result<Option<&Relation>> {
        unique(
            self.relations.iter().filter(|relation| {
                relation.qualifier.len() >= qualifier.len()
                    && relation.qualifier[relation.qualifier.len() - qualifier.len()..]
                        .iter()
                        .zip(qualifier)
                        .all(|(defined, reference)| {
                            if relation.alias {
                                matches(reference, defined)
                            } else {
                                reference.value == defined.value
                            }
                        })
            }),
            qualifier.last().expect("nonempty qualifier"),
        )
    }

    fn column(&self, qualifier: &[Ident], name: &Ident) -> Result<Option<&Column>> {
        let columns = if qualifier.is_empty() {
            &self.visible
        } else if let Some(relation) = self.relation(qualifier)? {
            &relation.columns
        } else {
            return Ok(None);
        };
        unique(
            columns.iter().filter(|column| matches(name, &column.name)),
            name,
        )
    }
}

struct Binder<'a> {
    database: Option<&'a str>,
    schemas: &'a Schemas,
    state: &'a SessionState,
}

impl Binder<'_> {
    fn query(&self, query: &mut Query, inherited: &Ctes, outer: &[&Scope]) -> Result<Vec<Ident>> {
        let mut ctes = inherited.clone();
        if let Some(with) = &mut query.with {
            for cte in &mut with.cte_tables {
                let name = cte.alias.name.value.clone();
                if with.recursive
                    && let SetExpr::SetOperation {
                        op: SetOperator::Union,
                        left,
                        right,
                        ..
                    } = cte.query.body.as_mut()
                {
                    let (_, columns) = self.set(left, &ctes, outer)?;
                    ctes.insert(name, alias_columns(Some(&cte.alias), columns));
                    self.set(right, &ctes, outer)?;
                } else {
                    let columns = self.query(&mut cte.query, &ctes, outer)?;
                    ctes.insert(name, alias_columns(Some(&cte.alias), columns));
                }
            }
        }

        let (scope, output) = self.set(&mut query.body, &ctes, outer)?;
        if let Some(order) = &mut query.order_by
            && let OrderByKind::Expressions(expressions) = &mut order.kind
        {
            let mut visitor = self.visitor(&ctes, &scope, outer, &output);
            flow_result(expressions.visit(&mut visitor))?;
        }
        // DataFusion 55.3.0 在未限定列名上会把 ORDER BY 输出别名改写成另一个
        // 同名输入列（https://github.com/apache/datafusion/issues/27795 ，
        // GROUP BY 变体 https://github.com/apache/datafusion/issues/27814）。
        // 修复在 v57。这里在别名确实遮蔽输入列时，把排序提到只含输出列的外层查询。
        // 判定本身不能失败：JOIN 两侧同名时未限定查找会有歧义，那只说明存在同名输入列。
        //
        // 没有 GROUP BY、也没有聚合时，HAVING 作为投影之后的行过滤（M7 JDBC
        // DatabaseMetaData）。外提到只含输出列的查询后，同名 SELECT 别名按别名
        // 表达式求值，不再绑到源列，也不再要求出现在 GROUP BY 中。
        let lift_having = if let SetExpr::Select(select) = query.body.as_ref() {
            should_lift_having_as_filter(select, &scope, &output)
        } else {
            false
        };
        if !lift_having
            && let SetExpr::Select(select) = query.body.as_mut()
            && should_merge_having_to_where(select)
        {
            merge_having_into_where(select);
        }
        let lift_order = if let Some(order) = &query.order_by
            && let OrderByKind::Expressions(expressions) = &order.kind
            && let SetExpr::Select(select) = query.body.as_ref()
        {
            should_lift_shadowed_order(select, &scope, &output, expressions)
        } else {
            false
        };
        if lift_having || lift_order {
            if lift_having {
                rewrite_order_by_to_select_outputs(query, &output);
            }
            lift_shadowed_order(query, &output, lift_having);
        }
        Ok(output)
    }

    fn set(&self, set: &mut SetExpr, ctes: &Ctes, outer: &[&Scope]) -> Result<(Scope, Vec<Ident>)> {
        let columns = match set {
            SetExpr::Select(select) => return self.select(select, ctes, outer),
            SetExpr::Query(query) => self.query(query, ctes, outer)?,
            SetExpr::SetOperation { left, right, .. } => {
                let (_, output) = self.set(left, ctes, outer)?;
                self.set(right, ctes, outer)?;
                output
            }
            SetExpr::Values(values) => values
                .rows
                .first()
                .into_iter()
                .flat_map(|row| (1..=row.len()).map(|i| Ident::new(format!("column{i}"))))
                .collect(),
            _ => Vec::new(),
        };
        Ok((Scope::default(), columns))
    }

    fn select(
        &self,
        select: &mut Select,
        ctes: &Ctes,
        outer: &[&Scope],
    ) -> Result<(Scope, Vec<Ident>)> {
        let mut scope = Scope::default();
        let mut from = std::mem::take(&mut select.from);
        for relation in &mut from {
            scope.add(self.joined(relation, ctes, outer)?);
        }
        let mut having = select.having.take();
        let mut group_by = std::mem::replace(
            &mut select.group_by,
            sqlparser::ast::GroupByExpr::Expressions(vec![], vec![]),
        );
        let mut projection = std::mem::take(&mut select.projection);
        let mut visitor = self.visitor(ctes, &scope, outer, &[]);
        flow_result(select.visit(&mut visitor))?;

        let mut output = Vec::new();
        for mut item in projection.drain(..) {
            let original = match &item {
                SelectItem::UnnamedExpr(expr) => Some(
                    column_ident(expr)
                        .cloned()
                        .unwrap_or_else(|| Ident::with_quote('`', expr.to_string())),
                ),
                _ => None,
            };
            flow_result(VisitMut::visit(&mut item, &mut visitor))?;
            match &mut item {
                SelectItem::UnnamedExpr(expr) => {
                    let rewritten = column_ident(expr);
                    if let Some(original) = original {
                        if rewritten.is_none_or(|name| name.value != original.value) {
                            item = SelectItem::ExprWithAlias {
                                expr: expr.clone(),
                                alias: original.clone(),
                            };
                        }
                        output.push(original);
                    } else {
                        output.push(Ident::new(expr.to_string()));
                    }
                }
                SelectItem::ExprWithAlias { alias, .. } => output.push(alias.clone()),
                SelectItem::ExprWithAliases { aliases, .. } => {
                    output.extend(aliases.iter().cloned())
                }
                SelectItem::Wildcard(options) if scope.merged && *options == Default::default() => {
                    output.extend(scope.visible.iter().map(|column| column.name.clone()));
                    select
                        .projection
                        .extend(scope.visible.iter().cloned().map(Column::project));
                    continue;
                }
                SelectItem::Wildcard(_) => {
                    output.extend(scope.visible.iter().map(|column| column.name.clone()))
                }
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    _,
                ) => {
                    let qualifier = object_idents(name);
                    if !qualifier.is_empty()
                        && let Some(relation) = scope.relation(&qualifier)?
                    {
                        if relation.alias {
                            *name = ObjectName::from(relation.qualifier.clone());
                        }
                        output.extend(relation.columns.iter().map(|column| column.name.clone()));
                    }
                }
                SelectItem::QualifiedWildcard(..) => {}
            }
            select.projection.push(item);
        }
        let mut visitor = self.visitor(ctes, &scope, outer, &output);
        flow_result(VisitMut::visit(&mut having, &mut visitor))?;
        visitor.input_columns_first = true;
        flow_result(VisitMut::visit(&mut group_by, &mut visitor))?;
        select.having = having;
        select.group_by = group_by;
        select.from = from;
        Ok((scope, output))
    }

    fn joined(&self, joined: &mut TableWithJoins, ctes: &Ctes, outer: &[&Scope]) -> Result<Scope> {
        let mut left = self.factor(&mut joined.relation, ctes, outer)?;
        for join in &mut joined.joins {
            let mut right = self.factor(&mut join.relation, ctes, outer)?;
            let use_right = matches!(
                join.join_operator,
                JoinOperator::Right(_) | JoinOperator::RightOuter(_)
            );
            let full = matches!(join.join_operator, JoinOperator::FullOuter(_));
            let constraint = match &mut join.join_operator {
                JoinOperator::Join(c)
                | JoinOperator::Inner(c)
                | JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::CrossJoin(c)
                | JoinOperator::StraightJoin(c) => Some(c),
                _ => None,
            };
            match constraint {
                Some(constraint @ (JoinConstraint::Using(_) | JoinConstraint::Natural)) => {
                    let names: Vec<_> = match constraint {
                        JoinConstraint::Using(names) => names
                            .iter()
                            .map(|name| match object_idents(name).as_slice() {
                                [name] => Ok(name.clone()),
                                _ => Err(Error::invalid_argument(
                                    "USING requires unqualified column names",
                                )),
                            })
                            .collect::<Result<_>>()?,
                        _ => left
                            .visible
                            .iter()
                            .filter(|column| {
                                right
                                    .visible
                                    .iter()
                                    .any(|other| matches(&column.name, &other.name))
                            })
                            .map(|column| column.name.clone())
                            .collect(),
                    };
                    let mut predicates = Vec::new();
                    let mut merged = Vec::new();
                    for name in names {
                        let missing = || {
                            Error::new(
                                ErrorKind::ColumnNotFound,
                                format!("join column '{name}' not found"),
                            )
                        };
                        let lhs = left.column(&[], &name)?.ok_or_else(missing)?;
                        let rhs = right.column(&[], &name)?.ok_or_else(missing)?;
                        predicates.push(binary(
                            lhs.expr.clone(),
                            BinaryOperator::Eq,
                            rhs.expr.clone(),
                        ));
                        let expr = if full {
                            coalesce(lhs.expr.clone(), rhs.expr.clone())
                        } else if use_right {
                            rhs.expr.clone()
                        } else {
                            lhs.expr.clone()
                        };
                        merged.push(Column {
                            name: lhs.name.clone(),
                            expr,
                        });
                    }
                    if let Some(predicate) = predicates
                        .into_iter()
                        .reduce(|left, right| binary(left, BinaryOperator::And, right))
                    {
                        let retained = |column: &Column| {
                            !merged.iter().any(|key| matches(&key.name, &column.name))
                        };
                        left.visible.retain(retained);
                        right.visible.retain(retained);
                        merged.append(&mut left.visible);
                        left.visible = merged;
                        left.merged = true;
                        *constraint = JoinConstraint::On(predicate);
                    } else {
                        *constraint = JoinConstraint::None;
                    }
                    left.add(right);
                }
                Some(JoinConstraint::On(expr)) => {
                    left.add(right);
                    flow_result(expr.visit(&mut self.visitor(ctes, &left, outer, &[])))?;
                }
                _ => left.add(right),
            }
        }
        Ok(left)
    }

    fn factor(&self, factor: &mut TableFactor, ctes: &Ctes, outer: &[&Scope]) -> Result<Scope> {
        let (mut qualifier, alias, names, is_cte) = match factor {
            TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } => {
                let qualifier = object_idents(name);
                let is_cte =
                    matches!(qualifier.as_slice(), [table] if ctes.contains_key(&table.value));
                let names = match qualifier.as_slice() {
                    [table] => ctes.get(&table.value).cloned().unwrap_or_else(|| {
                        self.table_columns(self.database.unwrap_or(""), &table.value)
                    }),
                    [.., database, table] => self.table_columns(&database.value, &table.value),
                    [] => Vec::new(),
                };
                let qualifier = match (qualifier.as_slice(), self.database) {
                    ([table], Some(db)) if !ctes.contains_key(&table.value) => {
                        vec![Ident::with_quote('`', db), table.clone()]
                    }
                    _ => qualifier,
                };
                (qualifier, alias.as_ref(), names, is_cte)
            }
            TableFactor::Table {
                name,
                args: Some(args),
                alias,
                ..
            } => {
                // DataFusion names an unaliased scan of this AST form `name()`.
                let name = name
                    .0
                    .first()
                    .and_then(|part| part.as_ident())
                    .ok_or_else(|| Error::invalid_argument("expected a table function name"))?
                    .to_string();
                let columns = self
                    .function_columns(&name, &args.args, false)
                    .map_err(query_error)?;
                (
                    vec![Ident::with_quote('`', format!("{name}()"))],
                    alias.as_ref(),
                    columns,
                    false,
                )
            }
            TableFactor::Function {
                name, args, alias, ..
            } => {
                let reference =
                    object_name_to_table_reference(name.clone(), false).map_err(query_error)?;
                let name = reference.table();
                let columns = self
                    .function_columns(name, args, true)
                    .map_err(query_error)?;
                (
                    vec![Ident::with_quote('`', name)],
                    alias.as_ref(),
                    columns,
                    false,
                )
            }
            TableFactor::TableFunction { alias, .. } => {
                (Vec::new(), alias.as_ref(), Vec::new(), false)
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => (
                Vec::new(),
                alias.as_ref(),
                self.query(subquery, ctes, outer)?,
                false,
            ),
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                let scope = self.joined(table_with_joins, ctes, outer)?;
                if alias.is_none() {
                    return Ok(scope);
                }
                (
                    Vec::new(),
                    alias.as_ref(),
                    scope
                        .visible
                        .into_iter()
                        .map(|column| column.name)
                        .collect(),
                    false,
                )
            }
            _ => return Ok(Scope::default()),
        };
        if let Some(alias) = alias {
            qualifier = vec![alias.name.clone()];
        }
        let columns: Vec<_> = alias_columns(alias, names)
            .into_iter()
            .map(|name| {
                let expr = if qualifier.is_empty() {
                    Expr::Identifier(name.clone())
                } else {
                    Expr::CompoundIdentifier(
                        qualifier.iter().cloned().chain([name.clone()]).collect(),
                    )
                };
                Column { name, expr }
            })
            .collect();
        Ok(Scope {
            visible: columns.clone(),
            relations: vec![Relation {
                qualifier,
                alias: alias.is_some() || is_cte,
                columns,
            }],
            merged: false,
        })
    }

    fn function_columns(
        &self,
        name: &str,
        args: &[FunctionArg],
        allow_named: bool,
    ) -> DfResult<Vec<Ident>> {
        let function =
            self.state.table_functions().get(name).ok_or_else(|| {
                DataFusionError::Plan(format!("table function '{name}' not found"))
            })?;
        let schema = DFSchema::empty();
        // Match DataFusion's argument coercion and constant folding before asking
        // the registered function for its provider. Its schema can depend on the arguments.
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_config_options(self.state.config_options().clone())
                .with_query_execution_start_time(
                    self.state.execution_props().query_execution_start_time,
                )
                .build(),
        );
        let args = args
            .iter()
            .map(|arg| {
                let expr = match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => expr,
                    FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(expr),
                        ..
                    } if allow_named => expr,
                    _ => {
                        return Err(DataFusionError::Plan(format!(
                            "Unsupported function argument: {arg}"
                        )));
                    }
                };
                let expr = self.state.create_logical_expr_from_sql_expr(
                    sqlparser::ast::ExprWithAlias {
                        expr: expr.clone(),
                        alias: None,
                    },
                    &schema,
                )?;
                simplifier
                    .coerce(expr, &schema)
                    .and_then(|expr| simplifier.simplify(expr))
            })
            .collect::<DfResult<Vec<_>>>()?;
        let provider =
            function.create_table_provider_with_args(TableFunctionArgs::new(&args, self.state))?;
        Ok(provider
            .schema()
            .fields()
            .iter()
            .map(|field| Ident::with_quote('`', field.name()))
            .collect())
    }

    fn table_columns(&self, db: &str, table: &str) -> Vec<Ident> {
        self.schemas
            .get(&(db.to_owned(), table.to_owned()))
            .into_iter()
            .flat_map(|schema| {
                schema
                    .fields()
                    .iter()
                    .map(|field| Ident::with_quote('`', field.name()))
            })
            .collect()
    }

    fn visitor<'a>(
        &'a self,
        ctes: &'a Ctes,
        scope: &'a Scope,
        outer: &'a [&'a Scope],
        aliases: &'a [Ident],
    ) -> References<'a> {
        References {
            binder: self,
            ctes,
            scope,
            outer,
            aliases,
            input_columns_first: false,
            nested: 0,
        }
    }
}

struct References<'a> {
    binder: &'a Binder<'a>,
    ctes: &'a Ctes,
    scope: &'a Scope,
    outer: &'a [&'a Scope],
    aliases: &'a [Ident],
    input_columns_first: bool,
    nested: usize,
}

impl VisitorMut for References<'_> {
    type Break = Error;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Error> {
        if self.nested == 0 {
            let outer = std::iter::once(self.scope)
                .chain(self.outer.iter().copied())
                .collect::<Vec<_>>();
            if let Err(error) = self.binder.query(query, self.ctes, &outer) {
                return ControlFlow::Break(error);
            }
        }
        self.nested += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Error> {
        self.nested -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Error> {
        if self.nested == 0
            && let Err(error) = self.reference(expr)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }
}

fn system_variable(name: &Ident) -> bool {
    name.quote_style.is_none() && name.value.starts_with("@@")
}

impl References<'_> {
    fn reference(&self, expr: &mut Expr) -> Result<()> {
        let (qualifier, name) = match expr {
            Expr::Identifier(name) if system_variable(name) => return Ok(()),
            Expr::CompoundIdentifier(parts) if parts.first().is_some_and(system_variable) => {
                return Ok(());
            }
            Expr::Identifier(name) => (&[][..], name),
            Expr::CompoundIdentifier(parts) => {
                let Some((name, qualifier)) = parts.split_last_mut() else {
                    return Ok(());
                };
                (&*qualifier, name)
            }
            _ => return Ok(()),
        };
        if qualifier.is_empty()
            && self.input_columns_first
            && let Some(column) = self.scope.column(qualifier, name)?
        {
            *expr = column.expr.clone();
            return Ok(());
        }
        if qualifier.is_empty()
            && let Some(alias) = unique(
                self.aliases.iter().filter(|alias| matches(name, alias)),
                name,
            )?
        {
            *name = alias.clone();
            return Ok(());
        }
        for scope in std::iter::once(self.scope).chain(self.outer.iter().copied()) {
            if let Some(column) = scope.column(qualifier, name)? {
                if qualifier.is_empty() && !scope.merged {
                    *name = column.name.clone();
                } else {
                    *expr = column.expr.clone();
                }
                break;
            }
            if !qualifier.is_empty() && scope.relation(qualifier)?.is_some() {
                break;
            }
        }
        Ok(())
    }
}

fn alias_columns(alias: Option<&TableAlias>, columns: Vec<Ident>) -> Vec<Ident> {
    match alias {
        Some(alias) if !alias.columns.is_empty() => alias
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect(),
        _ => columns,
    }
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

fn coalesce(left: Expr, right: Expr) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new("coalesce")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: [left, right]
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

fn column_ident(expr: &Expr) -> Option<&Ident> {
    match expr {
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdentifier(parts) => parts.last(),
        _ => None,
    }
}

fn object_idents(name: &ObjectName) -> Vec<Ident> {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().cloned())
        .collect()
}

fn flow_result(flow: ControlFlow<Error>) -> Result<()> {
    match flow {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

const ORDER_OUTPUT_ALIAS: &str = "__ferrolap_order_out";

/// 没有 GROUP BY、也没有聚合，且 HAVING 引用了同名遮蔽别名时，外提到投影后过滤。
fn should_lift_having_as_filter(select: &Select, scope: &Scope, output: &[Ident]) -> bool {
    if !having_without_group_or_aggregates(select) {
        return false;
    }
    having_references_shadowed_alias(select, scope, output)
}

/// 没有同名遮蔽别名时，把无 GROUP BY 的 HAVING 并进 WHERE，仍按源列过滤。
fn should_merge_having_to_where(select: &Select) -> bool {
    having_without_group_or_aggregates(select)
}

fn having_without_group_or_aggregates(select: &Select) -> bool {
    if select.having.is_none() {
        return false;
    }
    match &select.group_by {
        sqlparser::ast::GroupByExpr::Expressions(exprs, _) if exprs.is_empty() => {}
        _ => return false,
    }
    !select_has_aggregates(select)
}

fn shadowed_output_flags(select: &Select, scope: &Scope, output: &[Ident]) -> Option<Vec<bool>> {
    if output.len() != select.projection.len() || !output_names_unique(output) {
        return None;
    }
    let mut shadow = vec![false; output.len()];
    for (index, item) in select.projection.iter().enumerate() {
        match item {
            SelectItem::UnnamedExpr(_) => {}
            SelectItem::ExprWithAlias { expr, alias } => {
                if input_name_is_visible(scope, alias) && !expr_is_column(expr, alias) {
                    shadow[index] = true;
                }
            }
            _ => return None,
        }
    }
    Some(shadow)
}

fn having_references_shadowed_alias(select: &Select, scope: &Scope, output: &[Ident]) -> bool {
    let Some(having) = &select.having else {
        return false;
    };
    let Some(shadow) = shadowed_output_flags(select, scope, output) else {
        return false;
    };
    if !shadow.iter().any(|flag| *flag) {
        return false;
    }
    expr_hits_shadowed_output(having, output, &shadow)
}

fn expr_hits_shadowed_output(expr: &Expr, output: &[Ident], shadow: &[bool]) -> bool {
    match expr {
        Expr::Identifier(name) => output
            .iter()
            .zip(shadow)
            .any(|(column, shadowed)| *shadowed && matches(name, column)),
        Expr::InList { expr, list, .. } => {
            expr_hits_shadowed_output(expr, output, shadow)
                || list
                    .iter()
                    .any(|item| expr_hits_shadowed_output(item, output, shadow))
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => expr_hits_shadowed_output(expr, output, shadow),
        Expr::BinaryOp { left, right, .. } => {
            expr_hits_shadowed_output(left, output, shadow)
                || expr_hits_shadowed_output(right, output, shadow)
        }
        Expr::Cast { expr, .. } => expr_hits_shadowed_output(expr, output, shadow),
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand
                .as_ref()
                .is_some_and(|expr| expr_hits_shadowed_output(expr, output, shadow))
                || conditions.iter().any(|condition| {
                    expr_hits_shadowed_output(&condition.condition, output, shadow)
                        || expr_hits_shadowed_output(&condition.result, output, shadow)
                })
                || else_result
                    .as_ref()
                    .is_some_and(|expr| expr_hits_shadowed_output(expr, output, shadow))
        }
        Expr::Function(function) => match &function.args {
            FunctionArguments::List(list) => list.args.iter().any(|arg| {
                let expr = match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
                    FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(expr),
                        ..
                    } => Some(expr),
                    _ => None,
                };
                expr.is_some_and(|expr| expr_hits_shadowed_output(expr, output, shadow))
            }),
            _ => false,
        },
        _ => false,
    }
}

fn merge_having_into_where(select: &mut Select) {
    let Some(having) = select.having.take() else {
        return;
    };
    select.selection = Some(match select.selection.take() {
        Some(where_expr) => binary(where_expr, BinaryOperator::And, having),
        None => having,
    });
}

fn select_has_aggregates(select: &Select) -> bool {
    struct Aggregates(bool);
    impl Visitor for Aggregates {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Function(function) = expr
                && function.over.is_none()
                && is_aggregate_function(function)
            {
                self.0 = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut visitor = Aggregates(false);
    for item in &select.projection {
        let _ = item.visit(&mut visitor);
        if visitor.0 {
            return true;
        }
    }
    if let Some(having) = &select.having {
        let _ = having.visit(&mut visitor);
    }
    visitor.0
}

fn is_aggregate_function(function: &Function) -> bool {
    let Some(name) = function.name.0.last().and_then(ObjectNamePart::as_ident) else {
        return false;
    };
    [
        "avg",
        "bit_and",
        "bit_or",
        "bit_xor",
        "count",
        "group_concat",
        "json_arrayagg",
        "json_objectagg",
        "max",
        "min",
        "std",
        "stddev",
        "stddev_pop",
        "stddev_samp",
        "sum",
        "var_pop",
        "var_samp",
        "variance",
    ]
    .iter()
    .any(|agg| name.value.eq_ignore_ascii_case(agg))
}

/// JDBC getTables 的 ORDER BY TABLE_SCHEMA 在源列被别名为 TABLE_CAT 时，
/// 外提后外层只有输出名。把能对应到投影表达式的排序键改成输出别名。
fn rewrite_order_by_to_select_outputs(query: &mut Query, output: &[Ident]) {
    let Some(order) = query.order_by.as_mut() else {
        return;
    };
    let OrderByKind::Expressions(expressions) = &mut order.kind else {
        return;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return;
    };
    if output.len() != select.projection.len() {
        return;
    }
    for item in expressions.iter_mut() {
        rewrite_order_expr_to_output(&mut item.expr, select, output);
    }
}

fn rewrite_order_expr_to_output(expr: &mut Expr, select: &Select, output: &[Ident]) {
    match expr {
        Expr::Identifier(name) => {
            if output.iter().any(|column| matches(name, column)) {
                return;
            }
            for (index, item) in select.projection.iter().enumerate() {
                let source = match item {
                    SelectItem::UnnamedExpr(expr) => column_ident(expr),
                    SelectItem::ExprWithAlias { expr, .. } => column_ident(expr),
                    _ => None,
                };
                if source.is_some_and(|column| matches(name, column)) {
                    *name = output[index].clone();
                    return;
                }
            }
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => rewrite_order_expr_to_output(expr, select, output),
        Expr::BinaryOp { left, right, .. } => {
            rewrite_order_expr_to_output(left, select, output);
            rewrite_order_expr_to_output(right, select, output);
        }
        Expr::Cast { expr, .. } => rewrite_order_expr_to_output(expr, select, output),
        _ => {}
    }
}

/// 选择列表里有别名复用了输入列名，且 `ORDER BY` 只引用输出列时，把排序抬到外层。
///
/// 不返回错误。未限定名在 `JOIN` 两侧各有一列时，`Scope::column` 会报歧义；
/// 这里把命中一列或多列都当成“存在同名输入列”。`ORDER BY` 只要引用了输出列
/// 以外的表达式，就先返回，不再做这次查找。
fn should_lift_shadowed_order(
    select: &Select,
    scope: &Scope,
    output: &[Ident],
    order: &[sqlparser::ast::OrderByExpr],
) -> bool {
    if output.len() != select.projection.len() || !output_names_unique(output) {
        return false;
    }
    if !order
        .iter()
        .all(|item| order_expr_uses_only_outputs(&item.expr, output))
    {
        return false;
    }
    let mut shadow = vec![false; output.len()];
    for (index, item) in select.projection.iter().enumerate() {
        match item {
            SelectItem::UnnamedExpr(_) => {}
            SelectItem::ExprWithAlias { expr, alias } => {
                if input_name_is_visible(scope, alias) && !expr_is_column(expr, alias) {
                    shadow[index] = true;
                }
            }
            _ => return false,
        }
    }
    shadow.iter().any(|flag| *flag)
        && order
            .iter()
            .any(|item| order_expr_hits_shadow(&item.expr, output, &shadow))
}

/// 未限定名在当前可见列里出现一次或多次。多次（连接两侧同名）也算遮蔽，不报歧义。
fn input_name_is_visible(scope: &Scope, name: &Ident) -> bool {
    scope
        .visible
        .iter()
        .any(|column| matches(name, &column.name))
}

fn output_names_unique(output: &[Ident]) -> bool {
    output.iter().enumerate().all(|(index, name)| {
        output
            .iter()
            .skip(index + 1)
            .all(|other| !matches(name, other))
    })
}

fn expr_is_column(expr: &Expr, name: &Ident) -> bool {
    match expr {
        Expr::Identifier(ident) => matches(ident, name),
        Expr::CompoundIdentifier(parts) => parts.last().is_some_and(|ident| matches(ident, name)),
        _ => false,
    }
}

fn order_position(expr: &Expr) -> Option<usize> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let sqlparser::ast::Value::Number(text, false) = &value.value else {
        return None;
    };
    let position: usize = text.parse().ok()?;
    position.checked_sub(1)
}

fn order_expr_uses_only_outputs(expr: &Expr, output: &[Ident]) -> bool {
    match expr {
        Expr::Identifier(name) => output.iter().any(|column| matches(name, column)),
        Expr::Value(_) => true,
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => order_expr_uses_only_outputs(expr, output),
        Expr::BinaryOp { left, right, .. } => {
            order_expr_uses_only_outputs(left, output)
                && order_expr_uses_only_outputs(right, output)
        }
        Expr::Cast { expr, .. } => order_expr_uses_only_outputs(expr, output),
        _ => false,
    }
}

fn order_expr_hits_shadow(expr: &Expr, output: &[Ident], shadow: &[bool]) -> bool {
    if let Some(index) = order_position(expr) {
        return shadow.get(index).copied().unwrap_or(false);
    }
    match expr {
        Expr::Identifier(name) => output
            .iter()
            .zip(shadow)
            .any(|(column, shadowed)| *shadowed && matches(name, column)),
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => order_expr_hits_shadow(expr, output, shadow),
        Expr::BinaryOp { left, right, .. } => {
            order_expr_hits_shadow(left, output, shadow)
                || order_expr_hits_shadow(right, output, shadow)
        }
        Expr::Cast { expr, .. } => order_expr_hits_shadow(expr, output, shadow),
        _ => false,
    }
}

fn lift_shadowed_order(query: &mut Query, output: &[Ident], move_having: bool) {
    use sqlparser::ast::{
        GroupByExpr, TableAlias, TableAliasColumnDef, TableFactor, TableWithJoins,
    };

    let SetExpr::Select(select) = query.body.as_mut() else {
        return;
    };
    let having = if move_having {
        select.having.take()
    } else {
        None
    };
    let mut wrapper = select.as_ref().clone();
    let alias = Ident::new(ORDER_OUTPUT_ALIAS);
    let inner = Query {
        with: query.with.take(),
        body: Box::new(SetExpr::Select(Box::new(select.as_ref().clone()))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    wrapper.distinct = None;
    wrapper.top = None;
    wrapper.select_modifiers = None;
    wrapper.optimizer_hints.clear();
    wrapper.projection = output
        .iter()
        .map(|name| SelectItem::ExprWithAlias {
            expr: Expr::CompoundIdentifier(vec![alias.clone(), name.clone()]),
            alias: name.clone(),
        })
        .collect();
    wrapper.exclude = None;
    wrapper.into = None;
    wrapper.from = vec![TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner),
            alias: Some(TableAlias {
                explicit: true,
                name: alias,
                columns: output
                    .iter()
                    .map(|name| TableAliasColumnDef::from_name(name.value.clone()))
                    .collect(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    wrapper.lateral_views.clear();
    wrapper.prewhere = None;
    // 无 GROUP BY 的 HAVING 落到投影之后的 WHERE，按输出别名过滤。
    wrapper.selection = having;
    wrapper.connect_by.clear();
    wrapper.group_by = GroupByExpr::Expressions(Vec::new(), Vec::new());
    wrapper.cluster_by.clear();
    wrapper.distribute_by.clear();
    wrapper.sort_by.clear();
    wrapper.having = None;
    wrapper.named_window.clear();
    wrapper.qualify = None;
    wrapper.value_table_mode = None;
    *query.body = SetExpr::Select(Box::new(wrapper));
}
