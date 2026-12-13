use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow::compute::{filter, ilike};
use ferrolap_common::{Error, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::SystemVariables;
use sqlparser::ast::ObjectNamePart::Identifier;
use sqlparser::ast::{ContextModifier, ObjectName, Set, ShowStatementFilter};

use crate::{command_complete, rows};

/// One diagnostic row returned by `SHOW WARNINGS` (MySQL Level / Code / Message).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SessionWarning {
    /// MySQL warning level text (`Warning`, `Note`, or `Error`).
    pub level: String,
    /// MySQL-style numeric code shown in the `Code` column.
    pub code: i32,
    /// Human-readable diagnostic message.
    pub message: String,
}

pub(super) fn show(
    variables: &SystemVariables,
    global: bool,
    pattern: Option<ShowStatementFilter>,
) -> Result<QueryOutput> {
    let pattern = match pattern {
        None => None,
        Some(ShowStatementFilter::Like(pattern)) => Some(pattern),
        _ => {
            return Err(Error::unsupported(
                "SHOW VARIABLES supports only a LIKE filter in M2",
            ));
        }
    };
    let (names, values): (Vec<_>, Vec<_>) = variables.display_values(global).unzip();
    let names = StringArray::from(names);
    let values = StringArray::from(values);
    rows((|| {
        let (names, values): (ArrayRef, ArrayRef) = match pattern {
            Some(pattern) => {
                let keep = ilike(&names, &StringArray::new_scalar(pattern))?;
                (filter(&names, &keep)?, filter(&values, &keep)?)
            }
            _ => (Arc::new(names), Arc::new(values)),
        };
        RecordBatch::try_from_iter_with_nullable([
            ("Variable_name", names, false),
            ("Value", values, true),
        ])
    })())
}

/// Return the session's last-statement warnings as MySQL `SHOW WARNINGS` rows.
pub(super) fn show_warnings(warnings: &[SessionWarning]) -> Result<QueryOutput> {
    let levels: Vec<&str> = warnings.iter().map(|w| w.level.as_str()).collect();
    let codes: Vec<i32> = warnings.iter().map(|w| w.code).collect();
    let messages: Vec<&str> = warnings.iter().map(|w| w.message.as_str()).collect();
    rows(RecordBatch::try_from_iter_with_nullable([
        (
            "Level",
            Arc::new(StringArray::from(levels)) as ArrayRef,
            false,
        ),
        ("Code", Arc::new(Int32Array::from(codes)) as ArrayRef, false),
        (
            "Message",
            Arc::new(StringArray::from(messages)) as ArrayRef,
            false,
        ),
    ]))
}

pub(super) fn set(
    variables: &mut SystemVariables,
    set: Set,
    warnings: &mut Vec<SessionWarning>,
) -> Result<QueryOutput> {
    if let Set::SingleAssignment { variable, .. } = &set
        && is_datafusion_config_variable(variable)
    {
        return Err(Error::unsupported(
            "SET of DataFusion configuration variables (datafusion.*) is unsupported",
        ));
    }
    match set {
        Set::SetNames {
            charset_name,
            collation_name: None,
        } if charset_name.value.eq_ignore_ascii_case("utf8mb4") => {
            variables.set_names_utf8mb4();
            Ok(command_complete())
        }
        Set::SingleAssignment {
            scope: None | Some(ContextModifier::Session),
            hivevar: false,
            variable,
            values,
        } => {
            let name = session_variable_name(&variable)?;
            let [value] = values.as_slice() else {
                return Err(Error::invalid_argument(
                    "expected one system variable value",
                ));
            };
            if variables.set(name, value)? {
                Ok(command_complete())
            } else {
                // Design does not pin Level/Code/Message for unknown SET warnings.
                // 1193 is MySQL's "Unknown system variable" errno; used as a
                // reasonable stand-in and recorded as a gap.
                warnings.push(SessionWarning {
                    level: "Warning".to_owned(),
                    code: 1193,
                    message: format!("Unknown system variable '{name}'"),
                });
                Ok(QueryOutput::Affected {
                    rows: 0,
                    last_insert_id: None,
                    warnings: 1,
                })
            }
        }
        _ => Err(Error::unsupported(
            "SET supports session variable assignments and SET NAMES utf8mb4 in M2",
        )),
    }
}

/// A DataFusion config key such as `datafusion.execution.batch_size`.
///
/// After stripping an optional `@@` / `session` / `global` / `local` scope, the remaining
/// name is either the identifier `datafusion` followed by one or more segments,
/// or a single identifier that itself starts with `datafusion.`.
fn is_datafusion_config_variable(variable: &ObjectName) -> bool {
    let mut parts = variable.0.iter().filter_map(|part| match part {
        Identifier(name) => Some(name.value.as_str()),
        _ => None,
    });
    let Some(first) = parts.next() else {
        return false;
    };
    let first = first.strip_prefix("@@").unwrap_or(first);
    let name = if first.eq_ignore_ascii_case("session")
        || first.eq_ignore_ascii_case("global")
        || first.eq_ignore_ascii_case("local")
    {
        let Some(next) = parts.next() else {
            return false;
        };
        next.strip_prefix("@@").unwrap_or(next)
    } else {
        first
    };
    if name.eq_ignore_ascii_case("datafusion") {
        return parts.next().is_some();
    }
    name.to_ascii_lowercase().starts_with("datafusion.")
}

fn session_variable_name(variable: &ObjectName) -> Result<&str> {
    match variable.0.as_slice() {
        [Identifier(name)] => Ok(name.value.strip_prefix("@@").unwrap_or(&name.value)),
        [Identifier(scope), Identifier(name)] if scope.value.eq_ignore_ascii_case("@@session") => {
            Ok(&name.value)
        }
        [Identifier(scope), Identifier(_)] if scope.value.eq_ignore_ascii_case("@@global") => {
            Err(Error::unsupported("SET GLOBAL is unsupported in M2"))
        }
        _ => Err(Error::invalid_argument("expected a system variable name")),
    }
}
