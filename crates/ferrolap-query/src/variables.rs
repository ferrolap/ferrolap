use std::collections::BTreeMap;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::variable::VarProvider;
use ferrolap_common::{Error, Result};
use sqlparser::ast::{Expr, Value};

const COLLATION: &str = "utf8mb4_general_ci";
const CHARSET: &str = "utf8mb4";

#[derive(Clone, Copy)]
enum DefaultValue {
    Text(&'static str),
    Integer(i64),
    Switch(bool),
}

use DefaultValue::{Integer, Switch, Text};

// Entries pair the advertised default with whether SET can change its session value.
const DEFAULTS: &[(&str, DefaultValue, bool)] = &[
    ("auto_increment_increment", Integer(1), true),
    ("autocommit", Switch(true), true),
    ("character_set_client", Text(CHARSET), true),
    ("character_set_connection", Text(CHARSET), true),
    ("character_set_database", Text(CHARSET), true),
    ("character_set_filesystem", Text("binary"), true),
    ("character_set_results", Text(CHARSET), true),
    ("character_set_server", Text(CHARSET), true),
    ("character_set_system", Text("utf8mb3"), false),
    ("collation_connection", Text(COLLATION), true),
    ("collation_database", Text(COLLATION), true),
    ("collation_server", Text(COLLATION), true),
    ("init_connect", Text(""), true),
    ("interactive_timeout", Integer(28800), true),
    ("license", Text("Apache-2.0"), false),
    ("lower_case_table_names", Integer(0), false),
    ("max_allowed_packet", Integer(67108864), true),
    ("net_write_timeout", Integer(60), true),
    ("performance_schema", Switch(true), false),
    (
        "sql_mode",
        Text(
            "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION",
        ),
        true,
    ),
    ("system_time_zone", Text("UTC"), false),
    ("time_zone", Text("SYSTEM"), true),
    ("transaction_isolation", Text("REPEATABLE-READ"), true),
    // Stored only. SET is accepted, but statements still commit independently.
    ("transaction_read_only", Switch(false), true),
    ("version_comment", Text("Ferrolap"), false),
    ("wait_timeout", Integer(28800), true),
];

impl DefaultValue {
    fn scalar(self) -> ScalarValue {
        match self {
            Text(value) => ScalarValue::Utf8(Some(value.to_owned())),
            Integer(value) => ScalarValue::Int64(Some(value)),
            Switch(value) => ScalarValue::Int64(Some(i64::from(value))),
        }
    }

    fn assignment(self, name: &str, value: Option<&str>) -> Result<ScalarValue> {
        let invalid =
            || Error::invalid_argument(format!("invalid value for system variable '{name}'"));
        match self {
            Text(_) if value.is_some() || name == "character_set_results" => {
                Ok(ScalarValue::Utf8(value.map(str::to_owned)))
            }
            Integer(_) => {
                let value = value
                    .and_then(|value| value.parse::<i64>().ok())
                    .ok_or_else(invalid)?;
                Ok(ScalarValue::Int64(Some(value)))
            }
            Switch(_) => {
                let value = match value.map(str::to_ascii_uppercase).as_deref() {
                    Some("1" | "ON" | "TRUE") => 1,
                    Some("0" | "OFF" | "FALSE") => 0,
                    _ => return Err(invalid()),
                };
                Ok(ScalarValue::Int64(Some(value)))
            }
            Text(_) => Err(invalid()),
        }
    }
}

/// System variable overrides for one embedded SQL session.
#[derive(Clone, Debug, Default)]
pub struct SystemVariables {
    pub(crate) session_id: u64,
    overrides: BTreeMap<&'static str, ScalarValue>,
}

impl SystemVariables {
    /// Create a session variable snapshot with the given embedded session ID.
    ///
    /// A snapshot constructed with `Default` uses ID zero for direct executor calls.
    pub fn for_session(session_id: u64) -> Self {
        Self {
            session_id,
            ..Self::default()
        }
    }

    /// Return the variables for SHOW, using server defaults for global scope.
    pub fn display_values(
        &self,
        global: bool,
    ) -> impl Iterator<Item = (&'static str, Option<String>)> + '_ {
        DEFAULTS.iter().map(move |&(name, default, _)| {
            let value = match self.value(name, default, global) {
                ScalarValue::Utf8(value) => value,
                ScalarValue::Int64(Some(value)) if matches!(default, Switch(_)) => {
                    Some(if value == 0 { "OFF" } else { "ON" }.to_owned())
                }
                value => Some(value.to_string()),
            };
            (name, value)
        })
    }

    /// Set a session variable. Return false for an unrecognized name.
    pub fn set(&mut self, name: &str, value: &Expr) -> Result<bool> {
        let Some(&(name, default, writable)) = DEFAULTS
            .iter()
            .find(|entry| entry.0.eq_ignore_ascii_case(name))
        else {
            return Ok(false);
        };
        if !writable {
            return Err(Error::invalid_argument(format!(
                "system variable '{name}' is read-only"
            )));
        }
        let value = set_value(value)?;
        self.overrides
            .insert(name, default.assignment(name, value.as_deref())?);
        Ok(true)
    }

    /// Set the client character sets and connection collation for SET NAMES utf8mb4.
    pub fn set_names_utf8mb4(&mut self) {
        for name in [
            "character_set_client",
            "character_set_connection",
            "character_set_results",
        ] {
            self.overrides.insert(name, Text(CHARSET).scalar());
        }
        self.overrides
            .insert("collation_connection", Text(COLLATION).scalar());
    }

    fn value(&self, name: &str, default: DefaultValue, global: bool) -> ScalarValue {
        if !global && let Some(value) = self.overrides.get(name) {
            return value.clone();
        }
        default.scalar()
    }

    fn lookup(&self, parts: &[String]) -> Option<ScalarValue> {
        let (name, global) = match parts {
            [name] => (name.strip_prefix("@@")?, false),
            [scope, name] if scope.eq_ignore_ascii_case("@@session") => (name.as_str(), false),
            [scope, name] if scope.eq_ignore_ascii_case("@@global") => (name.as_str(), true),
            _ => return None,
        };
        let &(name, default, _) = DEFAULTS
            .iter()
            .find(|entry| entry.0.eq_ignore_ascii_case(name))?;
        Some(self.value(name, default, global))
    }
}

impl VarProvider for SystemVariables {
    fn get_value(&self, parts: Vec<String>) -> DfResult<ScalarValue> {
        self.lookup(&parts).ok_or_else(|| {
            DataFusionError::Plan(format!("unknown system variable '{}'", parts.join(".")))
        })
    }

    fn get_type(&self, parts: &[String]) -> Option<DataType> {
        self.lookup(parts).map(|value| value.data_type())
    }
}

fn set_value(expr: &Expr) -> Result<Option<String>> {
    match expr {
        Expr::Identifier(ident) => Ok(Some(ident.value.clone())),
        Expr::Value(value) => match &value.value {
            Value::Null => Ok(None),
            Value::Boolean(value) => Ok(Some(value.to_string())),
            Value::Number(value, _)
            | Value::SingleQuotedString(value)
            | Value::DoubleQuotedString(value) => Ok(Some(value.clone())),
            _ => Err(Error::invalid_argument(
                "expected a system variable literal",
            )),
        },
        _ => Err(Error::invalid_argument(
            "expected a system variable literal",
        )),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::variable::VarProvider;

    use super::*;

    #[test]
    fn transaction_read_only_reports_an_integer_type() {
        let variables = SystemVariables::default();
        for parts in [
            vec!["@@session".to_owned(), "transaction_read_only".to_owned()],
            vec!["@@transaction_read_only".to_owned()],
            vec!["@@SESSION".to_owned(), "Transaction_Read_Only".to_owned()],
            vec!["@@global".to_owned(), "transaction_read_only".to_owned()],
        ] {
            assert_eq!(
                variables.get_type(&parts),
                Some(DataType::Int64),
                "{parts:?}"
            );
            assert_eq!(
                variables.get_value(parts.clone()).unwrap(),
                ScalarValue::Int64(Some(0)),
                "{parts:?}"
            );
        }
    }
}
