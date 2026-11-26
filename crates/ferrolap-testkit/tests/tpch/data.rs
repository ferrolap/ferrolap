use std::fmt::Write;
use std::sync::Arc;

use arrow::array::{
    Array, Date32Builder, Decimal128Builder, Int32Builder, Int64Builder, RecordBatch, StringBuilder,
};
use arrow::datatypes::{Field, Schema};
use arrow::util::display::array_value_to_string;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::EmbeddedSession;
use tpchgen::generators::*;

const SCALE: f64 = 0.01;
const BATCH_ROWS: usize = 1024;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

struct Table {
    name: &'static str,
    ddl: String,
    batches: Vec<RecordBatch>,
}

macro_rules! builder {
    (BIGINT) => {
        Int64Builder::new()
    };
    (INT) => {
        Int32Builder::new()
    };
    (TEXT) => {
        StringBuilder::new()
    };
    (DECIMAL) => {
        Decimal128Builder::new()
            .with_precision_and_scale(15, 2)
            .unwrap()
    };
    (DATE) => {
        Date32Builder::new()
    };
}

macro_rules! append {
    ($builder:ident, TEXT, $value:expr) => {
        $builder.append_value($value.to_string())
    };
    ($builder:ident, DECIMAL, $value:expr) => {
        $builder.append_value(i128::from($value.0))
    };
    ($builder:ident, DATE, $value:expr) => {
        $builder.append_value($value.to_unix_epoch())
    };
    ($builder:ident, $kind:ident, $value:expr) => {
        $builder.append_value($value)
    };
}

macro_rules! sql_type {
    (TEXT) => {
        "VARCHAR(256)"
    };
    (DECIMAL) => {
        "DECIMAL(15,2)"
    };
    ($kind:ident) => {
        stringify!($kind)
    };
}

// Use a common column declaration for the Arrow batch and the self-authored DDL.
macro_rules! generate_table {
    ($table:ident, $generator:ident, $key:ident; $($col:ident $kind:ident),+ $(,)?) => {{
        let name = stringify!($table);
        let columns = [$(concat!(stringify!($col), " ", sql_type!($kind), " NOT NULL")),+];
        let ddl = format!("CREATE TABLE {name} ({}) DUPLICATE KEY ({})",
            columns.join(", "), stringify!($key));
        let generator = $generator::new(SCALE, 1, 1);
        let mut rows = generator.iter().peekable();
        $(let mut $col = builder!($kind);)+
        let mut batches = Vec::new();
        while rows.peek().is_some() {
            for row in rows.by_ref().take(BATCH_ROWS) {
                $(append!($col, $kind, row.$col);)+
            }
            let arrays: Vec<Arc<dyn Array>> = vec![$(Arc::new($col.finish())),+];
            let schema = Schema::new(
                [$(stringify!($col)),+].into_iter().zip(&arrays)
                    .map(|(name, array)| Field::new(name, array.data_type().clone(), false))
                    .collect::<Vec<_>>(),
            );
            batches.push(RecordBatch::try_new(Arc::new(schema), arrays)?);
        }
        Table { name, ddl, batches }
    }};
}

fn generate_sf001() -> TestResult<[Table; 8]> {
    Ok([
        generate_table!(region, RegionGenerator, r_regionkey;
            r_regionkey BIGINT, r_name TEXT, r_comment TEXT),
        generate_table!(nation, NationGenerator, n_nationkey;
            n_nationkey BIGINT, n_name TEXT, n_regionkey BIGINT, n_comment TEXT),
        generate_table!(supplier, SupplierGenerator, s_suppkey;
            s_suppkey BIGINT, s_name TEXT, s_address TEXT, s_nationkey BIGINT,
            s_phone TEXT, s_acctbal DECIMAL, s_comment TEXT),
        generate_table!(customer, CustomerGenerator, c_custkey;
            c_custkey BIGINT, c_name TEXT, c_address TEXT, c_nationkey BIGINT,
            c_phone TEXT, c_acctbal DECIMAL, c_mktsegment TEXT, c_comment TEXT),
        generate_table!(part, PartGenerator, p_partkey;
            p_partkey BIGINT, p_name TEXT, p_mfgr TEXT, p_brand TEXT, p_type TEXT,
            p_size INT, p_container TEXT, p_retailprice DECIMAL, p_comment TEXT),
        generate_table!(partsupp, PartSuppGenerator, ps_partkey;
            ps_partkey BIGINT, ps_suppkey BIGINT, ps_availqty INT, ps_supplycost DECIMAL,
            ps_comment TEXT),
        generate_table!(orders, OrderGenerator, o_orderkey;
            o_orderkey BIGINT, o_custkey BIGINT, o_orderstatus TEXT, o_totalprice DECIMAL,
            o_orderdate DATE, o_orderpriority TEXT, o_clerk TEXT, o_shippriority INT, o_comment TEXT),
        generate_table!(lineitem, LineItemGenerator, l_orderkey;
            l_orderkey BIGINT, l_partkey BIGINT, l_suppkey BIGINT, l_linenumber INT,
            l_quantity BIGINT, l_extendedprice DECIMAL, l_discount DECIMAL, l_tax DECIMAL,
            l_returnflag TEXT, l_linestatus TEXT, l_shipdate DATE, l_commitdate DATE,
            l_receiptdate DATE, l_shipinstruct TEXT, l_shipmode TEXT, l_comment TEXT),
    ])
}

pub(super) async fn load_sf001(
    session: &EmbeddedSession<'_>,
) -> TestResult<Vec<(&'static str, usize)>> {
    let tables = generate_sf001()?;
    execute_affected(session, "CREATE DATABASE tpch_sf001", 0).await?;
    execute_affected(session, "USE tpch_sf001", 0).await?;
    let mut counts = Vec::with_capacity(tables.len());
    for table in tables {
        execute_affected(session, &table.ddl, 0).await?;
        let mut count = 0;
        for batch in table.batches {
            insert_batch(session, table.name, &batch).await?;
            count += batch.num_rows();
        }
        counts.push((table.name, count));
    }
    Ok(counts)
}

async fn insert_batch(
    session: &EmbeddedSession<'_>,
    name: &str,
    batch: &RecordBatch,
) -> TestResult<()> {
    use arrow::datatypes::DataType;

    let mut sql = format!("INSERT INTO {name} VALUES ");
    for row in 0..batch.num_rows() {
        if row > 0 {
            sql.push(',');
        }
        sql.push('(');
        for (index, column) in batch.columns().iter().enumerate() {
            if index > 0 {
                sql.push(',');
            }
            let value = array_value_to_string(column, row)?;
            match column.data_type() {
                DataType::Utf8 => write!(sql, "'{}'", value.replace('\'', "''"))?,
                DataType::Date32 => write!(sql, "DATE '{value}'")?,
                DataType::Decimal128(precision, scale) => {
                    write!(sql, "CAST('{value}' AS DECIMAL({precision},{scale}))")?;
                }
                _ => sql.push_str(&value),
            }
        }
        sql.push(')');
    }
    execute_affected(session, &sql, batch.num_rows() as u64)
        .await
        .map_err(|error| format!("loading {name}: {error}").into())
}

async fn execute_affected(
    session: &EmbeddedSession<'_>,
    sql: &str,
    expected: u64,
) -> TestResult<()> {
    match session.execute_sql(sql).await? {
        QueryOutput::Affected { rows, .. } if rows == expected => Ok(()),
        QueryOutput::Affected { rows, .. } => {
            Err(format!("expected {expected} affected rows, got {rows}").into())
        }
        QueryOutput::Rows { .. } => Err("expected affected row count".into()),
    }
}

#[tokio::test]
async fn arrow_insert_preserves_decimal_date_and_text() -> TestResult<()> {
    use arrow::array::{Date32Array, Decimal128Array, Int64Array, StringArray};
    use ferrolap_testkit::{open_engine, open_session};
    use futures::TryStreamExt;

    let engine = open_engine();
    let session = open_session(&engine);
    execute_affected(&session, "CREATE DATABASE batch_test", 0).await?;
    execute_affected(&session, "USE batch_test", 0).await?;
    execute_affected(
        &session,
        "CREATE TABLE sample (id BIGINT NOT NULL, amount DECIMAL(15,2) NOT NULL, \
         day DATE NOT NULL, note VARCHAR(256) NOT NULL) DUPLICATE KEY (id)",
        0,
    )
    .await?;
    let input = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as Arc<dyn Array>),
        (
            "amount",
            Arc::new(Decimal128Array::from(vec![-123]).with_precision_and_scale(15, 2)?),
        ),
        ("day", Arc::new(Date32Array::from(vec![365]))),
        (
            "note",
            Arc::new(StringArray::from(vec![r"O'Brien\example"])),
        ),
    ])?;
    insert_batch(&session, "sample", &input).await?;
    let QueryOutput::Rows { mut stream, .. } = session.execute_sql("SELECT * FROM sample").await?
    else {
        panic!("expected sample row");
    };
    let output = stream.try_next().await?.expect("sample batch");
    assert_eq!(output.columns(), input.columns());
    assert!(stream.try_next().await?.is_none());
    Ok(())
}
