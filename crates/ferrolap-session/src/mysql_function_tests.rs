use arrow::array::Array;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::util::display::array_value_to_string;
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use ferrolap_common::{AlreadyExistsTarget, ErrorKind};

use super::{EmbeddedSession, Engine, tests::batch};

async fn check(
    session: &EmbeddedSession<'_>,
    projection: &str,
    expected: &[(DataType, Option<&str>)],
) {
    let sql = format!("SELECT {projection}");
    let result = session
        .execute_sql(&sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let row = batch(result).await;
    assert_eq!(row.num_rows(), 1, "{sql}");
    assert_eq!(row.num_columns(), expected.len(), "{sql}");
    for (index, (column, (kind, value))) in row.columns().iter().zip(expected).enumerate() {
        assert_eq!(column.data_type(), kind, "{sql}, column {index}");
        let actual = (column.logical_null_count() == 0)
            .then(|| array_value_to_string(column.as_ref(), 0).unwrap());
        assert_eq!(actual.as_deref(), *value, "{sql}, column {index}");
    }
}

async fn rejects(session: &EmbeddedSession<'_>, expression: &str, message: &str) {
    let sql = format!("SELECT {expression}");
    let Err(error) = session.execute_sql(&sql).await else {
        panic!("{sql} should fail");
    };
    assert!(
        error.to_string().to_lowercase().contains(message),
        "{sql}: {error}"
    );
}

// 微秒类型及小数秒显示是当前后端行为的回归断言，Q-T13 未定。
const DATETIME: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

#[tokio::test]
async fn mysql_ifnull() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "IFNULL(2, 3), ifnull(NULL, 3), ifnull(NULL, NULL), ifnull(0, 3), ifnull(2, 'x')",
        &[
            (DataType::Int64, Some("2")),
            (DataType::Int64, Some("3")),
            (DataType::Null, None),
            (DataType::Int64, Some("0")),
            (DataType::Utf8, Some("2")),
        ],
    )
    .await;
    rejects(&session, "ifnull(1)", "ifnull").await;
}

#[tokio::test]
async fn mysql_if() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "IF(-1, 2, 3), if(NULL, 'a', 'b'), if(0, 2, 3), if(true, NULL, 3), if(true, 2, 'x')",
        &[
            (DataType::Int64, Some("2")),
            (DataType::Utf8, Some("b")),
            (DataType::Int64, Some("3")),
            (DataType::Int64, None),
            (DataType::Utf8, Some("2")),
        ],
    )
    .await;
    check(
        &session,
        "if(' -1.5e2x', 1, 0), if('abc', 1, 0), if(0.2, 1, 0), if('0x', 1, 0)",
        &[
            (DataType::Int64, Some("1")),
            (DataType::Int64, Some("0")),
            (DataType::Int64, Some("1")),
            (DataType::Int64, Some("0")),
        ],
    )
    .await;
    rejects(&session, "if(true, 1)", "if").await;
    let rows = batch(
        session
            .execute_sql("SELECT if(x = 0, 0, 10 / x) FROM (VALUES (0), (2)) AS t(x)")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 0).unwrap(),
        "0"
    );
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 1).unwrap(),
        "5"
    );
}

#[tokio::test]
async fn mysql_date_format() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session,
        "date_format('2024-02-09 13:04:05.123456', '%Y %y %m %c %d %e %H %h %i %s %f %p %W %a %M %b %j %T %%'), date_format(NULL, '%Y'), date_format(DATE '2024-02-29', '%T'), date_format('2024-02-29', NULL), date_format('2024-02-29', '')",
        &[(DataType::Utf8, Some("2024 24 02 2 09 9 13 01 04 05 123456 PM Friday Fri February Feb 040 13:04:05 %")),
          (DataType::Utf8, None), (DataType::Utf8, Some("00:00:00")), (DataType::Utf8, None), (DataType::Utf8, Some(""))]).await;
    check(
        &session,
        "date_format('2024-02-11 01:04:05', '%k %l %I %r %S %w %D %Q %'), date_format('2024-02-22 23:01:02', '%k %l %r %w %D')",
        &[(DataType::Utf8, Some("1 1 01 01:04:05 AM 05 0 11th Q %")),
          (DataType::Utf8, Some("23 11 11:01:02 PM 4 22nd"))],
    ).await;
    rejects(&session, "date_format('2024-01-01')", "date_format").await;
}

#[tokio::test]
async fn mysql_str_to_date() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session,
        "str_to_date('2024/2/29', '%Y/%c/%e'), str_to_date(NULL, '%Y-%m-%d'), str_to_date('Thursday Thu February Feb 29 24', '%W %a %M %b %d %y'), str_to_date('24 060', '%y %j'), str_to_date('1970-01-01 12:04:05.123456 AM %', '%Y-%m-%d %h:%i:%s.%f %p %%'), str_to_date('23:59:59', '%T'), str_to_date('2024-01-01 02:03:04', '%Y-%m-%d %H:%i:%s')",
        &[(DataType::Date32, Some("2024-02-29")), (DataType::Date32, None), (DataType::Date32, Some("2024-02-29")),
          (DataType::Date32, Some("2024-02-29")), (DATETIME, Some("1970-01-01T00:04:05.123456")),
          (DataType::Time64(TimeUnit::Microsecond), Some("23:59:59")), (DATETIME, Some("2024-01-01T02:03:04"))]).await;
    check(
        &session,
        "str_to_date('1000-02-01', '%Y-%m-%d'), str_to_date('23:59:59.9', '%T.%f')",
        &[
            (DataType::Date32, Some("1000-02-01")),
            (
                DataType::Time64(TimeUnit::Microsecond),
                Some("23:59:59.900"),
            ),
        ],
    )
    .await;
    check(
        &session,
        "str_to_date('2024-02-29abc', '%Y-%m-%d'), str_to_date('2024/02/29', '%Y-%m-%d'), str_to_date('2024-02-29 13:04:05.9尾部', '%Y-%m-%d %T.%f'), str_to_date('Feb 29 2024尾部', '%b %d %Y'), str_to_date('2024', '%Q'), str_to_date('11:04:05 PMtail', '%r')",
        &[(DataType::Date32, Some("2024-02-29")), (DataType::Date32, None),
          (DATETIME, Some("2024-02-29T13:04:05.900")),
          (DataType::Date32, Some("2024-02-29")), (DATETIME, None),
          (DataType::Time64(TimeUnit::Microsecond), Some("23:04:05"))],
    ).await;
    rejects(&session, "str_to_date('2024')", "str_to_date").await;
}

#[tokio::test]
async fn mysql_str_to_date_week_dates() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // Sunday-first week 1 starts Jan 5, 2020. Week 52 starts Dec 27,
    // and Friday is five days later, on Jan 1, 2021.
    // ISO week 1 of 2020 contains Jan 4 and starts on Monday, Dec 30, 2019.
    // For %Y/%U in 2021, the first Sunday is Jan 3, so Jan 1 is in week 00.
    // For %Y/%u in 2021, week 1 starts Jan 4, so Friday of week 00 is Jan 1.
    check(
        &session,
        "str_to_date('2020 52 Friday', '%X %V %W'), str_to_date('2020 01 Monday', '%x %v %W'), str_to_date('2021 00 Friday', '%Y %U %W'), str_to_date('2021 00 Fri', '%Y %u %a'), str_to_date('5|52|2020 13:04:05tail', '%w|%V|%X %T')",
        &[
            (DataType::Date32, Some("2021-01-01")),
            (DataType::Date32, Some("2019-12-30")),
            (DataType::Date32, Some("2021-01-01")),
            (DataType::Date32, Some("2021-01-01")),
            (DATETIME, Some("2021-01-01T13:04:05")),
        ],
    )
    .await;
    // January 1, 2021 is in calendar week 00 and ISO week 53 of 2020.
    // A complete calendar date supplies the weekday for redundant week fields.
    check(
        &session,
        "str_to_date('2021-01-01 00', '%Y-%m-%d %U'), str_to_date('2021-01-01 2020 53', '%Y-%m-%d %x %v')",
        &[(DataType::Date32, Some("2021-01-01")), (DataType::Date32, Some("2021-01-01"))],
    )
    .await;
    // Each week-year specifier requires its corresponding week-number specifier.
    // Week 00 is available only with a calendar year.
    check(
        &session,
        "str_to_date('2020 52 Friday', '%X %v %W'), str_to_date('2020 52 Friday', '%x %V %W'), str_to_date('2020 00 Friday', '%X %V %W'), str_to_date('2020 52', '%X %V')",
        &[(DataType::Date32, None), (DataType::Date32, None), (DataType::Date32, None), (DataType::Date32, None)],
    )
    .await;
}

#[tokio::test]
async fn mysql_unix_timestamp() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session, "unix_timestamp('1970-01-02'), unix_timestamp(NULL), unix_timestamp('1970-01-01'), unix_timestamp() > 0, unix_timestamp() = unix_timestamp()",
        &[(DataType::Int64, Some("86400")), (DataType::Int64, None), (DataType::Int64, Some("0")), (DataType::Boolean, Some("true")), (DataType::Boolean, Some("true"))]).await;
    rejects(&session, "unix_timestamp(1, 2)", "unix_timestamp").await;
}

#[tokio::test]
async fn mysql_from_unixtime() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session,
        "from_unixtime(86400), from_unixtime(NULL), from_unixtime(0), from_unixtime(1, '%T'), from_unixtime(1, NULL), from_unixtime(-1)",
        &[(DATETIME, Some("1970-01-02T00:00:00")), (DATETIME, None), (DATETIME, Some("1970-01-01T00:00:00")),
          (DataType::Utf8, Some("00:00:01")), (DataType::Utf8, None), (DATETIME, None)]).await;
    check(
        &session,
        "from_unixtime(0, '%D %r %Q')",
        &[(DataType::Utf8, Some("1st 12:00:00 AM Q"))],
    )
    .await;
    rejects(&session, "from_unixtime(0, '%Q', 1)", "from_unixtime").await;
}

#[tokio::test]
async fn mysql_curdate_and_now() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let row = batch(
        session
            .execute_sql("SELECT CURDATE(), NOW(), curdate() = curdate(), now() = now()")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(row.column(0).data_type(), &DataType::Date32);
    assert!(matches!(row.column(1).data_type(), DataType::Timestamp(..)));
    for column in row.columns() {
        assert!(column.logical_null_count() == 0);
    }
    for index in [2, 3] {
        assert_eq!(
            array_value_to_string(row.column(index).as_ref(), 0).unwrap(),
            "true"
        );
    }
    for (name, diagnostic) in [("curdate", "current_date"), ("now", "now")] {
        rejects(&session, &format!("{name}(NULL)"), diagnostic).await;
        rejects(&session, &format!("{name}(1, 2)"), diagnostic).await;
    }
}

/// slt `?` maps Date, Timestamp, and Boolean the same, so empty-result `.slt`
/// cases cannot lock the return type. Assert the Arrow schema here instead.
#[tokio::test]
async fn mysql_curdate_and_now_empty_result_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for (sql, expect_date) in [
        ("SELECT curdate() WHERE 1 = 0", true),
        ("SELECT now() WHERE 1 = 0", false),
    ] {
        let QueryOutput::Rows { schema, mut stream } = session.execute_sql(sql).await.unwrap()
        else {
            panic!("{sql}: expected rows");
        };
        let mut rows = 0usize;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, 0, "{sql} should have no rows");
        assert_eq!(schema.fields().len(), 1, "{sql}");
        let data_type = schema.field(0).data_type();
        if expect_date {
            assert_eq!(data_type, &DataType::Date32, "{sql}: {data_type:?}");
        } else {
            assert!(
                matches!(data_type, DataType::Timestamp(..)),
                "{sql}: {data_type:?}"
            );
        }
    }
}

#[tokio::test]
async fn mysql_datediff() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session, "datediff('2024-03-01 00:00:00', '2024-02-28 23:59:59'), datediff(NULL, DATE '2024-02-29'), datediff('2024-02-28', '2024-03-01'), datediff('2024-03-01', '2024-03-01')",
        &[(DataType::Int64, Some("2")), (DataType::Int64, None), (DataType::Int64, Some("-2")), (DataType::Int64, Some("0"))]).await;
    rejects(&session, "datediff(DATE '2024-01-01', false)", "datediff").await;
}

#[tokio::test]
async fn mysql_date_add_and_sub() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session, "date_add(DATE '2024-01-31', INTERVAL 1 MONTH), DATE_SUB(DATE '2024-02-29', INTERVAL 1 YEAR), date_add(DATE '2024-02-28', INTERVAL 1 DAY), date_sub(DATE '2024-03-07', INTERVAL 1 WEEK), date_add(DATE '2024-02-29', INTERVAL 1 HOUR), date_sub('2024-03-01 00:00:00', INTERVAL 1 MINUTE), date_add(DATE '2024-02-29', INTERVAL 0 SECOND), date_sub(DATE '2024-02-28', INTERVAL -1 DAY), date_add(NULL, INTERVAL 1 DAY), date_sub(DATE '2024-02-29', INTERVAL NULL DAY)",
        &[(DataType::Date32, Some("2024-02-29")), (DataType::Date32, Some("2023-02-28")),
          (DataType::Date32, Some("2024-02-29")), (DataType::Date32, Some("2024-02-29")),
          (DATETIME, Some("2024-02-29T01:00:00")), (DATETIME, Some("2024-02-29T23:59:00")),
          (DATETIME, Some("2024-02-29T00:00:00")), (DataType::Date32, Some("2024-02-29")),
          (DATETIME, None), (DataType::Date32, None)]).await;
    rejects(&session, "date_add(DATE '2024-01-01', 1)", "interval").await;
    rejects(
        &session,
        "date_sub(DATE '2024-01-01', INTERVAL '1 02:03:04:05' DAY_SECOND)",
        "invalid day_second interval amount",
    )
    .await;
    let rows = batch(
        session
            .execute_sql(
                "SELECT date_add(DATE '2024-02-28', INTERVAL n DAY) FROM (VALUES (1), (2)) AS t(n)",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 1).unwrap(),
        "2024-03-01"
    );
}

#[tokio::test]
async fn mysql_concat_ws() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let row = batch(session.execute_sql("SELECT concat_ws(',', 'a', NULL, '', 'b'), concat_ws(NULL, 'a'), concat_ws('', 'a', 'b'), concat_ws(',', CAST(NULL AS VARCHAR))").await.unwrap()).await;
    for (index, expected) in [(0, "a,,b"), (2, "ab"), (3, "")] {
        assert!(row.column(index).data_type().is_string());
        assert_eq!(
            array_value_to_string(row.column(index).as_ref(), 0).unwrap(),
            expected
        );
    }
    assert!(row.column(1).is_null(0));
    rejects(&session, "concat_ws(',')", "concat_ws").await;
}

#[tokio::test]
async fn mysql_substring_index() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(&session, "substring_index('甲::乙::丙', '::', -2), substring_index('a.b.c', '.', 2), substring_index(NULL, '.', 1), substring_index('a.b', '.', 0), substring_index('a.b', '', 1), substring_index('a.b', '.', -9223372036854775808), substring_index('aaa', 'aa', -1)",
        &[(DataType::Utf8, Some("乙::丙")), (DataType::Utf8, Some("a.b")), (DataType::Utf8, None),
          (DataType::Utf8, Some("")), (DataType::Utf8, Some("")), (DataType::Utf8, Some("a.b")), (DataType::Utf8, Some("a"))]).await;
    rejects(&session, "substring_index('a', '.')", "substring_index").await;
}

#[tokio::test]
async fn mysql_database() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let other = engine.open_embedded_session();
    check(&session, "database()", &[(DataType::Utf8, None)]).await;
    session
        .execute_sql("CREATE DATABASE MixedCase")
        .await
        .unwrap();
    session.execute_sql("USE MixedCase").await.unwrap();
    check(
        &session,
        "database()",
        &[(DataType::Utf8, Some("MixedCase"))],
    )
    .await;
    check(&other, "database()", &[(DataType::Utf8, None)]).await;
    rejects(&session, "database(NULL)", "database").await;
    rejects(&session, "database(1)", "database").await;
}

#[tokio::test]
async fn mysql_version() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "version(), version() = version(), version() LIKE '8.0.0-Ferrolap-%'",
        &[
            (
                DataType::Utf8,
                Some(concat!("8.0.0-Ferrolap-", env!("CARGO_PKG_VERSION"))),
            ),
            (DataType::Boolean, Some("true")),
            (DataType::Boolean, Some("true")),
        ],
    )
    .await;
    rejects(&session, "version(NULL)", "version").await;
    rejects(&session, "version(1)", "version").await;
}

#[tokio::test]
async fn mysql_connection_id() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let other = engine.open_embedded_session();
    let id = session.id.to_string();
    let other_id = other.id.to_string();
    assert_ne!(id, other_id);
    for (client, id) in [(&session, &id), (&other, &other_id), (&session, &id)] {
        check(client, "connection_id()", &[(DataType::UInt64, Some(id))]).await;
    }
    session
        .execute_sql("CREATE DATABASE connections")
        .await
        .unwrap();
    session.execute_sql("USE connections").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t SELECT connection_id()")
        .await
        .unwrap();
    check(
        &session,
        "(SELECT id FROM t)",
        &[(DataType::Int64, Some(&id))],
    )
    .await;
    rejects(&session, "connection_id(NULL)", "connection_id").await;
    rejects(&session, "connection_id(1)", "connection_id").await;
}

#[tokio::test]
async fn mysql_last_insert_id() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "last_insert_id()",
        &[(DataType::UInt64, Some("0"))],
    )
    .await;
    session.execute_sql("CREATE DATABASE items").await.unwrap();
    session.execute_sql("USE items").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t SELECT last_insert_id() + 7")
        .await
        .unwrap();
    check(
        &session,
        "last_insert_id(), (SELECT id FROM t)",
        &[(DataType::UInt64, Some("0")), (DataType::Int64, Some("7"))],
    )
    .await;
    rejects(&session, "last_insert_id(NULL)", "last_insert_id").await;
    rejects(&session, "last_insert_id(3)", "last_insert_id").await;
}

#[tokio::test]
async fn mysql_unlisted_function_error_names_function() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    rejects(
        &session,
        "group_concat('a')",
        "invalid function 'group_concat'",
    )
    .await;
}

#[tokio::test]
async fn mysql_and_datafusion_function_names() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "date_format(DATE '2024-02-09', '%M'), to_char(DATE '2024-02-09', '%M'), from_unixtime(0, 'UTC'), from_unixtime(0, '%Y %M'), to_timestamp_seconds(0), arrow_cast(to_timestamp_seconds(0), 'Timestamp(Second, Some(\"UTC\"))'), nvl(NULL, 7), substr_index('a.b', '.', 1), datafusion_version() LIKE 'Apache DataFusion %'",
        &[
            (DataType::Utf8, Some("February")),
            (DataType::Utf8, Some("00")),
            (DataType::Utf8, Some("UTC")),
            (DataType::Utf8, Some("1970 January")),
            (DataType::Timestamp(TimeUnit::Second, None), Some("1970-01-01T00:00:00")),
            (DataType::Timestamp(TimeUnit::Second, Some("UTC".into())), Some("1970-01-01T00:00:00Z")),
            (DataType::Int64, Some("7")),
            (DataType::Utf8, Some("a")),
            (DataType::Boolean, Some("true")),
        ],
    ).await;
}

#[tokio::test]
async fn mysql_length_counts_utf8_bytes() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for function in ["length", "LENGTH", "octet_length"] {
        check(
            &session,
            &format!(
                "{function}('abc'), {function}('Яа'), {function}('日本語'), {function}('é'), {function}(NULL), {function}('')"
            ),
            &[
                (DataType::Int32, Some("3")),
                (DataType::Int32, Some("4")),
                (DataType::Int32, Some("9")),
                (DataType::Int32, Some("2")),
                (DataType::Int32, None),
                (DataType::Int32, Some("0")),
            ],
        )
        .await;
    }
    rejects(&session, "length('a', 'b')", "length").await;
}

#[tokio::test]
async fn mysql_length_counts_binary_bytes() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "length(X'00FF'), length(X'C3A9'), length(X''), length(123)",
        &[
            (DataType::Int32, Some("2")),
            (DataType::Int32, Some("2")),
            (DataType::Int32, Some("0")),
            (DataType::Int32, Some("3")),
        ],
    )
    .await;
}

#[tokio::test]
async fn mysql_char_length_counts_characters() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for function in ["char_length", "character_length", "CHAR_LENGTH"] {
        check(
            &session,
            &format!(
                "{function}('abc'), {function}('Яа'), {function}('日本語'), {function}('é'), {function}(NULL), {function}('')"
            ),
            &[
                (DataType::Int32, Some("3")),
                (DataType::Int32, Some("2")),
                (DataType::Int32, Some("3")),
                (DataType::Int32, Some("1")),
                (DataType::Int32, None),
                (DataType::Int32, Some("0")),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn mysql_date_format_week_boundaries() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for (date, expected) in [
        ("2017-01-01", "01 00 01 52 2017 2016"),
        ("2018-01-01", "00 01 53 01 2017 2018"),
        ("2018-12-31", "52 53 52 01 2018 2019"),
        ("2021-01-01", "00 00 52 53 2020 2020"),
        ("2021-01-03", "01 00 01 53 2021 2020"),
        ("2021-01-04", "01 01 01 01 2021 2021"),
    ] {
        check(
            &session,
            &format!("date_format(DATE '{date}', '%U %u %V %v %X %x')"),
            &[(DataType::Utf8, Some(expected))],
        )
        .await;
    }
}

#[tokio::test]
async fn mysql_all_additional_interval_units() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for (amount, expected_type, expected) in [
        ("1 QUARTER", DataType::Date32, "2024-04-30"),
        ("'1-1' YEAR_MONTH", DataType::Date32, "2025-02-28"),
        ("'-1-2' YEAR_MONTH", DataType::Date32, "2022-11-30"),
        ("2 MICROSECOND", DATETIME, "2024-01-31T00:00:00.000002"),
        ("1.25 SECOND", DATETIME, "2024-01-31T00:00:01.250"),
        (
            "'2.3' SECOND_MICROSECOND",
            DATETIME,
            "2024-01-31T00:00:02.300",
        ),
        (
            "'1:02.3' MINUTE_MICROSECOND",
            DATETIME,
            "2024-01-31T00:01:02.300",
        ),
        ("'1:02' MINUTE_SECOND", DATETIME, "2024-01-31T00:01:02"),
        (
            "'1:02:03.4' HOUR_MICROSECOND",
            DATETIME,
            "2024-01-31T01:02:03.400",
        ),
        ("'1:02:03' HOUR_SECOND", DATETIME, "2024-01-31T01:02:03"),
        ("'1:02' hour_minute", DATETIME, "2024-01-31T01:02:00"),
        (
            "'1 02:03:04.5' DAY_MICROSECOND",
            DATETIME,
            "2024-02-01T02:03:04.500",
        ),
        ("'1 02:03:04' DAY_SECOND", DATETIME, "2024-02-01T02:03:04"),
        ("'1 02:03' DAY_MINUTE", DATETIME, "2024-02-01T02:03:00"),
        ("'1 02' DAY_HOUR", DATETIME, "2024-02-01T02:00:00"),
        ("'1:02' DAY_SECOND", DATETIME, "2024-01-31T00:01:02"),
    ] {
        check(
            &session,
            &format!("date_add(DATE '2024-01-31', INTERVAL {amount})"),
            &[(expected_type, Some(expected))],
        )
        .await;
    }
    check(&session,
        "date_sub(DATE '2024-01-31', INTERVAL '-1 02:03:04' DAY_SECOND), date_add(DATE '2024-01-31', INTERVAL '-1 02' DAY_HOUR), date_add(DATE '2024-01-31', INTERVAL NULL YEAR_MONTH)",
        &[(DATETIME, Some("2024-02-01T02:03:04")), (DATETIME, Some("2024-01-29T22:00:00")), (DataType::Date32, None)],
    ).await;
    let rows = batch(session.execute_sql(
        "SELECT date_add(DATE '2024-01-31', INTERVAL n YEAR_MONTH) FROM (VALUES ('0-1'), ('-0-2')) AS t(n)",
    ).await.unwrap()).await;
    assert_eq!(rows.column(0).data_type(), &DataType::Date32);
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 0).unwrap(),
        "2024-02-29"
    );
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 1).unwrap(),
        "2023-11-30"
    );
}

#[tokio::test]
async fn extract_year_from_date() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "EXTRACT(YEAR FROM DATE '1995-07-01'), extract(year from DATE '1996-12-31'), EXTRACT(MONTH FROM DATE '1995-07-01')",
        &[
            (DataType::Int32, Some("1995")),
            (DataType::Int32, Some("1996")),
            (DataType::Int32, Some("7")),
        ],
    )
    .await;
}

#[tokio::test]
async fn substring_from_for() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    check(
        &session,
        "SUBSTRING('138765' FROM 1 FOR 2), substring('abcd' from 2 for 2), SUBSTRING('ab' FROM 1 FOR 2)",
        &[
            (DataType::Utf8, Some("13")),
            (DataType::Utf8, Some("bc")),
            (DataType::Utf8, Some("ab")),
        ],
    )
    .await;
}

#[tokio::test]
async fn create_select_and_drop_view_with_column_list() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE ViewDb").await.unwrap();
    session.execute_sql("USE ViewDb").await.unwrap();
    session
        .execute_sql("CREATE TABLE Items (Vendor INT, Amount INT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO Items VALUES (10, 4), (10, 6), (20, 3)")
        .await
        .unwrap();
    session
        .execute_sql(
            "CREATE VIEW Receipts (VendorNo, Total) AS              SELECT Vendor, SUM(Amount) FROM Items GROUP BY Vendor",
        )
        .await
        .unwrap();
    let rows = batch(
        session
            .execute_sql("SELECT VendorNo, Total FROM Receipts ORDER BY VendorNo")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(rows.num_rows(), 2, "{rows:?}");
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 0).unwrap(),
        "10"
    );
    assert_eq!(
        array_value_to_string(rows.column(1).as_ref(), 0).unwrap(),
        "10"
    );
    assert_eq!(
        array_value_to_string(rows.column(0).as_ref(), 1).unwrap(),
        "20"
    );
    assert_eq!(
        array_value_to_string(rows.column(1).as_ref(), 1).unwrap(),
        "3"
    );
    session.execute_sql("DROP VIEW Receipts").await.unwrap();
    let error = session
        .execute_sql("SELECT VendorNo FROM Receipts")
        .await
        .err()
        .expect("dropped view must not resolve");
    assert!(
        error.to_string().to_lowercase().contains("receipts"),
        "{error}"
    );
}

async fn scalar(session: &EmbeddedSession<'_>, sql: &str) -> String {
    let result = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let rows = batch(result).await;
    assert_eq!((rows.num_rows(), rows.num_columns()), (1, 1), "{sql}");
    array_value_to_string(rows.column(0).as_ref(), 0).unwrap()
}

async fn fails(session: &EmbeddedSession<'_>, sql: &str, message: &str) {
    let Err(error) = session.execute_sql(sql).await else {
        panic!("{sql} should fail");
    };
    assert!(
        error.to_string().to_lowercase().contains(message),
        "{sql}: {error}"
    );
}

async fn fails_with(session: &EmbeddedSession<'_>, sql: &str, kind: ErrorKind) {
    let Err(error) = session.execute_sql(sql).await else {
        panic!("{sql} should fail");
    };
    assert_eq!(error.kind(), &kind, "{sql}: {error}");
}

// Two databases with a same-named table `T`, distinguished by their values.
async fn two_databases(engine: &Engine) {
    let session = engine.open_embedded_session();
    for (db, value) in [("A", 1), ("B", 2)] {
        session
            .execute_sql(&format!("CREATE DATABASE {db}"))
            .await
            .unwrap();
        session
            .execute_sql(&format!("CREATE TABLE {db}.T (X INT)"))
            .await
            .unwrap();
        session
            .execute_sql(&format!("INSERT INTO {db}.T VALUES ({value})"))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn view_binds_unqualified_tables_in_its_own_database() {
    let engine = Engine::open();
    two_databases(&engine).await;
    let owner = engine.open_embedded_session();
    owner.execute_sql("USE A").await.unwrap();
    owner
        .execute_sql("CREATE VIEW V AS SELECT X FROM T")
        .await
        .unwrap();
    // A CTE named like a base table keeps its scope inside the view.
    owner
        .execute_sql("CREATE VIEW C AS WITH T AS (SELECT 40 AS X) SELECT X + 2 AS X FROM T")
        .await
        .unwrap();
    owner
        .execute_sql("CREATE VIEW Nested AS SELECT X + 10 AS Y FROM V")
        .await
        .unwrap();

    // Caller in the other database: `T` inside A.V must still mean A.T.
    let caller = engine.open_embedded_session();
    caller.execute_sql("USE B").await.unwrap();
    assert_eq!(scalar(&caller, "SELECT X FROM A.V").await, "1");
    assert_eq!(scalar(&caller, "SELECT X FROM T").await, "2");
    assert_eq!(scalar(&caller, "SELECT X FROM A.C").await, "42");
    assert_eq!(scalar(&caller, "SELECT Y FROM A.Nested").await, "11");

    // Caller with no database selected.
    let anonymous = engine.open_embedded_session();
    assert_eq!(scalar(&anonymous, "SELECT X FROM A.V").await, "1");
    assert_eq!(scalar(&anonymous, "SELECT Y FROM A.Nested").await, "11");
    fails(&anonymous, "SELECT X FROM V", "no database selected").await;

    // A view in B over A's view, created without selecting a database.
    anonymous
        .execute_sql("CREATE VIEW B.Over AS SELECT V.X + T.X AS S FROM A.V JOIN T ON TRUE")
        .await
        .unwrap();
    assert_eq!(scalar(&anonymous, "SELECT S FROM B.Over").await, "3");
    assert_eq!(scalar(&owner, "SELECT S FROM B.Over").await, "3");
}

#[tokio::test]
async fn create_view_validates_before_publishing() {
    let engine = Engine::open();
    two_databases(&engine).await;
    let session = engine.open_embedded_session();
    fails(
        &session,
        "CREATE VIEW V AS SELECT X FROM A.T",
        "no database selected",
    )
    .await;
    session.execute_sql("USE A").await.unwrap();
    session
        .execute_sql("CREATE VIEW V AS SELECT X FROM T")
        .await
        .unwrap();

    // Missing dependency: rejected, and nothing is published.
    fails_with(
        &session,
        "CREATE VIEW Bad AS SELECT X FROM Missing",
        ErrorKind::TableNotFound,
    )
    .await;
    fails(&session, "SELECT * FROM Bad", "bad").await;
    // Column list must match the query's output.
    fails_with(
        &session,
        "CREATE VIEW Bad (P, Q) AS SELECT X FROM T",
        ErrorKind::InvalidArgument,
    )
    .await;
    fails(&session, "SELECT * FROM Bad", "bad").await;
    // Read-only rule shared with plain SELECT.
    fails_with(
        &session,
        "CREATE VIEW Bad AS SELECT X FROM T FOR UPDATE",
        ErrorKind::Unsupported,
    )
    .await;
    fails(&session, "SELECT * FROM Bad", "bad").await;

    // Invalid replacements keep the previous definition.
    for (sql, kind) in [
        (
            "CREATE OR REPLACE VIEW V AS SELECT X FROM Missing",
            ErrorKind::TableNotFound,
        ),
        (
            "CREATE OR REPLACE VIEW V (P, Q) AS SELECT X FROM T",
            ErrorKind::InvalidArgument,
        ),
        (
            "CREATE OR REPLACE VIEW V AS SELECT X FROM T FOR UPDATE",
            ErrorKind::Unsupported,
        ),
        // Conflicts are settled before validation.
        (
            "CREATE VIEW V AS SELECT X FROM Missing",
            ErrorKind::AlreadyExists(AlreadyExistsTarget::Table),
        ),
    ] {
        fails_with(&session, sql, kind).await;
        assert_eq!(scalar(&session, "SELECT X FROM V").await, "1", "{sql}");
    }
    // IF NOT EXISTS on an existing view is a no-op, even for an invalid candidate.
    session
        .execute_sql("CREATE VIEW IF NOT EXISTS V AS SELECT X FROM Missing")
        .await
        .unwrap();
    assert_eq!(scalar(&session, "SELECT X FROM V").await, "1");
    // A valid replacement takes effect.
    session
        .execute_sql("CREATE OR REPLACE VIEW V AS SELECT X + 100 AS X FROM T")
        .await
        .unwrap();
    assert_eq!(scalar(&session, "SELECT X FROM V").await, "101");
}

#[tokio::test]
async fn create_view_rejects_direct_and_indirect_cycles() {
    let engine = Engine::open();
    two_databases(&engine).await;
    let session = engine.open_embedded_session();
    session.execute_sql("USE A").await.unwrap();
    fails(
        &session,
        "CREATE VIEW Loop AS SELECT * FROM Loop",
        "recursive",
    )
    .await;
    fails_with(
        &session,
        "CREATE VIEW Loop2 AS SELECT * FROM Loop2",
        ErrorKind::InvalidArgument,
    )
    .await;
    fails(&session, "SELECT * FROM Loop", "loop").await;

    session
        .execute_sql("CREATE VIEW V1 AS SELECT X FROM T")
        .await
        .unwrap();
    session
        .execute_sql("CREATE VIEW V2 AS SELECT X FROM V1")
        .await
        .unwrap();
    session
        .execute_sql("CREATE VIEW B.V3 AS SELECT X FROM A.V2")
        .await
        .unwrap();
    // Direct self-reference through OR REPLACE, then a cycle across databases.
    fails(
        &session,
        "CREATE OR REPLACE VIEW V1 AS SELECT X FROM V1",
        "recursive",
    )
    .await;
    fails(
        &session,
        "CREATE OR REPLACE VIEW V1 AS SELECT X FROM B.V3",
        "recursive",
    )
    .await;
    assert_eq!(scalar(&session, "SELECT X FROM V1").await, "1");
    assert_eq!(scalar(&session, "SELECT X FROM B.V3").await, "1");
}

#[tokio::test]
async fn table_and_view_names_are_exclusive() {
    let engine = Engine::open();
    two_databases(&engine).await;
    let session = engine.open_embedded_session();
    session.execute_sql("USE A").await.unwrap();
    fails(&session, "CREATE VIEW T AS SELECT 1 AS X", "already exists").await;
    session
        .execute_sql("CREATE VIEW V AS SELECT 1 AS X")
        .await
        .unwrap();
    fails(&session, "CREATE TABLE V (X INT)", "already exists").await;
    fails(&session, "DROP VIEW T", "not a view").await;
    assert_eq!(scalar(&session, "SELECT X FROM V").await, "1");
}

// Records DataFusion 55.2.0 behaviour for SUBSTRING / EXTRACT edge cases. These
// expectations document what the engine does today; they are not claims about
// MySQL compatibility (zero and negative starts differ from MySQL).
#[tokio::test]
async fn substring_and_extract_columns_nulls_and_edges() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE F").await.unwrap();
    session.execute_sql("USE F").await.unwrap();
    session
        .execute_sql("CREATE TABLE R (Id INT, Txt VARCHAR(20), D DATE, Ts DATETIME)")
        .await
        .unwrap();
    session
        .execute_sql(
            "INSERT INTO R VALUES (1, '数据库abc', DATE '1995-07-01', TIMESTAMP '1996-12-31 23:59:58'), (2, NULL, NULL, NULL)",
        )
        .await
        .unwrap();
    for (sql, kind, expected) in [
        (
            "SELECT SUBSTRING(Txt FROM 1 FOR 3) FROM R ORDER BY Id",
            DataType::Utf8,
            [Some("数据库"), None],
        ),
        (
            "SELECT SUBSTRING(Txt FROM 3) FROM R ORDER BY Id",
            DataType::Utf8,
            [Some("库abc"), None],
        ),
        (
            "SELECT EXTRACT(YEAR FROM D) FROM R ORDER BY Id",
            DataType::Int32,
            [Some("1995"), None],
        ),
        (
            "SELECT EXTRACT(MONTH FROM Ts) FROM R ORDER BY Id",
            DataType::Int32,
            [Some("12"), None],
        ),
        (
            "SELECT EXTRACT(SECOND FROM Ts) FROM R ORDER BY Id",
            DataType::Int32,
            [Some("58"), None],
        ),
    ] {
        let rows = batch(session.execute_sql(sql).await.unwrap()).await;
        let column = rows.column(0);
        assert_eq!(column.data_type(), &kind, "{sql}");
        let actual: Vec<_> = (0..rows.num_rows())
            .map(|row| {
                (!column.is_null(row)).then(|| array_value_to_string(column.as_ref(), row).unwrap())
            })
            .collect();
        assert_eq!(
            actual.iter().map(Option::as_deref).collect::<Vec<_>>(),
            expected,
            "{sql}"
        );
    }
    check(
        &session,
        "SUBSTRING('数据库' FROM 2 FOR 1), SUBSTRING('abcdef' FROM 0 FOR 3), SUBSTRING('abcdef' FROM -2 FOR 4), SUBSTRING('abcdef' FROM -2), SUBSTRING('abcdef' FROM 0), SUBSTRING('abcdef' FROM 2 FOR 0), SUBSTRING('abcdef' FROM 10), SUBSTRING('abc' FROM NULL)",
        &[
            (DataType::Utf8, Some("据")),
            (DataType::Utf8, Some("ab")),
            (DataType::Utf8, Some("a")),
            (DataType::Utf8, Some("abcdef")),
            (DataType::Utf8, Some("abcdef")),
            (DataType::Utf8, Some("")),
            (DataType::Utf8, Some("")),
            (DataType::Utf8, None),
        ],
    )
    .await;
    check(
        &session,
        "EXTRACT(EPOCH FROM DATE '1970-01-02'), EXTRACT(DAY FROM DATE '1995-07-01')",
        &[
            (DataType::Float64, Some("86400.0")),
            (DataType::Int32, Some("1")),
        ],
    )
    .await;
    rejects(&session, "SUBSTRING('abcdef' FROM 2 FOR -1)", "negative").await;
}
