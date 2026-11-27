use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    DictionaryArray, Float32Array, Float64Array, Int8Array, Int8DictionaryArray, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, NullArray, RecordBatch,
    StringArray, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt64Array,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
use ferrolap_common::ErrorKind;
use ferrolap_types::{LOGICAL_TYPE_METADATA_KEY, LogicalType, field_with_logical_type};

use super::*;

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(columns).unwrap()
}

fn texts(batch: &RecordBatch) -> Vec<Vec<Option<String>>> {
    text_rows(batch)
        .unwrap()
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| value.map(|bytes| String::from_utf8(bytes).unwrap()))
                .collect()
        })
        .collect()
}

fn one(column: ArrayRef) -> Vec<Option<String>> {
    texts(&batch(vec![("c", column)]))
        .into_iter()
        .map(|mut row| row.remove(0))
        .collect()
}

fn s(value: &str) -> Option<String> {
    Some(value.to_owned())
}

#[test]
fn lenenc_int_boundaries() {
    let cases: [(u64, &[u8]); 9] = [
        (0, &[0x00]),
        (250, &[0xfa]),
        (251, &[0xfc, 0xfb, 0x00]),
        ((1 << 16) - 1, &[0xfc, 0xff, 0xff]),
        (1 << 16, &[0xfd, 0x00, 0x00, 0x01]),
        ((1 << 24) - 1, &[0xfd, 0xff, 0xff, 0xff]),
        (1 << 24, &[0xfe, 0, 0, 0, 1, 0, 0, 0, 0]),
        (
            u64::MAX,
            &[0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        ),
        (
            0x0102_0304_0506_0708,
            &[0xfe, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01],
        ),
    ];
    for (value, expected) in cases {
        let mut out = Vec::new();
        put_lenenc_int(&mut out, value);
        assert_eq!(out, expected, "value {value}");
    }
}

#[test]
fn text_row_writes_null_marker_and_lenenc_strings() {
    let long = vec![b'x'; 251];
    let mut out = Vec::new();
    put_text_row(
        &mut out,
        &[
            Some(b"ab".to_vec()),
            None,
            Some(Vec::new()),
            Some(long.clone()),
        ],
    );
    let mut expected = vec![0x02, b'a', b'b', 0xfb, 0x00, 0xfc, 0xfb, 0x00];
    expected.extend_from_slice(&long);
    assert_eq!(out, expected);
}

#[test]
fn integers_floats_and_booleans() {
    let rows = texts(&batch(vec![
        (
            "b",
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as _,
        ),
        (
            "i8",
            Arc::new(Int8Array::from(vec![Some(-128), Some(127), None])) as _,
        ),
        (
            "i16",
            Arc::new(Int16Array::from(vec![Some(-1), Some(0), None])) as _,
        ),
        (
            "i32",
            Arc::new(Int32Array::from(vec![Some(i32::MIN), Some(7), None])) as _,
        ),
        (
            "i64",
            Arc::new(Int64Array::from(vec![Some(i64::MAX), Some(-7), None])) as _,
        ),
        (
            "u64",
            Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(0), None])) as _,
        ),
        (
            "f32",
            Arc::new(Float32Array::from(vec![Some(1.5), Some(-0.25), None])) as _,
        ),
        (
            "f64",
            Arc::new(Float64Array::from(vec![Some(2.0), Some(0.1), None])) as _,
        ),
    ]));
    assert_eq!(
        rows,
        vec![
            vec![
                s("1"),
                s("-128"),
                s("-1"),
                s("-2147483648"),
                s("9223372036854775807"),
                s("18446744073709551615"),
                s("1.5"),
                s("2")
            ],
            vec![
                s("0"),
                s("127"),
                s("0"),
                s("7"),
                s("-7"),
                s("0"),
                s("-0.25"),
                s("0.1")
            ],
            vec![None; 8],
        ]
    );
}

#[test]
fn decimal_pads_to_scale() {
    let decimals = Decimal128Array::from(vec![Some(150), Some(-5), Some(0), None])
        .with_precision_and_scale(10, 2)
        .unwrap();
    assert_eq!(
        one(Arc::new(decimals)),
        vec![s("1.50"), s("-0.05"), s("0.00"), None]
    );
    let whole = Decimal128Array::from(vec![Some(42)])
        .with_precision_and_scale(5, 0)
        .unwrap();
    assert_eq!(one(Arc::new(whole)), vec![s("42")]);
}

#[test]
fn date_and_datetime_formats() {
    // 0001-01-01 (-719_162) is outside MySQL DATE; see
    // `date32_outside_mysql_date_range_is_unsupported`.
    let dates = Date32Array::from(vec![Some(0), Some(19_762), Some(-1), None]);
    assert_eq!(
        one(Arc::new(dates)),
        vec![s("1970-01-01"), s("2024-02-09"), s("1969-12-31"), None]
    );
    let datetimes = TimestampMicrosecondArray::from(vec![
        Some(0),
        Some(1_707_480_123_000_000),
        Some(1_707_480_123_000_500),
        Some(-1),
        None,
    ]);
    assert_eq!(
        one(Arc::new(datetimes)),
        vec![
            s("1970-01-01 00:00:00"),
            s("2024-02-09 12:02:03"),
            s("2024-02-09 12:02:03.000500"),
            s("1969-12-31 23:59:59.999999"),
            None
        ]
    );
    let seconds = TimestampSecondArray::from(vec![Some(86_399)]);
    assert_eq!(one(Arc::new(seconds)), vec![s("1970-01-01 23:59:59")]);
}

#[test]
fn date32_outside_mysql_date_range_is_unsupported() {
    // Day counts are proleptic Gregorian offsets from 1970-01-01.
    let rejected = [
        (-354_286, 999),     // 999-12-31
        (-719_162, 1),       // 0001-01-01, previously accepted by #50
        (-719_893, -1),      // negative year
        (2_932_897, 10_000), // 10000-01-01
        (i32::MIN, -5_877_641),
        (i32::MAX, 5_881_580),
    ];
    for (days, year) in rejected {
        let dates = Date32Array::from(vec![Some(days)]);
        let err = text_rows(&batch(vec![("dt", Arc::new(dates) as _)])).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "year {year}: {err}");
        let mapped = crate::map_error_kind(err.kind());
        assert_eq!(
            (mapped.errno, mapped.sqlstate),
            (1235, "42000"),
            "year {year}"
        );
        let message = err.to_string();
        assert!(message.contains(&year.to_string()), "{message}");
        assert!(
            !message.contains(&format!("{year:04}-")),
            "year {year} must not be written as an ISO date: {message}"
        );
    }

    let accepted = Date32Array::from(vec![Some(-354_285), Some(2_932_896), None]);
    assert_eq!(
        one(Arc::new(accepted)),
        vec![s("1000-01-01"), s("9999-12-31"), None]
    );

    // One illegal value fails the batch. The legal neighbor is not returned.
    let mixed = Date32Array::from(vec![Some(-354_285), Some(-719_162)]);
    let err = text_rows(&batch(vec![("dt", Arc::new(mixed) as _)])).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
}

#[test]
fn strings_are_read_in_place_and_binary_is_raw() {
    let view = StringViewArray::from(vec![Some("a long enough string value"), None]);
    let large = LargeStringArray::from(vec![Some("ü"), Some("")]);
    let dictionary: DictionaryArray<Int32Type> = vec!["x", "y", "x"].into_iter().collect();
    assert_eq!(
        one(Arc::new(view)),
        vec![s("a long enough string value"), None]
    );
    assert_eq!(one(Arc::new(large)), vec![s("ü"), s("")]);
    assert_eq!(one(Arc::new(dictionary)), vec![s("x"), s("y"), s("x")]);
    let binary = BinaryArray::from(vec![Some(&[0u8, 0xff][..]), None]);
    assert_eq!(
        text_rows(&batch(vec![("b", Arc::new(binary) as _)])).unwrap(),
        vec![vec![Some(vec![0, 0xff])], vec![None]]
    );
    let large_binary = LargeBinaryArray::from(vec![Some(&[1u8][..])]);
    assert_eq!(
        text_rows(&batch(vec![("b", Arc::new(large_binary) as _)])).unwrap(),
        vec![vec![Some(vec![1])]]
    );
}

#[test]
fn null_type_column_is_all_null() {
    assert_eq!(one(Arc::new(NullArray::new(2))), vec![None, None]);
}

#[test]
fn column_metadata_follows_the_type_table() {
    let schema = Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i", DataType::Int32, false),
        Field::new("u", DataType::UInt64, true),
        Field::new("u8", DataType::UInt8, true),
        Field::new("d", DataType::Decimal128(12, 3), true),
        Field::new("f", DataType::Float64, true),
        Field::new("dt", DataType::Date32, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("n", DataType::Null, true),
    ]);
    let columns = columns_for_schema(&schema).unwrap();
    let summary: Vec<_> = columns
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.column_type.type_code,
                c.column_type.charset,
                c.column_type.length,
                c.decimals,
                c.flags,
            )
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            ("b", 1, 63, 1, 0, 0),
            ("i", 3, 63, 11, 0, NOT_NULL_FLAG),
            ("u", 8, 63, 20, 0, UNSIGNED_FLAG),
            ("u8", 1, 63, 3, 0, UNSIGNED_FLAG),
            ("d", 246, 63, 12, 3, 0),
            ("f", 5, 63, 22, 31, 0),
            ("dt", 10, 63, 10, 0, 0),
            ("ts", 12, 63, 26, 6, 0),
            ("s", 253, 45, 65_535, 0, 0),
            ("bin", 252, 63, 65_535, 0, BINARY_FLAG),
            ("n", NULL_TYPE, 63, 0, 0, 0),
        ]
    );
}

#[test]
fn unsupported_types_are_rejected_with_unsupported() {
    for data_type in [
        DataType::Decimal256(40, 2),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Float16,
        DataType::Date64,
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
    ] {
        let err = column_for_field(&Field::new("c", data_type.clone(), true)).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{data_type}");
    }
    let nanos = TimestampNanosecondArray::from(vec![Some(1)]);
    let err = text_rows(&batch(vec![("c", Arc::new(nanos) as _)])).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
    let time = Time64MicrosecondArray::from(vec![Some(1)]);
    let err = text_rows(&batch(vec![("c", Arc::new(time) as _)])).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
}

#[test]
fn unsigned_small_types_encode_without_sign() {
    assert_eq!(one(Arc::new(UInt8Array::from(vec![255]))), vec![s("255")]);
}

#[test]
fn out_of_range_timestamp_is_an_error_not_null() {
    let seconds = TimestampSecondArray::from(vec![Some(i64::MAX)]);
    let err = text_rows(&batch(vec![("c", Arc::new(seconds) as _)])).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
}

#[test]
fn views_millis_and_dictionary_nulls() {
    let millis = TimestampMillisecondArray::from(vec![Some(1_500), Some(-1), None]);
    assert_eq!(
        one(Arc::new(millis)),
        vec![
            s("1970-01-01 00:00:01.500000"),
            s("1969-12-31 23:59:59.999000"),
            None
        ]
    );
    let view = BinaryViewArray::from(vec![Some(&b"\x00view bytes longer than twelve"[..]), None]);
    assert_eq!(
        text_rows(&batch(vec![("b", Arc::new(view) as _)])).unwrap(),
        vec![
            vec![Some(b"\x00view bytes longer than twelve".to_vec())],
            vec![None]
        ]
    );
    // A null key and a key pointing at a null value both encode as NULL.
    let values = StringArray::from(vec![Some("a"), None]);
    let keys = arrow::array::Int8Array::from(vec![Some(0), None, Some(1), Some(0)]);
    let dictionary = Int8DictionaryArray::try_new(keys, Arc::new(values)).unwrap();
    assert_eq!(one(Arc::new(dictionary)), vec![s("a"), None, None, s("a")]);
    // Dictionary over view values is read in place, without a cast.
    let values = StringViewArray::from(vec!["first value that is long", "x"]);
    let keys = arrow::array::Int8Array::from(vec![1, 0, 1]);
    let dictionary = Int8DictionaryArray::try_new(keys, Arc::new(values)).unwrap();
    assert_eq!(
        one(Arc::new(dictionary)),
        vec![s("x"), s("first value that is long"), s("x")]
    );
}

#[test]
fn logical_type_hint_reports_json_and_declared_lengths() {
    let field = Field::new("j", DataType::Utf8, true);
    let json = column_for_field_as(&field, Some(&LogicalType::Json)).unwrap();
    let string = column_for_field_as(&field, None).unwrap();
    assert_eq!(json.column_type.type_code, 245);
    assert_eq!(string.column_type.type_code, 253);
    let varchar = column_for_field_as(&field, Some(&LogicalType::Varchar { chars: 10 })).unwrap();
    assert_eq!(
        (varchar.column_type.type_code, varchar.column_type.length),
        (253, 40)
    );
    // Views are reported like their base type, so the hint still applies.
    let view = Field::new("j", DataType::Utf8View, false);
    let json = column_for_field_as(&view, Some(&LogicalType::Json)).unwrap();
    assert_eq!(
        (json.column_type.type_code, json.flags),
        (245, NOT_NULL_FLAG)
    );
    let err = column_for_field_as(&field, Some(&LogicalType::Int)).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
}

#[test]
fn non_nullable_null_column_has_no_not_null_flag() {
    let column = column_for_field(&Field::new("n", DataType::Null, false)).unwrap();
    assert_eq!(column.flags, 0);
}

#[test]
fn dictionary_with_empty_values_is_all_null_or_empty() {
    let values = StringArray::from(Vec::<Option<&str>>::new());
    let keys = arrow::array::Int8Array::from(vec![None, None]);
    let dictionary = Int8DictionaryArray::try_new(keys, Arc::new(values.clone())).unwrap();
    assert_eq!(one(Arc::new(dictionary)), vec![None, None]);
    let keys = arrow::array::Int8Array::from(Vec::<Option<i8>>::new());
    let dictionary = Int8DictionaryArray::try_new(keys, Arc::new(values)).unwrap();
    let batch = batch(vec![("c", Arc::new(dictionary) as _)]);
    assert!(text_rows(&batch).unwrap().is_empty());
}

#[test]
fn schema_metadata_reports_json_and_declared_lengths() {
    let schema = Schema::new(vec![
        field_with_logical_type("j", &LogicalType::Json, true),
        field_with_logical_type("c", &LogicalType::Char { chars: 4 }, true),
        field_with_logical_type("v", &LogicalType::Varchar { chars: 10 }, true),
        Field::new("s", DataType::Utf8, true),
    ]);
    let columns = columns_for_schema(&schema).unwrap();
    assert_eq!(columns[0].column_type.type_code, 245);
    assert_eq!(
        (
            columns[1].column_type.type_code,
            columns[1].column_type.length
        ),
        (253, 16)
    );
    assert_eq!(
        (
            columns[2].column_type.type_code,
            columns[2].column_type.length
        ),
        (253, 40)
    );
    // Bare Utf8 without metadata is still STRING; that is not the final M5 mapping.
    assert_eq!(columns[3].column_type.type_code, 253);
    assert_eq!(
        schema
            .field(0)
            .metadata()
            .get(LOGICAL_TYPE_METADATA_KEY)
            .map(String::as_str),
        Some("JSON")
    );
}
