# Ferrolap SQL 回归

运行 `cargo test --locked --offline -p ferrolap-testkit`。测试从本目录递归发现 `.slt`，每个文件使用一个全新的内存 Engine，并通过进程内会话执行 SQL。跨语句复用会话，因此可以用 `USE` 和 `SET`。失败信息包含文件和行号。MySQL 协议跑法计划在 M5 接入。

- `query` 严格比较返回的列类型。整数用 `I`，浮点数和 DECIMAL 用 `R`，UTF-8 文本用 `T`，其他 Arrow 类型用 `?`。`statement count N` 比较影响行数。
- SQL NULL 写作 `NULL`，空文本写作 `(empty)`。同名文本值分别写作 `\NULL`、`\(empty)`。反斜杠、换行、回车和制表符分别用 `\\`、`\n`、`\r` 和 `\t` 表示，便于在一行断言 SHOW CREATE TABLE。
- `statement error` 使用正则匹配 `ErrorKind` 的显示前缀和原始消息，例如 `^unsupported: .*phase 2`。`unsupported:`、`ambiguous column:`、`internal:` 分别对应 M2 用例中的 1235、1052、1105。协议码映射由协议层测试验证。
- 无顺序保证的多行结果可以用 `rowsort`。EXPLAIN 用 `statement ok` 验证能够执行，计划文本会随 DataFusion 的格式及优化器调整。
- SQL 结果记录比较值和类型。会话测试 `select_binds_aliases_ctes_subqueries_and_join_columns` 还比较输出列名的原始大小写。`insert_write_gate_preserves_ddl_and_existing_query_rejections` 通过 catalog 构造带非空 `primary_key` 的 Duplicate 表，并检查两种 INSERT。`distribution_defaults_and_validates_bucket_counts_and_columns` 检查省略 BUCKETS 时随 CPU 核数变化的默认值。

本目录收录自写用例。按 G-15，运行时生成的基准用例放在已忽略的 `tests/generated/`。
