# Ferrolap SQL 回归

运行 `cargo test --locked --offline -p ferrolap-testkit --test sqllogictest`。驱动递归发现本目录中的全部 `.slt`，每个文件分别以进程内内存引擎、进程内列存引擎、连接内存引擎的 MySQL 协议客户端执行。每轮为文件创建独立引擎并复用会话，因此 `USE` 和 `SET` 跨语句生效。协议驱动使用 `mysql_async =0.37.1`，需要能监听并连接 `127.0.0.1` 上的临时端口。

只运行进程内用例可在命令末尾添加 `self_authored_sqllogictests`。只运行协议用例可添加 `协议`，其中包括独立的八列进程列表测试。

- `query` 严格比较返回的列类型。整数用 `I`，浮点数和 DECIMAL 用 `R`，UTF-8 文本用 `T`，其他 Arrow 类型用 `?`。`statement count N` 比较影响行数。
- SQL NULL 写作 `NULL`，空文本写作 `(empty)`。同名文本值分别写作 `\NULL`、`\(empty)`。反斜杠、换行、回车和制表符分别用 `\\`、`\n`、`\r` 和 `\t` 表示，便于在一行断言 SHOW CREATE TABLE。
- 协议驱动在比较前把 BOOLEAN 的 `1` / `0` 转为 Arrow 显示的 `true` / `false`，并统一 DATETIME、浮点数和二进制的显示。
- `functions/str_to_date.slt` 中的三条原始 TIME 查询，以及 `functions/curdate_now.slt` 中列类型为纳秒时间戳的空结果查询 `SELECT now() WHERE 1 = 0`，均通过 `skipif mysql_wire` 仅在进程内执行。两种入口共用对应的显式转换查询，分别将 TIME 转为字符串、将 `now()` 转为微秒时间戳。全部 `.slt` 文件仍进入协议跑法。
- `statement error` 使用正则匹配 `ErrorKind` 的显示前缀和原始消息，例如 `^unsupported: .*phase 2`。协议驱动按 errno 补上前缀并保留原消息。现有用例将共享的 1105 映射为 `internal:`。
- `SHOW PROCESSLIST` 的进程内用例验证七列 `SessionId, QueryId, Group, State, Time, MemoryBytes, User`。协议跑法跳过该条，由独立测试验证 Q13 的八列 `Id, User, Host, db, Command, Time, State, Info`，包括当前连接为 `Query`、`Info` 显示该语句并按普通列表规则最多保留 100 个字符。
- 无顺序保证的多行结果可以用 `rowsort`。EXPLAIN 用 `statement ok` 验证能够执行，计划文本会随 DataFusion 的格式及优化器调整。
- SQL 结果记录比较值和类型。会话测试 `select_binds_aliases_ctes_subqueries_and_join_columns` 还比较输出列名的原始大小写。`insert_write_gate_preserves_ddl_and_existing_query_rejections` 通过 catalog 构造带非空 `primary_key` 的 Duplicate 表，并检查两种 INSERT。`distribution_defaults_and_validates_bucket_counts_and_columns` 检查省略 BUCKETS 时随 CPU 核数变化的默认值。

本目录收录自写用例。按 G-15，运行时生成的基准用例放在已忽略的 `tests/generated/`。
