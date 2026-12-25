---
title: Compatibility Differences
lang: en
source: compatibility-differences.md
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Compatibility Differences

中文：[兼容性差异清单](compatibility-differences.md)

## SQL semantics

| Semantics | Ferrolap M2 | Notes | Decision |
| --- | --- | --- | --- |
| `STRING` as a key column | Not allowed as a sort key or key column. An invalid type returns 1210 / HY000, and the message includes the column name and type. | — | Q-T14.1 |
| `DROP DATABASE` on a non-empty database without `FORCE` | Rejected with 1105 / HY000. The MVP has no `RECOVER`, and this intentionally avoids irreversible accidental deletion. With `FORCE`, the tables are dropped one by one and then the database is dropped. | — | Q-T14.2 |
| `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK` | Accepted, but each statement commits independently; `ROLLBACK` does not undo statements that have already executed. Forms with the same semantics (`AND NO CHAIN`, `WORK` or `TRANSACTION` after `BEGIN`/`COMMIT`/`ROLLBACK`) are also accepted; forms with a transaction mode (such as `READ ONLY`), `AND CHAIN`, or `SAVEPOINT` return 1235 / 42000. When combined with multiple statements, each statement still commits independently (#53 / MVP §6.7). | In MySQL, `ROLLBACK` undoes the statements executed in the current transaction. | MVP §6.7; test plan §2.10.2 |

Except for the transaction statement row, the differences above were finalized by the architect on 2026-11-21. See [MVP §7.1](../design/phase1-standalone-mvp.md#71-sql-子集) for details.

## MySQL protocol and display (decisions recorded on 2026-11-27)

See the [M5 protocol decisions](../design/decisions/2026-11-27-m5-protocol.md) for details. P4 could ship with upstream behavior and record the differences, without treating those differences as the final M5 delivery (always enabling `CLIENT_DEPRECATE_EOF` is an accepted product choice, not a difference to be fixed). Item-by-item M5 evidence is in the [acceptance record](../test/m5-acceptance.md); sign-off is pending confirmation by Wei and the test manager.

| Item | Ferrolap behavior | Comparison / notes | Decision |
| --- | --- | --- | --- |
| Differences recorded in P4 | Greeting collation 45, column charset 45 / 63 and decimals, authentication failure 1045, unsupported command 1047, and the last three capability bits are all implemented | `COM_STMT_SEND_LONG_DATA` and `COM_STMT_EXECUTE` with an unknown statement ID return 1047 / 08S01, and the connection remains usable | 2026-11-27 Q5 |
| FLOAT / DOUBLE text | Shortest decimal representation in Rust (`2.0` → `2`) | Does not match the MySQL / DataFusion display; differs from the display of the mysql CLI | 2026-11-27 Q9 (keeps #50) |
| Protocol process list and kill permissions | M5 has no permission model; every authenticated user can view and kill all connections | To be decided again when permissions are implemented | Q13 |
| Protocol process list state | `State` is always an empty string; `Command` is only `Query` or `Sleep` | Waiting for admission also counts as `Query` | Q13 |
| `KILL QUERY` and write backpressure | A logical message that has started being written is finished first (including continuation packets of the same message), then 1317 / 70100 is returned at a message boundary, and the connection remains usable | Both steps share a 1-second write deadline. If the peer keeps not reading and the deadline expires, the connection is closed to protect packet boundaries. Before the successful end packet is committed, cancellation is checked and the statement is deregistered atomically; after that, `KILL QUERY` treats the connection as idle | Q13 |
| `KILL MUTATION` | Returns 1235 / 42000 | Not supported in M5 | Q13 |
| `COM_PROCESS_INFO` / `COM_PROCESS_KILL` | Equivalent to plain `SHOW PROCESSLIST` and `KILL CONNECTION`, respectively | An unknown connection returns 1094 / HY000; killing itself returns OK first and then closes | Q13, M5 S5 |
| `SELECT @@max_allowed_packet` | opensrv intercepts an exact match and hard-codes 67108864, without going through `on_query` | Avoids conflicts with the system variable table; recorded as a known difference or compat item | 2026-11-27 Q5 |

## Known MySQL protocol differences (M5 P4 / P5 / P6)

P4 performed the handshake exactly as the pinned opensrv-mysql (`de6178b2`, `default-features = false`) does, without a fork. From P5 on, the project fork [`ferrolap/opensrv`](https://github.com/ferrolap/opensrv) is used (commit `beb6c0045b3eed0874cf0d5b5850da72f042b616`, based on `ferrolap/m5-disconnect` / `a09f66c0` and upstream `de6178b2`, still `default-features = false`; see `FERROLAP_FORK.md` in that repository for the changes). The table below records the protocol implementation status and current behavior.

| Item | Actual behavior | Target | Notes |
| --- | --- | --- | --- |
| Greeting collation | **Changed to 45** (`utf8mb4_general_ci`) | 45 (`utf8mb4_general_ci`) | Fork `a09f66c0`; in P4 it was 33 (`utf8_general_ci`), hard-coded upstream with no shim knob. Other handshake fields are unchanged |
| capability | **Added in P6**: the greeting declares `CLIENT_TRANSACTIONS`, `CLIENT_MULTI_RESULTS`, and `CLIENT_MULTI_STATEMENTS`; `CLIENT_DEPRECATE_EOF` is still always set | The last three bits have been declared since P6. `CLIENT_DEPRECATE_EOF` stays enabled | `CLIENT_SSL` is not declared |
| Column charset / decimals | **Written as in P1**: charset 45 for character columns, 63 for VARBINARY and similar; decimals 31 for FLOAT/DOUBLE, the scale for DECIMAL, 6 for DATETIME, and 0 otherwise | The charset 45 / 63 and decimals computed in P1 appear in ColumnDefinition41 | Fork `66c6cd05` added fields to `Column`; `opensrv_columns` passes the P1 values. In P4, character columns used 33 and decimals were always 0 |
| `COM_FIELD_LIST` | **Implemented** | Returns column definitions by table | ferrolap looks up base tables only in the current database, does not support qualified names, and returns 1146 for views. Wildcards match by character, and column name comparison follows the identifier case rules. The end packet is written according to client capabilities |
| No database selected | `COM_FIELD_LIST` returns 1046 / 3D000 | — | `SHOW` paths that need a current database still return 1049 / 42000 |
| Authentication failure | **Fixed in P5**: unknown users and wrong passwords both get 1045 / 28000 with the message `Access denied for user '<user>' (using password: YES/NO)`, without revealing whether the user exists | 1045 / 28000 | Fork change 1; in P4 it was 1698 |
| Database selection | **Implemented**. The initial database in the handshake, `COM_INIT_DB`, and SQL `USE` update the current database of the session | A nonexistent database returns 1049 / 42000. A failed handshake disconnects; a failed ordinary command keeps the previous database and the connection | PQ-CM-01, PQ-HS-10, PQ-CLI-02 |
| Unsupported commands | **1047 / 08S01 implemented**, including `COM_CHANGE_USER`, `COM_RESET_CONNECTION`, `COM_STMT_RESET`, and `COM_STMT_SEND_LONG_DATA`. Wired in M7 (the implementation was merged to `main` in #161): `COM_STMT_PREPARE`, `COM_STMT_EXECUTE`, and `COM_STMT_CLOSE`. PREPARE returns the statement ID, the number of parameters, and result column descriptions; EXECUTE returns binary result rows; CLOSE has no response per the protocol and removes the statement. `COM_STMT_CLOSE` already had no response in M5 | `COM_STMT_EXECUTE` with an unknown statement ID (including the same ID after CLOSE) and `COM_STMT_SEND_LONG_DATA` return 1047, after which the connection remains usable. Prepared statements currently accept only `SELECT`; some parameter types are not supported, see [Connecting to Ferrolap](../user-guide/connect.en.md#server-side-prepared-statements) | MVP §6.3, Q5.6, PQ-CM-06 |
| `SELECT @@max_allowed_packet` | An exact match is intercepted upstream and always returns 67108864, without entering `on_query` | Match the system variable table, or keep it as a compat item | Avoids misjudging the result as a query result when it conflicts with the variable table |
| `[mysql] max_connections` | Default 1024; when exceeded, new connections are rejected before the handshake with 1040 / 08004 (`Too many connections`) | MVP §7.3 | Connections in the handshake also count toward the limit |

`server_version` is configurable and defaults to `8.0.33-ferrolap`, without appending the product version. The greeting plugin is fixed to `mysql_native_password`; for the AuthSwitch rules, see MVP §6.2 (P5 decision on 2026-11-27): if the plugin name in the client's first packet is not `mysql_native_password`, the server switches, regardless of whether the first response is empty. From P5 on, passwords are checked by `Engine::authenticate` against `[[auth.users]]`. From P6 on, `COM_QUERY` is split at top-level semicolons in the protocol layer, each statement is passed to `QueryBackend` with `execute`, and multiple result sets are written in order; if one fails midway, the results that already succeeded are still sent, followed by ERR, and the remaining statements are not executed. The result of each statement (including the OK / EOF end packet) is written before the next statement runs; if writing a result fails (the peer has disconnected), the remaining statements are not executed, and the connection exit path calls `close_session` as usual. Cancellation on disconnect during execution (Q12 decision on 2026-11-27): while a statement is executing, the fork's command loop reads ahead on the read half, and the bytes are appended to opensrv's own packet read buffer (no peek; after the read-ahead append, the buffer does not exceed 4 KiB); when EOF (FIN), a connection reset / abort / broken pipe is read, or the head of the buffer forms a complete `COM_QUIT` packet, the connection's `CancellationToken` is cancelled through the generic disconnect callback: the protocol layer drops the whole query handling (the executing statement, the result stream, and writes suspended by backpressure are all cancelled), the remaining statements of a multi-statement request are not executed, the command loop no longer flushes or reads further commands, and the connection then exits and calls `close_session`, so the process list row disappears. Other data sent early in a pipeline (including incomplete packets) is not treated as a disconnect: it is buffered for the next command as usual, read-ahead stops for the current statement, and a disconnect can then be detected only through a write failure. When writing a result fails, query handling returns an error, likewise drops the current statement, does not execute the remaining statements, and ends the connection. If a client sends multiple statements without declaring `CLIENT_MULTI_STATEMENTS`, the whole request is rejected (1235 / 42000) and none of the statements is executed. A semicolon at the end of a single statement still counts as one statement. The session layer still returns Unsupported for an unsplit multi-statement string. When combined with transaction statements, each statement still commits independently, and `ROLLBACK` does not undo executed statements (#53 / §6.7). QUIT shares the same connection exit path as authentication failure, shutdown, and peer disconnect. The 9.7.4.1 CLI and mysqlclient linked against the client library of the same version both received AuthSwitch in the default group, after which the client reported 2059 and the server sent no final authentication packet. After the plugin directory is configured, the first login packet of both clients uses `mysql_native_password` and can connect. In the `authswitch` group, after a plugin directory or built-in plugin is provided and the client's first login packet is forced to `caching_sha2_password`, all 4 clients connected through AuthSwitch alone. For grouped evidence, see [M5 acceptance record §3](../test/m5-acceptance.md#3-s8-p5-认证分组).

## Known limitations of column-store scans

The items below affect only diagnostic information or pruning strength, not query results. Two things are distinguished here:

- **The pushdown contract from the query layer to DataFusion**: every filter condition that can be converted to a storage predicate is reported as `Inexact`, and one that cannot be converted is reported as `Unsupported`; in both cases, exact filtering is kept above the scan (storage design §9.6 S2). The storage layer never reports `Exact`.
- **The `pushdown` column of `StorageScanExec` in `EXPLAIN`**: the storage layer evaluates each converted predicate; it shows `Inexact` when bucket or file-level statistics are available, and `Unsupported` when no statistics are available. Seeing `Unsupported` in `EXPLAIN` is therefore normal and does not mean that the predicate is not filtered exactly.

| Item | Ferrolap behavior | Notes | Decision |
| --- | --- | --- | --- |
| `pushdown` attribution in `EXPLAIN` | "Has statistics" is judged per column: as long as some file has a min or max on that column (including only one side), comparison predicates on that column show `Inexact`, even if the query did not actually prune any file; bucket pruning is also attributed per column, and other equality predicates on the same column that did not take part in bucket selection also show `Inexact` | Affects only `EXPLAIN` diagnostics and does not change results; residual filters are kept | M4 Q6 conservative handling |
| One-sided pruning when one C5 bound is missing | **Supported since M4 Q7**: when the max of a column in a file is `None` (C5: the value after carry is not valid UTF-8), only the min is used for pruning, and likewise only the max when the min is missing; the missing side is treated as unbounded; a truncated string min is still used as the lower bound. After the executor has aligned FLOAT / DOUBLE in numeric order, file-level min/max pruning is enabled according to the conservative rules of storage r3.21 §8.6 (the one-sided rules also apply) | A one-sided bound can only exclude files; it cannot prove that the whole file satisfies the condition; results are unchanged | Architect M4 Q6b decision item 2 and the file-level floating-point pruning decision; see [storage design](../design/storage-layer.md) §8.6 for the rules |

## Execution plans (EXPLAIN)

The two items below affect only the diagnostic output of `EXPLAIN`, not query results, result column names, or column order.

| Item | Ferrolap behavior | Notes | Decision |
| --- | --- | --- | --- |
| `NljBuildExhaustionGuard` operator in the plan | Above the left child of a nested loop join (`NestedLoopJoinExec`, used by joins with non-equality conditions, correlated `EXISTS` / `NOT EXISTS`, and similar), the physical plan has an extra `NljBuildExhaustionGuard` layer, which only passes data through and does not change partitioning, ordering, or statistics | When memory is limited, the nested loop join in DataFusion 55.3.0 tries to spill, and this path may produce extra rows, missing rows, or a panic. This layer turns memory exhaustion in the left subtree into Ferrolap's resource exhausted error (MySQL error code 1105 / HY000, message `resource exhausted: query memory limit exceeded`), so that the query fails directly instead of returning wrong results. Inner joins also fail when memory is insufficient and no longer spill. `CROSS JOIN` uses the cross join operator and does not get this layer | #152; upstream [apache/datafusion#27583](https://github.com/apache/datafusion/pull/27583) |
| `__ferrolap_order_out` derived table in the plan | When `ORDER BY` references only output column names or ordinals, and an output column alias has the same name as an unqualified input column (such as `SELECT price AS old_price, 12 - price AS price FROM (…) ORDER BY price`), `EXPLAIN` shows the query wrapped in a derived table named `__ferrolap_order_out`, with the sort outside that layer | Sorting by output column is the expected SQL semantics; DataFusion 55.3.0 incorrectly sorts by the input column of the same name. This derived table layer is added only when needed; it does not appear for qualified columns, function expressions, `UNION`, and similar cases, and result column names and order match the original query | #152; upstream [apache/datafusion#27795](https://github.com/apache/datafusion/issues/27795) |

Memory exhaustion has only one user-visible message: whether it happens in a nested loop join, a hash join, or result set buffering, the error returned is `resource exhausted: query memory limit exceeded` (1105 / HY000). Internal reservation names and byte counts from the upstream message are no longer echoed.

## Identifiers

| Item | Ferrolap behavior | MySQL compatibility | Decision |
| --- | --- | --- | --- |
| Accent comparison of column names | Accent differences are kept; é and e are not equivalent | MySQL column name comparison is also accent-insensitive; é and e are equivalent | MVP §6.8 |

## Storage backends

| Item | Ferrolap behavior | Comparison / notes | Decision |
| --- | --- | --- | --- |
| Startup with `backend = "s3"` | A `[storage.s3]` configuration section is required (unknown keys are errors); credentials are read only from the `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` environment variables, and a missing value returns `InvalidArgument`. The endpoint accepts `http://` and `https://` (`https` has been accepted since M9-8A; status "Merged to main, not yet released"); a non-loopback address with plain `http://` requires `allow_http = true`, while `https://` is not restricted by `allow_http`. At startup, a create-only write is probed at `<prefix>/_ferrolap/probe/<uuidv7>`: the first PUT with `If-None-Match: *` must return HTTP 200, the second must return 412, and then the probe object is deleted; if this does not hold or a request fails, `Unsupported` is returned and no fallback mode is offered. Configuration parse errors report only the error description and the line and column position, without echoing the original line that caused the error. If any of the above fails, `ferrolapd` exits with a non-zero code (exit code 1) | Before M4-04, startup was rejected with `s3 backend unsupported in current phase`; **even earlier, it silently fell back to memory**, the process still started successfully, and objects existed only in memory | Architect M4 Q7 decision item 3; storage design r3.24 §4.2 / §4.4 |
| Unknown `backend` value | Configuration parsing fails with `InvalidArgument`, and the process exits with a non-zero code without falling back to memory | — | Same as above |
| `storage.backend` omitted | The omitted value, `Config::default()`, and `Engine::open()` all use memory. `ferrolapd` emits a WARN that data is lost when the process exits only when it is started with a configuration file and `storage.backend` is omitted. Without a configuration file, it only prints the version and does not emit this WARN | Production configurations explicitly choose local or s3 | Decided. If the omitted value is changed to local in the future, a separate PR that changes both documentation and code is required |
