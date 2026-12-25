---
title: Connecting to Ferrolap
lang: en
source: connect.md
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# Connecting to Ferrolap

> This document describes behavior that is merged on `main` and not yet released. The software has not been released. This is a draft and does not mean that any milestone has been signed off.

Local probes in this document use the TCP loopback address `127.0.0.1` with TLS disabled. Connect with the port, username, and password configured on the server. In the handshake, Ferrolap declares the default authentication plugin `mysql_native_password`.

## Command-line client and mysqlclient

CLI 8.4.13.1 was measured with `--protocol=TCP` and `--ssl-mode=DISABLED`, and can run `SELECT 1` to verify the connection.

```bash
mysql --protocol=TCP --host=127.0.0.1 --port="$FERROLAP_PORT" \
  --user="$FERROLAP_USER" --password --ssl-mode=DISABLED -e 'SELECT 1'
```

CLI 9.7.4.1 and mysqlclient 2.3.2 linked against 9.7.4.1 report 2059 after receiving `AuthSwitch(mysql_native_password)` under default settings, and the server does not send a final authentication packet (the plugin was not installed in the compile-time plugin directory). After providing the `mysql_native_password` plugin, the following configurations were measured successfully on this machine.

| Client | Measured working configuration |
| --- | --- |
| CLI 9.7.4.1 | Add `--plugin-dir=/path/lib/plugin` to the command above, pointing at the directory that contains `mysql_native_password.so`. Specifying that directory together with `--default-auth=mysql_native_password` was also measured successfully; in that case the client's first login packet is already `mysql_native_password`. If that directory is specified together with `--default-auth=caching_sha2_password`, the client's first login packet is `caching_sha2_password`, and the same connection completes `AuthSwitchRequest(mysql_native_password)` and then authentication OK in order. |
| mysqlclient 2.3.2, linked against 9.7.4.1 | Set `LIBMYSQL_PLUGIN_DIR=/path/lib/plugin` before starting Python, and use `ssl_mode="DISABLED"` in the connection parameters; the client's first login packet is then already `mysql_native_password`. If the connection parameter `auth_plugin="caching_sha2_password"` is also set, the same AuthSwitch path is used and was measured successfully. |
| Connector/J 9.7.0 | The driver bundles `mysql_native_password`. Add `defaultAuthenticationPlugin=caching_sha2_password` to the connection URL to take the AuthSwitch path; this was measured successfully. |
| PyMySQL 1.2.4 | The driver bundles `mysql_native_password`. A local probe forced the client's first login packet to `caching_sha2_password` through the library's `_DEFAULT_AUTH_PLUGIN` test hook (without that hook this path cannot be taken), with `ssl_disabled=True`. |

When only the plugin directory is set and `caching_sha2_password` is not forced, the client's first login packet already declares `mysql_native_password`, and the correct password can connect. The `authswitch` group forces the client's first login packet to `caching_sha2_password` when a plugin directory or a built-in plugin is available; all four clients connect through AuthSwitch alone: CLI 9.7.4.1, mysqlclient 2.3.2 (linked against 9.7.4.1), Connector/J 9.7.0, and PyMySQL 1.2.4. Wrong passwords and unknown users both receive server error 1045 / 28000. Other 9.x versions and install packages were not measured. mysqlclient 2.3.2 linked against 8.4.13.1 also passed the local connection probe with `ssl_mode="DISABLED"`. Grouped evidence is in [M5 验收记录](../test/m5-acceptance.md#3-s8-p5-认证分组) (Chinese only). [#122](https://github.com/ferrolap/ferrolap/issues/122), [#140](https://github.com/ferrolap/ferrolap/pull/140)

## Connector/J

8.4.0, 9.7.0, and 26.10.0 completed local probes with the following connection parameters. Replace `PORT` and `DATABASE` with the actual port and database name.

```text
jdbc:mysql://127.0.0.1:PORT/DATABASE?sslMode=DISABLED&readOnlyPropagatesToServer=false
```

The measured setup kept `readOnlyPropagatesToServer=false`, because reading `@@session.transaction_read_only` returned 1105 in an earlier capture round (that capture was not committed to the repository; the final round avoided that query and did not reproduce the error). The default connection capture did not show a literal `SET NAMES`; an explicit replay of that statement passed. 26.10.0 is a comparison version; the measured scope of that round was the text protocol. [issue #120](https://github.com/ferrolap/ferrolap/issues/120)

## PyMySQL and autocommit

PyMySQL 1.2.4 can connect with `ssl_disabled=True`, and the character-set initialization probe passed. Both the greeting packet and the authentication OK packet carry `SERVER_STATUS_AUTOCOMMIT`. In measurements before #125, those status bits were `0x0000`, so the driver treated the server as having disabled autocommit and did not send the initializing `SET AUTOCOMMIT = 0`, while `SELECT @@autocommit` still returned 1; that conclusion depended on the then-current `0x0000` and no longer holds after the status-bit fix. To confirm the session variable, run `SELECT @@autocommit`. Transaction-statement behavior is in the table below. [issue #120](https://github.com/ferrolap/ferrolap/issues/120)

Other PyMySQL versions and connections with TLS enabled were not measured in that round. Server-side prepared statements are described under “Server-side prepared statements” below. Test versions and results are in [M5 验收记录](../test/m5-acceptance.md) (Chinese only).

## Known differences

| Item | Current behavior | Records |
| --- | --- | --- |
| `SELECT @@max_allowed_packet` | An exact-match query is intercepted by the protocol layer and always returns 67108864. Measured Connector/J batch variable queries also returned 67108864; batch queries take the session-variable read path. | [Compatibility Differences](../reference/compatibility-differences.en.md) |
| FLOAT / DOUBLE text display | Uses the shortest decimal representation; for example, `2.0` is printed as `2`. | [#50](https://github.com/ferrolap/ferrolap/pull/50) |
| Transaction statements | Accepts `BEGIN`, `COMMIT`, and `ROLLBACK`. Each statement commits independently; writes that were executed remain visible after a rollback. | [#53](https://github.com/ferrolap/ferrolap/pull/53) |
| `SHOW WARNINGS` | Implemented in the current code. A MySQL-style `SET` of an unknown system variable still succeeds, and the OK packet reports warning count 1; the following `SHOW WARNINGS` returns three columns, `Level`, `Code`, and `Message`—for example one row `Warning`, `1193`, `Unknown system variable 'unknown_setting'`. `SHOW WARNINGS` itself does not clear the diagnostics area, so it can be repeated with the same result; afterwards, another statement that is successfully parsed and handed to the session (whether it succeeds or fails) clears the diagnostics area first and then records that statement's own warnings. Protocol tests cover a following successful statement that has no warnings. When parsing fails, or when one request contains multiple statements and is rejected, the diagnostics area is not cleared. During M5 acceptance this statement still returned 1235 / 42000. | [M7 record item PQ-M7-01](../../tests/clients/probe_queries.md); local protocol test `bi_protocol.rs`; BI replay `tests/clients/bi_probe_replay_rerun/RESULTS.zh.md` |
| `@@session.transaction_read_only`, `@@transaction_read_only` | Queries return the integer 0 or 1, default 0. `SET SESSION` changes only the current session value and does not enable read-only transactions. | [#120](https://github.com/ferrolap/ferrolap/issues/120) |

## Server-side prepared statements

The current code wires the MySQL protocol commands `COM_STMT_PREPARE`, `COM_STMT_EXECUTE`, and `COM_STMT_CLOSE`:

- `COM_STMT_PREPARE` currently accepts only `SELECT`. On success it returns the statement ID, the parameter count, and result-column descriptions; in-repo protocol tests check that the result columns from PREPARE match the column definitions of the EXECUTE result set. Parameter-column descriptions are still written uniformly as `VAR_STRING`. Other statement types return 1235 / 42000.
- `COM_STMT_EXECUTE` runs with bound parameters and returns query results as binary result rows.
- `COM_STMT_CLOSE` removes the statement from the current session and, per protocol, returns no response. Executing the same statement ID after CLOSE is handled as an unknown statement ID.
- Prepared statements are stored only in the current session; other sessions cannot see them.

Still unsupported:

- `COM_STMT_RESET` and `COM_STMT_SEND_LONG_DATA` return 1047 / 08S01 (`Unknown command`); the connection can still be used afterwards.
- When the statement ID was never successfully PREPARE'd on this connection, or has already been CLOSE'd, `COM_STMT_EXECUTE` returns 1047 / 08S01; the connection can still be used afterwards.
- Parameter types: the protocol layer accepts NULL, integers, UTF-8 strings, DOUBLE / FLOAT, DATE, DATETIME / TIMESTAMP, and binary values (including non-UTF-8 bytes for binary columns). A native TIME parameter returns 1235 / 42000. An unsigned integer outside the signed 64-bit range returns 1235 / 42000. Binary bytes that are not valid UTF-8 return 1235 / 42000 when the expected column type is a character type. A mismatched parameter count returns 1210 / HY000.

Coverage includes in-repo protocol and session-layer tests (test drivers and raw protocol packets), and later client-matrix probe records:

- Go `go-sql-driver/mysql` v1.9.2 under the default configuration (`interpolateParams=true` not set): `tests/clients/go_prepared_probe/RESULTS.zh.md` recorded 7 passed / 0 failed; type-matrix retests and gap tests raised no errors. See also [M7 验收记录](../test/m7-acceptance.md) (Chinese only) §3 (M7-01).
- Connector/J 8.4.0 and 9.7.0 with `useServerPrepStmts=true`: `tests/clients/jdbc_prepared_probe/RESULTS.zh.md` and the rerun `tests/clients/jdbc_prepared_probe_rerun/RESULTS.zh.md` each recorded 4 passed / 0 failed per version; type-matrix retests and gap tests raised no errors. See [M7 验收记录](../test/m7-acceptance.md) (Chinese only) §4 (M7-02).
- Those probe records themselves often say they are not an acceptance conclusion and do not mark M7 as signed off. This document keeps that boundary and does not treat M7 or M8 as passed.

## `information_schema`

The current code provides eight virtual tables—`information_schema.schemata`, `information_schema.tables`, `information_schema.columns`, `information_schema.views`, and the key/constraint catalogs `information_schema.statistics`, `information_schema.key_column_usage`, `information_schema.table_constraints`, and `information_schema.referential_constraints`. Their contents are generated dynamically from the catalog at query time, so the next statement after a DDL change already sees the update. `information_schema.views` is merged on `main` and not yet released (#241).

- `SHOW DATABASES` includes `information_schema`, and `USE information_schema` works. When the current database is `information_schema`, `SHOW TABLES` lists `columns`, `key_column_usage`, `referential_constraints`, `schemata`, `statistics`, `table_constraints`, `tables`, and `views`; unqualified queries can also reach these virtual tables.
- In `information_schema.tables`, these virtual tables themselves have `TABLE_TYPE` `VIEW`.
- The database name `information_schema` and the eight virtual view names above match case-insensitively in ASCII; backtick quoting is the same. `USE Information_Schema`, `INFORMATION_SCHEMA.TABLES`, `information_schema.COLUMNS`, and `INFORMATION_SCHEMA.STATISTICS` all reach the corresponding virtual objects. Results and `SHOW DATABASES` / `SHOW TABLES` still print the lowercase canonical names. User database names and user table names remain case-sensitive.
- `SHOW [FULL] COLUMNS`, `DESC`, and `DESCRIBE` can describe these virtual tables, either as `information_schema.<view>` or, when the current database is `information_schema`, as the view name alone. The reported column names, types, and nullability match the corresponding rows in `information_schema.columns` for that virtual table; virtual-table columns have no keys or comments.
- Other `information_schema` views (for example `ROUTINES`, `PARAMETERS`) are not available; querying or describing them returns 1146 / 42S02.

DBeaver Community 26.3.0 (driver Connector/J 8.2.0) has a GUI manual smoke record for connecting, browsing databases and tables, viewing columns, and running a query: `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md`. In that latest rerun all four steps succeeded; the connection-initialization log still recorded failures to read `information_schema.KEYWORDS` and plugin information, which did not block those four steps. BI probe statement replay through Connector/J (not sent by DBeaver itself) is in `tests/clients/bi_probe_replay_rerun/RESULTS.zh.md`. See [M7 验收记录](../test/m7-acceptance.md) (Chinese only) §3 (M7-01). Those records do not mark M7 as signed off.

The current code also supports `ALTER TABLE ADD [COLUMN]`, `ADD [COLUMN] IF NOT EXISTS`, `DROP [COLUMN]`, and `DROP [COLUMN] IF EXISTS`, as well as `FIRST` / `AFTER`, as metadata-only changes. `DEFAULT`, `NOT NULL` on a new column, rename, and type change still return unsupported (1235 / 42000). Partition and index forms of `ALTER TABLE` are currently not recognized as unsupported statements and fail under other rules instead: `ALTER TABLE t ADD PARTITION p1 VALUES LESS THAN (10)` is treated as `ADD COLUMN` and returns 1210 / HY000 with the message `column 'PARTITION' has unsupported or invalid type p1`; `ALTER TABLE t ADD INDEX idx (a)` is likewise treated as `ADD COLUMN` and returns 1210 / HY000 with the message `column 'INDEX' has unsupported or invalid type idx(a)`; `ALTER TABLE t DROP PARTITION p1` returns 1064 / 42000 (syntax error).

## Related references

- [Quick Start](./quick-start.en.md)
- [Creating Tables and Table Models](./tables.en.md)
- [Compatibility and Known Limitations](../reference/compatibility.en.md)
- [DDL Reference](../reference/sql/ddl.en.md)
- [DML Reference](../reference/sql/dml.en.md)
- [Data Types Reference](../reference/sql/types.en.md)
- [MySQL-Compatible Functions](../reference/sql/functions.en.md)
- [HTTP API Reference](../reference/api/http.en.md)
- [Compatibility Differences](../reference/compatibility-differences.en.md)
- [单机部署](../ops/deployment.md) (Chinese only)
- [M5 验收记录](../test/m5-acceptance.md) (Chinese only)
- [M7 验收记录](../test/m7-acceptance.md) (Chinese only)
