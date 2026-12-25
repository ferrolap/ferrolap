---
title: Compatibility and Known Limitations
lang: en
source: compatibility.md
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Compatibility and Known Limitations

> The capabilities described in this document have the status "Merged to main, not yet released", unless stated otherwise. This is a draft and does not mean that any milestone has been signed off.

This document summarizes the compatibility scope on main: the clients and versions supported by existing test records, ports and client configuration, and unsupported features with alternatives. For more detailed semantic differences, see [Compatibility Differences](./compatibility-differences.en.md).

## 1. Protocol and ports

| Item | Current behavior |
| --- | --- |
| Wire protocol | Only the MySQL protocol is provided. Other wire protocols are not provided; if a reserved configuration for another protocol is enabled, `ferrolapd` refuses to start |
| MySQL protocol port | `mysql.port`, default **9030** |
| HTTP port | `http.port`, default **8030** (health check, metrics, Stream Load, and so on) |
| Listen address | `server.listen_host`, default `127.0.0.1`, shared by both ports |
| Server version string | `mysql.server_version`, default `8.0.33-ferrolap` |
| Authentication plugin | The handshake declares `mysql_native_password`; when a client uses another plugin, the server initiates an AuthSwitch |
| TLS | **Not provided.** Clients must disable TLS |
| Users | Taken from `[[auth.users]]` in the configuration file. There are no user or privilege statements such as `CREATE USER` / `GRANT` |

## 2. Client matrix

The table lists only clients and versions that have test or probe records in the repository. **A client or version without a record is not claimed to be verified**, and this does not mean it cannot be used. All records are local probe records; where a record itself says it is "not an acceptance conclusion", this document keeps that boundary.

| Client | Version in records | Recorded result | Connection requirements | Records |
| --- | --- | --- | --- | --- |
| `mysql` command-line client | 8.4.13.1 | Can connect and run `SELECT 1` | `--protocol=TCP`, `--ssl-mode=DISABLED` | [Connecting to Ferrolap](../user-guide/connect.en.md); [M5 验收记录](../test/m5-acceptance.md) §2 |
| `mysql` command-line client | 9.7.4.1 | With default settings, the client reports 2059 after receiving AuthSwitch and cannot connect. It can connect once a `mysql_native_password` plugin directory is provided; on top of that, when the first login packet is forced to `caching_sha2_password`, it can also connect through AuthSwitch alone | Add `--plugin-dir=<directory containing mysql_native_password.so>`, and disable TLS | [M5 验收记录](../test/m5-acceptance.md) §1 (M5-03), §3; [Connecting to Ferrolap](../user-guide/connect.en.md) |
| Connector/J | 8.4.0, 9.7.0 | Text protocol probes passed; the BI probe statement replay ran 9 statements successfully on each version; prepared statement lifecycle cases with `useServerPrepStmts=true` were 4 passed / 0 failed on each version; the prepared statement type matrix retest and gap test raised no errors | `sslMode=DISABLED`; the tested connection string also included `readOnlyPropagatesToServer=false` | [Connecting to Ferrolap](../user-guide/connect.en.md); `tests/clients/bi_probe_replay_rerun/RESULTS.zh.md`; `tests/clients/jdbc_prepared_probe_rerun/RESULTS.zh.md`; `tests/clients/prepared_type_probe_impl_retest/`, `tests/clients/prepared_type_probe_gaps/` |
| Connector/J | 26.10.0 | Non-gating comparison version; the recorded scope is text protocol probes, and it does not replace 9.7.0 | `sslMode=DISABLED` | [Connecting to Ferrolap](../user-guide/connect.en.md); [M5 验收记录](../test/m5-acceptance.md) §2 |
| Connector/J | 8.2.0 | Appears in records only as the driver used by the DBeaver GUI smoke test; there is no separate probe record | — | `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md` |
| PyMySQL | 1.2.4 | Can connect, and the character set initialization probe passed; connection through the AuthSwitch path is recorded | `ssl_disabled=True` | [Connecting to Ferrolap](../user-guide/connect.en.md); [M5 验收记录](../test/m5-acceptance.md) §2, §3 |
| mysqlclient | 2.3.2, linked against the 8.4.13.1 client library | Connection probe passed | `ssl_mode="DISABLED"` | [Connecting to Ferrolap](../user-guide/connect.en.md); [M5 验收记录](../test/m5-acceptance.md) §2 |
| mysqlclient | 2.3.2, linked against the 9.7.4.1 client library | Same as the 9.7.4.1 command-line client: reports 2059 with default settings; can connect after `LIBMYSQL_PLUGIN_DIR` points to the plugin directory | `LIBMYSQL_PLUGIN_DIR=<plugin directory>`, `ssl_mode="DISABLED"` | [M5 验收记录](../test/m5-acceptance.md) §3; [Connecting to Ferrolap](../user-guide/connect.en.md) |
| Go `go-sql-driver/mysql` | v1.9.2, default configuration (`interpolateParams=true` not set) | Server-side prepared statement cases: 7 passed / 0 failed; parameter binding and result decoding raised no errors in the type matrix retest and gap test | — | `tests/clients/go_prepared_probe/RESULTS.zh.md`; `tests/clients/prepared_type_probe_impl_retest/`; [M7 验收记录](../test/m7-acceptance.md) §3 |
| DBeaver Community | 26.3.0, driver Connector/J 8.2.0 | In the latest GUI manual smoke test, connecting, browsing databases and tables, viewing columns, and running a query all succeeded. The connection initialization log still records failures to read `information_schema.KEYWORDS` and plugin information, which did not prevent these four steps | — | `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md`; [M7 验收记录](../test/m7-acceptance.md) §3 |

The BI probe statement replay was executed through Connector/J `Statement`, not sent by DBeaver itself.

### Clients and usage not recorded as verified

- Clients and versions not listed above, including 9.x versions of the `mysql` command-line client other than 9.7.4.1, and PyMySQL versions other than 1.2.4.
- Connections with TLS enabled.
- The text interpolation path of the Go driver with `interpolateParams=true`.
- Server-side prepared statements for statements other than `SELECT`, `COM_STMT_SEND_LONG_DATA`, and cursors.
- Server-side prepared statements with Connector/J 26.10.0.

## 3. Client configuration notes

- **Disable TLS.** TLS is not provided for MySQL protocol connections. Use `--ssl-mode=DISABLED` with the `mysql` command-line client, `sslMode=DISABLED` with Connector/J, `ssl_disabled=True` with PyMySQL, and `ssl_mode="DISABLED"` with mysqlclient.
- **Use TCP.** Adding `--protocol=TCP` to the `mysql` command-line client is recommended, to avoid a local socket.
- **9.x command-line clients and mysqlclient linked against a 9.x client library** must be able to load the `mysql_native_password` plugin; see the table above.
- **Port.** Connect to `127.0.0.1:9030` by default. If the server changes `mysql.port`, use the same port on the client.
- **Password.** The `root` account in the sample configuration has an empty password. Accounts with empty passwords are allowed only with loopback listening; see [单机部署](../ops/deployment.md) (Chinese only).

## 4. Server-side prepared statements

- `COM_STMT_PREPARE`, `COM_STMT_EXECUTE`, and `COM_STMT_CLOSE` are implemented. `COM_STMT_PREPARE` currently accepts only `SELECT`; other statement types return 1235 / 42000. `EXECUTE` returns results as binary rows.
- `COM_STMT_RESET` and `COM_STMT_SEND_LONG_DATA` return 1047 / 08S01, and the connection can still be used afterwards. `COM_STMT_EXECUTE` also returns 1047 / 08S01 when the statement ID is unknown or already closed.
- `COM_CHANGE_USER` and `COM_RESET_CONNECTION` return 1047 / 08S01.
- For parameter type limitations, see [Server-side prepared statements](../user-guide/connect.en.md#server-side-prepared-statements) in Connecting to Ferrolap.

## 5. Merged capabilities

The following capabilities have the status "Merged to main, not yet released":

| Capability | Current behavior | Details |
| --- | --- | --- |
| Primary Key / Unique Key row-store tables (#198, #200) | Can be created, written, and queried; `INSERT` of a duplicate key returns 1062 / 23000 | Section 3.3 of the [DDL Reference](./sql/ddl.en.md), section 5 of the [DML Reference](./sql/dml.en.md) |
| Primary-key `UPDATE`, `DELETE` (#198, #280) | On Primary Key / Unique Key row-store tables, updates or deletes rows located by a complete primary-key equality predicate; `DELETE` can also use `IN` on a single-column primary key, while `UPDATE` currently supports a single equality key. Supports literals for all column types (#280) | Section 7 of the [DML Reference](./sql/dml.en.md) |
| `REPLACE INTO` (#248, #280) | True primary-key UPSERT; only `VALUES` is supported; supports literals for all column types (#280) | Section 6 of the [DML Reference](./sql/dml.en.md) |
| JSON / NDJSON in `FILES()` (#233) | `format='json'` or `format='ndjson'` | Section 4 of the [DML Reference](./sql/dml.en.md) |
| `skip_header`, `enclose`, `escape` for CSV in `FILES()` (#246) | Can be used with `format='csv'` | Section 4 of the [DML Reference](./sql/dml.en.md) |
| External Catalog (#279, #293) | `CREATE EXTERNAL CATALOG` / `DROP EXTERNAL CATALOG`, `SHOW EXTERNAL CATALOGS`, read-only queries of external tables, time travel, metadata tables (including `$partitions` and `DESC` on metadata tables), REST `/v1/config` prefix discovery, `decimal` / `fixed` mapping, and decimal notation for `decimal` partition values | Section 9 of the [DDL Reference](./sql/ddl.en.md) |
| `information_schema.views` (#241) | One row per user view, ordered by (`TABLE_SCHEMA`, `TABLE_NAME`); `information_schema.tables` lists user views with `TABLE_TYPE = 'VIEW'` | Section 6 of the [DDL Reference](./sql/ddl.en.md) |
| `INSERT INTO ... WITH LABEL` and `SHOW LOAD` (#290) | Idempotent writes deduplicated per database and load transaction inspection | Section 8.4 of the [DML Reference](./sql/dml.en.md) |
| Secret management and `FILES()` S3 reads (#289) | `CREATE / DROP / SHOW SECRETS` (AES-GCM envelope encryption) and `FILES()` reading `s3://` objects via `credential`; Routine Load Kafka credentials are not yet wired to Secret | Section 11 of the [DDL Reference](./sql/ddl.en.md); [Reading Files with FILES()](../user-guide/files-table-function.en.md) |
| Kafka Routine Load (#288) | Default builds omit the Kafka backend (`CREATE ROUTINE LOAD` returns 1235 / 42000); enabling `ferrolap-load/kafka` links `rdkafka 0.39.0` and bundled `librdkafka` (plaintext only) | Section 12 of the [DDL Reference](./sql/ddl.en.md); [Loading Data](../user-guide/data-loading.en.md) |

## 6. Unsupported features and alternatives

Unsupported statements usually return 1235 / 42000, and the error message names the planned phase or says that it is not planned.

| Unsupported feature | Current behavior | Alternative |
| --- | --- | --- |
| TLS | Not provided | Disable TLS on the client, and use the service only on trusted networks; see [单机部署](../ops/deployment.md) (Chinese only) |
| User and privilege statements (`CREATE USER`, `GRANT`, and so on), role-based access control | Returns 1235 | Configure accounts in `[[auth.users]]` in the configuration file |
| `UPDATE`, `DELETE` on a Duplicate table, and `UPDATE`, `DELETE` that do not locate rows by a complete primary-key predicate | Returns 1235 | Use primary-key `UPDATE` or `DELETE` on a Primary Key / Unique Key row-store table; see section 7 of the [DML Reference](./sql/dml.en.md) |
| `INSERT OVERWRITE` | Returns 1235 | Run `TRUNCATE TABLE` first, then `INSERT` or load |
| `LOAD DATA LOCAL INFILE` | Parse failure | Use [Stream Load](../user-guide/stream-load.en.md) or [`INSERT ... SELECT ... FROM FILES()`](../user-guide/files-table-function.en.md) |
| Wildcards and non-`s3://` URL schemes in `FILES()` | Fails | Read one local file or one `s3://` object per call (CSV, Parquet, JSON, or NDJSON; #289) |
| Stream Load two-phase commit (status: "Deferred", #110) | The `two_phase_commit: true` header returns unsupported | Use the normal single commit |
| `PARTITION BY`, `TRUNCATE ... PARTITION` | Returns 1235 | Create tables without partitions |
| `AGGREGATE KEY` | Returns 1235 | Use a Duplicate table and aggregate with `GROUP BY` at query time |
| `PRIMARY KEY` / `UNIQUE KEY` tables with an explicit `PROPERTIES ("orientation"="column")` | Can be created; writes and queries return 1235 | Use the default `row`; see section 3.3 of the [DDL Reference](./sql/ddl.en.md) |
| Partial-column `UPDATE` (status: "Pending decision", W-5) | Returns 1235 when `SET` does not list every non-primary-key column | List every non-primary-key column in `SET` |
| `PROPERTIES ("orientation"="row")` on a Duplicate table, and `PROPERTIES ("orientation"="hybrid")` | Can be created; reads and writes return 1235 | Use the default `column` for Duplicate tables |
| Secondary `UNIQUE` constraints, multiple key clauses on one table | Returns 1235 | — |
| `CREATE INDEX`, `CREATE UNIQUE INDEX` | Returns 1235 | Specify a sort key with `DUPLICATE KEY` to help pruning |
| `ALTER TABLE` operations other than `ADD` / `DROP COLUMN` (such as rename or type change) | Returns 1235 | Create a new table and load the data again |
| Materialized views, Dynamic Table | Returns 1235 | Use regular views or aggregate at query time |
| `LARGEINT`, unsigned integer columns, `ARRAY` / `MAP` / `STRUCT` | Table creation fails with an unsupported type error (1210) | For large integers, `BIGINT` or `DECIMAL(38, s)` (**suggested**, **pending confirmation**) |
| Multi-statement transactions | `BEGIN` / `COMMIT` / `ROLLBACK` are accepted, but each statement commits independently, and `ROLLBACK` does not undo writes that have been executed | Do not rely on rollback |
| Wire protocols other than the MySQL protocol, Arrow Flight SQL | Not provided | Use a MySQL protocol client |

## 7. Known semantic differences

The following are differences that users encounter more often. For the full list, see [Compatibility Differences](./compatibility-differences.en.md).

| Item | Current behavior |
| --- | --- |
| Transaction statements | Each statement commits independently; writes that were executed remain visible after a rollback |
| FLOAT / DOUBLE text display | Uses the shortest decimal representation |
| `SELECT @@max_allowed_packet` | Always returns 67108864 |
| `SHOW WARNINGS` | Returns three columns, `Level`, `Code`, and `Message`. For example, after a `SET` of an unknown system variable succeeds, `SHOW WARNINGS` returns one row: `Warning`, `1193`, `Unknown system variable '...'` |
| `STRING` and similar types as sort keys | Cannot be used in `DUPLICATE KEY`; see [Creating Tables and Table Models](../user-guide/tables.en.md) |

## Related references

- [Compatibility Differences](./compatibility-differences.en.md)
- [Connecting to Ferrolap](../user-guide/connect.en.md)
- [Creating Tables and Table Models](../user-guide/tables.en.md)
- [单机部署](../ops/deployment.md) (Chinese only)
- [术语表](../glossary.md)
