---
title: Quick Start
lang: en
source: quick-start.md
status: draft
owner: 技术文档工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# Quick Start

> This document is for phase 0. The software has not been released. It applies to milestone M8 and describes only behavior that exists in the current code.

This guide walks you through building Ferrolap from source, starting a single `ferrolapd` process, connecting with the `mysql` client, then creating a Duplicate table, loading a small amount of data, and running queries.

## What you will do

- Build `ferrolapd` from source.
- Start `ferrolapd` with the sample configuration shipped in the repository.
- Connect with the `mysql` client to `127.0.0.1:9030`.
- Create a database and a table, load data with `INSERT` and Stream Load, and run queries.
- Restart the process and confirm that the data can still be queried.

## Prerequisites

- A Linux machine and permission to read this repository.
- A Rust toolchain. The version is pinned by `rust-toolchain.toml` in the repository root (Rust 1.100.0); if `rustup` is installed, it uses that version automatically.
- The `mysql` command-line client and `curl`.
- The software has not been released, and there are no downloadable packages or prebuilt binaries yet, so this guide builds from source.

> **Security note:** Phase 0 does not provide TLS. The `root` account in the sample configuration has no password, and `ferrolapd` listens only on the loopback address `127.0.0.1` by default. Do not expose the service to untrusted networks. See [单机部署](../ops/deployment.md) (Chinese only).

## 1. Build

Run this in the repository root:

```bash
cargo build --release --bin ferrolapd
```

The binary is `target/release/ferrolapd`. Check its version:

```bash
target/release/ferrolapd --version
```

```text
ferrolapd 0.1.0
```

## 2. Start ferrolapd

`ferrolapd` starts the service only when a configuration file is given with `--config`. Without `--config`, it prints its version and exits without listening on any port.

Still in the repository root, run:

```bash
target/release/ferrolapd --config conf/ferrolap.toml
```

On a successful start, the terminal prints:

```text
http listening 127.0.0.1:8030
ferrolapd 0.1.0
config ok (mysql); listen 127.0.0.1
mysql listening 127.0.0.1:9030
ferrolapd ready
```

- `9030` is the MySQL protocol port, and `8030` is the HTTP port.
- The sample configuration `conf/ferrolap.toml` explicitly sets `backend = "local"`, so data is written to the local data directory. The data directory is set by `storage.data_dir` and defaults to `./data`; a relative path is resolved against the working directory from which `ferrolapd` is started.
- **If the configuration omits `storage.backend`, the in-memory backend is used by default**: data lives only in memory and is lost when the process exits. In that case standard error shows `WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失`. Keep `backend = "local"` if you need the data to remain queryable after a restart.

From another terminal, you can confirm that the service is ready with the health check:

```bash
curl -i http://127.0.0.1:8030/api/health
```

When ready, it returns HTTP 200 with a body like:

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

## 3. Connect

In another terminal, run:

```bash
mysql -h127.0.0.1 -P9030 -uroot
```

Phase 0 does not provide TLS. If your client tries TLS by default and the connection fails, disable TLS and force TCP:

```bash
mysql --protocol=TCP -h127.0.0.1 -P9030 -uroot --ssl-mode=DISABLED
```

Some 9.x versions of the `mysql` client also need the `mysql_native_password` authentication plugin to be available. See [连接 Ferrolap](./connect.md) (Chinese only).

After connecting, list the existing databases:

```sql
SHOW DATABASES;
```

```text
+--------------------+
| Database           |
+--------------------+
| information_schema |
+--------------------+
```

## 4. Create a database and a table

A new connection has no database selected, so create and select one before creating a table:

```sql
CREATE DATABASE demo;
USE demo;
```

Create a Duplicate table:

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id);
```

`DUPLICATE KEY (id)` is written explicitly here. When `DUPLICATE KEY` is omitted, the first few columns in definition order become the default sort key. If any of them has a type that cannot be used as a sort key, such as `DECIMAL`, `FLOAT`, `DOUBLE`, `STRING`, or `JSON`, `CREATE TABLE` fails. For example, omitting `DUPLICATE KEY (id)` from the table above fails with `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`.

Show the table definition:

```sql
SHOW CREATE TABLE orders;
```

```text
CREATE TABLE `orders` (
  `id` BIGINT,
  `name` VARCHAR(64),
  `amount` DECIMAL(18,2)
)
DUPLICATE KEY (`id`)
DISTRIBUTED BY RANDOM BUCKETS 8
PROPERTIES ("orientation"="column")
```

The default `BUCKETS` value depends on the number of CPU cores on the machine, so the number you see may differ.

## 5. Load data

### 5.1 Write with INSERT

```sql
INSERT INTO orders VALUES
  (1001, 'widget', 12.50),
  (1002, 'gadget', 3.00),
  (1003, 'widget', 7.25);
```

### 5.2 Load a CSV file with Stream Load

In a shell, create a tab-separated CSV file without a header:

```bash
printf '1004\tgizmo\t5.50\n1005\twidget\t1.25\n' > orders.tsv
```

Load it through the HTTP port 8030. The `root` account in the sample configuration has an empty password, so nothing follows `-u root:`:

```bash
curl --location-trusted -u root: -X PUT \
  -H "Expect: 100-continue" \
  -H "label: orders_qs_001" \
  -T orders.tsv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

On success, the response is JSON with `Status` set to `Success`:

```json
{"TxnId":2,"Label":"orders_qs_001","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":33,"LoadTimeMs":5,"TwoPhaseCommit":"false"}
```

`TxnId` and `LoadTimeMs` vary between runs. The default CSV column separator is a tab; for a comma-separated file, add the header `column_separator: ,`. A `label` is an idempotency key that is unique within a database. If the same `label` is used again, `Status` is `Label Already Exists` and the data is not written again. See [用 Stream Load 导入数据](./stream-load.md) (Chinese only).

You can also read a local file with the `FILES()` table function, but `storage.files_allowed_dirs` must be set in the configuration first. See [用 FILES() 从表函数导入](./files-table-function.md) (Chinese only).

## 6. Query

```sql
SELECT * FROM orders ORDER BY id;
```

```text
+------+--------+--------+
| id   | name   | amount |
+------+--------+--------+
| 1001 | widget |  12.50 |
| 1002 | gadget |   3.00 |
| 1003 | widget |   7.25 |
| 1004 | gizmo  |   5.50 |
| 1005 | widget |   1.25 |
+------+--------+--------+
```

Aggregate by `name`:

```sql
SELECT name, COUNT(*) AS cnt, SUM(amount) AS total
FROM orders
GROUP BY name
ORDER BY name;
```

```text
+--------+------+-------+
| name   | cnt  | total |
+--------+------+-------+
| gadget |    1 |  3.00 |
| gizmo  |    1 |  5.50 |
| widget |    3 | 21.00 |
+--------+------+-------+
```

## 7. Stop and restart

Press Ctrl+C in the terminal running `ferrolapd`, or send SIGTERM to the process.

Because the sample configuration uses `backend = "local"`, the data is kept across a restart. Start it again from the repository root:

```bash
target/release/ferrolapd --config conf/ferrolap.toml
```

Connect again and query:

```sql
USE demo;
SELECT COUNT(*) FROM orders;
```

```text
+----------+
| COUNT(*) |
+----------+
|        5 |
+----------+
```

With the in-memory backend, which is used when `storage.backend` is omitted, the table metadata is still present after a restart, but querying or writing the table fails with an error like `internal: table is unavailable: object missing at ...`.

## FAQ

- **Startup fails with a data directory conflict:** Only one `ferrolapd` process can open a given `data_dir` at a time. Stop the process that is already running.
- **Creating a table fails with `no database selected`:** Run `CREATE DATABASE` and `USE` first.
- **A port is already in use:** Change `mysql.port` or `http.port` in the configuration file, and use the same port when connecting.

## Related references

- [单机部署](../ops/deployment.md) (Chinese only)
- [连接 Ferrolap](./connect.md) (Chinese only)
- [导入数据](./data-loading.md) (Chinese only)
- [用 Stream Load 导入数据](./stream-load.md) (Chinese only)
- [用 FILES() 从表函数导入](./files-table-function.md) (Chinese only)
- [术语表](../glossary.md)
