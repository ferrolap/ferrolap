---
title: DDL Reference
lang: en
source: ddl.md
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# DDL Reference

> The capabilities described in this document have the status "Merged to main, not yet released". It describes only behavior that exists in the code on main.

This document lists the data definition (DDL) statements that are supported and unsupported on main, and the error codes returned over the MySQL protocol when they fail. Error codes are written as "error code / SQLSTATE".

## 1. Error codes

| Error code / SQLSTATE | Meaning | Common cases |
| --- | --- | --- |
| 1064 / 42000 | Syntax error | The statement cannot be parsed, for example a table-level `COMMENT`, or one `DROP TABLE` listing several tables |
| 1210 / HY000 | Invalid argument | A sort key type that is not allowed, a `DUPLICATE KEY` that is not a prefix, duplicate columns, an invalid `BUCKETS`, an unknown property |
| 1007 / HY000 | Database exists | `CREATE DATABASE` when the database exists and `IF NOT EXISTS` is not used |
| 1050 / 42S01 | Table exists | `CREATE TABLE` when a table or view with the same name exists and `IF NOT EXISTS` is not used |
| 1007 / HY000 | External Catalog exists | `CREATE EXTERNAL CATALOG` when an external Catalog with the same name exists and `IF NOT EXISTS` is not used (same error code as an existing database) |
| 1049 / 42000 | Unknown database, or no database selected | `USE` with a database that does not exist; creating a table when no database is selected |
| 1146 / 42S02 | Table or view does not exist | The target of `DROP TABLE`, `TRUNCATE TABLE`, or `ALTER TABLE` does not exist and `IF EXISTS` is not used |
| 1054 / 42S22 | Column does not exist | The column of `DROP COLUMN` does not exist and `IF EXISTS` is not used; the column named in `AFTER` does not exist |
| 1105 / HY000 | Internal error | Dropping a non-empty database without `FORCE` |
| 1235 / 42000 | Unsupported | Statements or options that are not implemented |

When no database is selected, creating a table returns 1049 / 42000 with the message `no database selected`.

## 2. Databases

### CREATE DATABASE

```sql
CREATE DATABASE [IF NOT EXISTS] database_name;
```

- If the database exists and `IF NOT EXISTS` is not used, the statement returns 1007 / HY000.
- Options such as `CHARACTER SET` return 1235 / 42000.

### DROP DATABASE

```sql
DROP DATABASE [IF EXISTS] database_name [FORCE];
```

- If the database does not exist and `IF EXISTS` is not used, the statement returns 1049 / 42000.
- If the database still contains tables and `FORCE` is not used, the drop is refused with 1105 / HY000 and the message `database '<database_name>' is not empty; drop the tables first or use FORCE`. With `FORCE`, the tables in the database are dropped first, then the database.

### USE

```sql
USE database_name;
```

If the database does not exist, the statement returns 1049 / 42000.

## 3. Creating tables

```text
CREATE TABLE [IF NOT EXISTS] [database_name.]table_name (
  column_name type [NULL | NOT NULL] [COMMENT 'comment'] [, ...]
)
[DUPLICATE KEY (column_name [, ...]) | PRIMARY KEY (column_name [, ...]) | UNIQUE KEY (column_name [, ...])]
[DISTRIBUTED BY HASH (column_name [, ...]) | DISTRIBUTED BY RANDOM]
[BUCKETS count]
[PROPERTIES ("orientation" = "column" | "row" | "hybrid")]
```

- If the table exists and `IF NOT EXISTS` is not used, the statement returns 1050 / 42S01. It also returns 1050 / 42S01 if a view with the same name exists.
- If no database is selected and the table name has no database qualifier, the statement returns 1049 / 42000.
- The only supported column options are `NULL`, `NOT NULL`, and `COMMENT`. Columns are nullable by default. Other column options such as `DEFAULT` return 1235 / 42000.
- If a column name is repeated within a table (case-insensitive), the statement returns 1210 / HY000.
- A table-level `COMMENT` cannot be parsed and returns 1064 / 42000.

### 3.1 Column types

Supported: `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p, s)` (`p` from 1 to 38), `DATE`, `DATETIME`, `CHAR(n)`, `VARCHAR(n)`, `STRING`, `VARBINARY`, `JSON`.

Other types, such as `LARGEINT`, unsigned integers, and `ARRAY`, return 1210 / HY000 with a message like `column 'a' has unsupported or invalid type LARGEINT`.

### 3.2 The Duplicate model and DUPLICATE KEY

Duplicate tables with column storage can be read and written. `PRIMARY KEY` and `UNIQUE KEY` row-store tables can also be read and written; see section 3.3.

When `DUPLICATE KEY` is omitted (and neither `PRIMARY KEY` nor `UNIQUE KEY` is written):

- The **first `min(3, number of columns)` columns** in definition order become the sort key.
- Columns whose type cannot be used as a sort key are **not skipped**, and `NOT NULL` is not added. If any of them has a type that is not allowed, `CREATE TABLE` fails with 1210 / HY000.

Types that cannot be used as a sort key: `FLOAT`, `DOUBLE`, `JSON`, `STRING`, `VARBINARY`, and `DECIMAL` with precision less than 38. `DECIMAL(38, s)` can be used.

When `DUPLICATE KEY` is written explicitly, the listed columns must be the first K columns in definition order (K ≥ 1). K can be greater than 3. Otherwise the statement returns 1210 / HY000 with the message `DUPLICATE KEY must match the first K columns in definition order`.

```sql
-- The default sort key includes amount, and DECIMAL(18,2) cannot be a sort key, so creation fails (1210)
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2));

-- With an explicit sort key, the table can be created
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

For details, see [Creating Tables and Table Models](../../user-guide/tables.en.md).

### 3.3 PRIMARY KEY and UNIQUE KEY

`PRIMARY KEY` and `UNIQUE KEY` tables can be created, and `SHOW CREATE TABLE` reproduces the key clause that was written.

- When `orientation` is omitted, `PRIMARY KEY` and `UNIQUE KEY` tables default to `row`. Such Primary Key / Unique Key row-store tables can be written and queried; the status is "Merged to main, not yet released" (#198, #200). For primary-key `UPDATE`, `DELETE`, and `REPLACE INTO`, see the [DML Reference](./dml.en.md).
- A `PRIMARY KEY` or `UNIQUE KEY` table created with an explicit `PROPERTIES ("orientation"="column")` can be created, but queries return 1235 / 42000 with the message `column orientation with primary key / unique key tables is not implemented`, and writes also return 1235 / 42000 with the message `column orientation with primary key / unique key table writes is not implemented`.
- `PRIMARY KEY` columns must be declared `NOT NULL`; otherwise the statement returns 1210 / HY000 with a message like `PRIMARY KEY column 'id' of type INT must be NOT NULL`.
- For type restrictions on key columns, see section 11 of the [Data Types Reference](./types.en.md).

Secondary `UNIQUE` constraints, and multiple key clauses on one table, return 1235 / 42000.

### 3.4 DISTRIBUTED BY and BUCKETS

- When `DISTRIBUTED BY` is omitted or `DISTRIBUTED BY RANDOM` is written, random distribution is used; `DISTRIBUTED BY HASH (column_name [, ...])` distributes rows by the specified columns.
- When `BUCKETS` is omitted, the bucket count defaults to the number of CPU cores available to the server, or 1 if that number cannot be determined.
- `BUCKETS` must be an integer from 1 to 4294967295; otherwise the statement returns 1210 / HY000.
- If a column named in `HASH` does not exist or is repeated, the statement returns 1210 / HY000.

### 3.5 PROPERTIES

- Only `orientation` is recognized, with the value `column`, `row`, or `hybrid`, case-insensitive.
- When omitted, a Duplicate table defaults to `column`, and `PRIMARY KEY` and `UNIQUE KEY` tables default to `row`.
- An unknown property name or an invalid value returns 1210 / HY000. `PROPERTIES ()` cannot be parsed and returns 1064 / 42000.
- Duplicate tables with `orientation=row` can be created but cannot be read or written: writes return 1235 / 42000 with the message `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`, and queries return 1235 / 42000 with the message `this table model is not implemented for queries`.
- Tables with `orientation=hybrid` can be created but cannot be read or written; this returns 1235 / 42000 with the message `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly`.
- For the `orientation` of `PRIMARY KEY` and `UNIQUE KEY` tables, see section 3.3.

### 3.6 Unsupported CREATE TABLE clauses

| Clause | Error code |
| --- | --- |
| `AGGREGATE KEY` | 1235 / 42000 |
| `PARTITION BY` | 1235 / 42000 |
| `CREATE TABLE ... ORDER BY` | 1235 / 42000 |

## 4. Altering tables

Each supported statement changes only one column, and the target must be a base table:

```sql
ALTER TABLE [database_name.]table_name ADD [COLUMN] column_definition [FIRST | AFTER column_name];
ALTER TABLE [database_name.]table_name ADD [COLUMN] IF NOT EXISTS column_definition [FIRST | AFTER column_name];
ALTER TABLE [database_name.]table_name DROP [COLUMN] column_name;
ALTER TABLE [database_name.]table_name DROP [COLUMN] IF EXISTS column_name;
```

`ADD` / `DROP COLUMN` changes only metadata and does not rewrite existing Segments (data files). After `ADD COLUMN`, the new column reads as NULL for old rows. After `DROP COLUMN`, the dropped column is no longer visible. If a column is dropped and a column with the same name is added again, that column reads as NULL for old rows and does not return the values from before the drop.

### 4.1 ADD COLUMN

- The new column must be nullable. Omitting `NULL` is the same as writing `NULL` explicitly.
- If the new column has `NOT NULL` or any `DEFAULT`, the statement returns 1235 / 42000. `COMMENT` is allowed.
- Without a position, the new column is added at the end; `FIRST` puts it first; `AFTER column_name` puts it after the named column. If the column named in `AFTER` does not exist, the statement returns 1054 / 42S22.
- If the column already exists (case-insensitive) and `IF NOT EXISTS` is not used, the statement returns 1210 / HY000 with a message like `duplicate column 'c1'`. With `IF NOT EXISTS`, the statement succeeds and the table is unchanged.
- The type of the new column must be a type supported by CREATE TABLE.

```sql
ALTER TABLE orders ADD COLUMN note STRING COMMENT 'note';
ALTER TABLE orders ADD seq INT FIRST;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS paid DATE AFTER amount;
```

### 4.2 DROP COLUMN

- A sort key column, a `HASH` distribution column, or a primary key column cannot be dropped; the statement returns 1235 / 42000 with the message `DROP COLUMN cannot remove a clustering key, HASH distribution, or primary key column`.
- If the table would have no columns left, the statement returns 1210 / HY000. In a table with only one column, that column is also the sort key, so the 1235 / 42000 error above is returned first in practice.
- If the column does not exist and `IF EXISTS` is not used, the statement returns 1054 / 42S22; with `IF EXISTS`, the statement succeeds and the table is unchanged.
- `CASCADE` or `RESTRICT` returns 1235 / 42000.

### 4.3 Other ALTER TABLE forms

The following forms return 1235 / 42000:

- Multiple operations in one statement, or one `DROP` listing several column names.
- `ALTER TABLE IF EXISTS`.
- Other forms such as rename, column type change, sort key change, and distribution change.
- `ADD` / `DROP COLUMN` on a view.

Partition and index forms of `ALTER TABLE` are currently not recognized as unsupported statements. They do not return 1235 / 42000 and fail under other rules instead:

- `ALTER TABLE t ADD PARTITION p1 VALUES LESS THAN (10)` is treated as `ADD COLUMN` and returns 1210 / HY000 with the message `column 'PARTITION' has unsupported or invalid type p1`.
- `ALTER TABLE t ADD INDEX idx (a)` is likewise treated as `ADD COLUMN` and returns 1210 / HY000 with the message `column 'INDEX' has unsupported or invalid type idx(a)`.
- `ALTER TABLE t DROP PARTITION p1` returns 1064 / 42000 (syntax error) with the message `sql parser error: Expected: end of statement, found: p1 at Line: 1, Column: 30`.

If the table does not exist, the statement returns 1146 / 42S02.

## 5. Truncating and dropping tables

```sql
TRUNCATE TABLE [IF EXISTS] [database_name.]table_name;
DROP TABLE [IF EXISTS] [database_name.]table_name;
```

- `TRUNCATE TABLE` removes the data and keeps the table definition.
- If the table does not exist and `IF EXISTS` is not used, the statement returns 1146 / 42S02.
- One `DROP TABLE` listing several tables cannot be parsed and returns 1064 / 42000. Multi-table `TRUNCATE` returns 1235 / 42000. `TRUNCATE ... PARTITION` returns 1235 / 42000.
- `DROP TABLE` on a view returns 1146 / 42S02.

## 6. Views

```sql
CREATE [OR REPLACE] VIEW [database_name.]view_name [(column_name [, ...])] AS query;
CREATE VIEW IF NOT EXISTS [database_name.]view_name [(column_name [, ...])] AS query;
DROP VIEW [IF EXISTS] [database_name.]view_name;
```

- **Views are kept only in process memory and no longer exist after `ferrolapd` restarts.**
- A view and a table cannot have the same name.
- If the target of `DROP VIEW` does not exist and `IF EXISTS` is not used, the statement returns 1146 / 42S02; if the target is a table, it returns 1210 / HY000.
- `SHOW TABLES` does not list views. `DESC` and `SHOW CREATE TABLE` on a view return 1146 / 42S02. `SHOW CREATE VIEW` returns 1235 / 42000.
- `OR REPLACE` and `IF NOT EXISTS` cannot be used together; otherwise the statement returns 1210 / HY000. Other view options are not accepted and return 1235 / 42000 or a parse error 1064 / 42000.
- User views appear in `information_schema.views`: one row per user view, ordered by (`TABLE_SCHEMA`, `TABLE_NAME`). `information_schema.views` has the status "Merged to main, not yet released" (#241). `information_schema.tables` lists user views with `TABLE_TYPE = 'VIEW'`. For other notes on `information_schema`, see [Connecting to Ferrolap](../../user-guide/connect.en.md#information_schema).

## 7. SHOW and DESC

`SHOW DATABASES`, `SHOW TABLES [FROM database_name]`, `SHOW CREATE TABLE`, `SHOW [FULL] COLUMNS`, `DESC` / `DESCRIBE`, `SHOW VARIABLES`, `SHOW PROCESSLIST`, `SHOW TABLE STATUS`, and `SHOW WARNINGS` are supported. `SHOW FULL TABLES` also lists the object type.

`SHOW COMPUTE NODES` lists the nodes registered in the cluster; the status is "Merged to main, not yet released" (#269). It returns the fixed columns `NodeId`, `State`, `Roles`, `RpcAddr`, `FlightAddr`, `MysqlAddr`, `HttpAddr`, `CpuCores`, and `MemoryBytes`, ordered by `NodeId` ascending. `State` is `Joining`, `Active`, `Draining`, or `Decommissioned`; `Roles` is `metadata,compute`, `metadata`, or `compute`; when both roles of a node are false, `Roles` is an empty string. `SHOW COMPUTE NODES` does not support `LIKE` / `WHERE`; anything trailing returns 1064 / 42000 (syntax error) with a message like `sql parser error: Expected: end of statement, found: LIKE at Line: 1, Column: 20` (`found: WHERE` when `WHERE` follows). On a single node with no registered nodes it returns 0 rows with the same columns. For the HTTP equivalent, see section 8 of the [HTTP API Reference](../api/http.en.md).

For `SHOW`, `DESC`, and `USE` related to external Catalogs, see section 9.

## 8. Other unsupported DDL

| Statement | Error code |
| --- | --- |
| `CREATE INDEX` | 1235 / 42000 |
| `CREATE UNIQUE INDEX` | 1235 / 42000 |
| `CREATE MATERIALIZED VIEW` | 1235 / 42000 |
| `CREATE DYNAMIC TABLE` | 1235 / 42000 |
| User and privilege statements such as `CREATE USER` and `GRANT` | 1235 / 42000 |

## 9. External Catalogs

An external Catalog is used for read-only access to Iceberg tables. The capabilities in this section have the status "Merged to main, not yet released".

### 9.1 CREATE EXTERNAL CATALOG and DROP EXTERNAL CATALOG

```sql
CREATE EXTERNAL CATALOG [IF NOT EXISTS] catalog_name PROPERTIES ("property" = "value" [, ...]);
DROP EXTERNAL CATALOG [IF EXISTS] catalog_name;
```

- `PROPERTIES` is required. `type` is `iceberg_filesystem` or `iceberg_rest`; a missing `type` or an unsupported value returns 1210 / HY000.
- Allowed property names: `type`, `warehouse`, `uri`, `storage.backend`, `storage.endpoint`, `storage.bucket`, `storage.access_key`, `storage.secret_key`, `credential`, `token`, `oauth2-server-uri`, `scope`. Any other property name returns 1210 / HY000 with a message like `unsupported external catalog property '...'`. A property that appears more than once returns 1210 / HY000.
- `iceberg_filesystem` requires `warehouse`. `iceberg_rest` requires `uri` and `warehouse`.
- `warehouse` can be a local absolute path, a `file://` URI, or an `s3://` URI.
- When `warehouse` is `s3://` or `storage.backend` is `s3`, `storage.endpoint` and `storage.bucket` are required.
- `uri`, `storage.endpoint`, and `oauth2-server-uri` can use `http://` or `https://`. `https://` connections verify the server certificate.
- `storage.endpoint` is written as `http(s)://host[:port]` only, without user information, a path, or query parameters.
- REST catalog authentication and prefix discovery: `token` is a static Bearer token; `credential` is used for OAuth2 `client_credentials` and is usually written as `client_id:client_secret`. The two cannot be set together; otherwise the statement returns 1210 / HY000. `oauth2-server-uri` sets the address used to obtain tokens, and `scope` sets the OAuth2 scope. When neither is set, requests are sent without authentication. Connecting to a REST catalog automatically queries `GET /v1/config` to discover the server-provided `prefix` for subsequent API requests (#279).
- The catalog names `ferrolap` and `information_schema` are built-in catalog names and cannot be used as an external Catalog name (case-insensitive); this returns 1210 / HY000 with a message like `external catalog name '...' conflicts with a built-in catalog`.
- If an external Catalog with the same name exists and `IF NOT EXISTS` is not used, the statement returns 1007 / HY000 with a message like `external catalog '...' already exists`. With `IF NOT EXISTS`, the statement succeeds and the existing catalog is unchanged.
- If the target of `DROP EXTERNAL CATALOG` does not exist and `IF EXISTS` is not used, the statement returns 1049 / 42000 with a message like `external catalog '...' not found`.

```sql
CREATE EXTERNAL CATALOG ice PROPERTIES ("type" = "iceberg_filesystem", "warehouse" = "/data/iceberg");
CREATE EXTERNAL CATALOG icer PROPERTIES ("type" = "iceberg_rest", "uri" = "https://catalog.example:8181", "warehouse" = "wh", "credential" = "client_id:client_secret");
DROP EXTERNAL CATALOG IF EXISTS ice;
```

### 9.2 Browsing external Catalogs

```sql
SHOW EXTERNAL CATALOGS;
SHOW {DATABASES | SCHEMAS} {FROM | IN} catalog_name;
SHOW [FULL] TABLES FROM catalog_name.namespace;
USE catalog_name.namespace;
SELECT ... FROM catalog_name.namespace.table_name;
```

- `SHOW EXTERNAL CATALOGS` returns one column, `Catalog`, sorted by name.
- `SHOW DATABASES FROM catalog_name` and `SHOW SCHEMAS FROM catalog_name` list the single-level namespaces of an external Catalog. Using `SHOW DATABASES FROM` on an internal database or `information_schema` returns 1235 / 42000.
- `SHOW TABLES FROM catalog_name.namespace` lists the external tables in that namespace.
- `USE catalog_name.namespace` selects an external namespace; afterwards, tables in it can be referenced without the catalog name.
- External tables are queried with the three-part name `catalog_name.namespace.table_name`.
- External Catalogs are read-only. `INSERT` into an external table returns 1235 / 42000 with the message `INSERT INTO an external catalog table is unsupported in M9`.

### 9.3 DESC and SHOW COLUMNS on external tables

`DESC` / `DESCRIBE` and `SHOW [FULL] COLUMNS` support external tables as well as Iceberg metadata tables (such as `DESC ice.ns.t$partitions`, #279). The table name can be the three-part name `catalog_name.namespace.table_name`; when the namespace has been selected with `USE catalog_name.namespace`, the table name alone can be used. Iceberg `decimal(p, s)` and `fixed[L]` types are mapped and queryable (#279).

`SHOW CREATE TABLE` on an external table returns 1235 / 42000 with the message `SHOW CREATE TABLE for an external table is unsupported`.

### 9.4 Time travel on external tables

```sql
SELECT ... FROM catalog_name.namespace.table_name VERSION AS OF snapshot_id;
SELECT ... FROM catalog_name.namespace.table_name FOR SYSTEM_TIME AS OF timestamp;
SELECT ... FROM catalog_name.namespace.table_name TIMESTAMP AS OF timestamp;
```

### 9.5 Metadata tables of external tables

Appending a suffix to an external table name allows read-only queries of that table's metadata:

| Metadata table | Columns |
| --- | --- |
| `table_name$snapshots` | `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` |
| `table_name$refs` | `name`, `type`, `snapshot_id` |
| `table_name$history` | `made_current_at`, `snapshot_id`, `parent_id`, `is_current_ancestor` |
| `table_name$manifests` | `content`, `path`, `length`, `partition_spec_id`, `added_snapshot_id`, `added_data_files_count`, `existing_data_files_count`, `deleted_data_files_count`, `sequence_number`, `min_sequence_number` |
| `table_name$files` | `content`, `file_path`, `file_format`, `spec_id`, `partition`, `record_count`, `file_size_in_bytes`, `sequence_number`, `equality_ids` |
| `table_name$partitions` | `partition`, `spec_id`, `record_count`, `file_count`, `total_data_file_size_in_bytes`, `position_delete_record_count`, `position_delete_file_count`, `equality_delete_record_count`, `equality_delete_file_count` |

```sql
SELECT * FROM ice.ns.t$snapshots;
SELECT * FROM ice.ns.t$partitions;
DESC ice.ns.t$partitions;
```

- The suffix is case-insensitive. `$partitions` and `DESC` on metadata tables are supported (#279).
- In the `partition` column of `$partitions` and `$files`, `decimal` identity partition values are displayed in decimal notation (#293, fixing #284).
- Other unknown suffixes are not recognized as metadata tables and are treated as ordinary table names.
- `VERSION AS OF` or `FOR SYSTEM_TIME AS OF` on a metadata table returns 1235 / 42000.
- On internal tables, suffixes such as `$snapshots` have no special meaning. An internal table can be named `` `t$snapshots` `` with backticks and is read and written as an ordinary table.

### 9.6 Read limits of external tables

- Only Iceberg v2 tables are supported. If the `format-version` of a table is not 2, querying or running `DESC` on the table returns 1235 / 42000 with a message like `Iceberg format-version 1 is unsupported; only v2 is supported in M9-1A`, where the number is the `format-version` of the table.
- Iceberg v2 delete files (position deletes and equality deletes) are merged at read time, so query results do not include deleted rows.
- Only Parquet is supported for data files and delete files. If a non-Parquet data file or delete file exists, querying or running `DESC` on the table returns 1235 / 42000 with the message `only Parquet Iceberg data files are supported in M9`.

## 10. ADMIN COMPACT TABLE

```sql
ADMIN COMPACT TABLE [database_name.]table_name;
```

Manually triggers Compaction of the table. The statement returns immediately and does not wait for the merge to finish. It returns one row with three columns: `Status`, `TxnId`, and `Message`.

| `Status` | `Message` | Meaning |
| --- | --- | --- |
| `STARTED` | `compaction started` | Compaction has started |
| `RUNNING` | `compaction already running on this table` | Compaction is already running on this table; no new one was started |
| `OK` | `no compaction needed` | The current Snapshot has no file group that can be merged |

If the table does not exist, the statement returns 1146 / 42S02.

## 11. Secret management

Status: "Merged to main, not yet released" (#289).

```sql
CREATE SECRET [IF NOT EXISTS] secret_name ('type' = 's3', 'access_key' = '<key>', 'secret_key' = '<secret>' [, 'region' = '...', 'endpoint' = '...', 'allow_http' = 'true']);
DROP SECRET [IF EXISTS] secret_name;
SHOW SECRETS;
```

- Secrets are stored in metadata using AES-GCM envelope encryption. The master key is supplied via the `FERROLAP_MASTER_KEY` environment variable or `[security] master_key_file` in the config file. If no master key is configured, the engine still starts, but `CREATE SECRET` returns 1210 / HY000.
- `SHOW SECRETS` returns four columns (`name`, `kind`, `created_at`, `key_id`) and never exposes plaintext credentials.
- S3 secrets (`type = 's3'`) can be referenced in `FILES()` via `'credential' = 'secret_name'` to read `s3://` objects (see [Reading Files with FILES()](../../user-guide/files-table-function.en.md)). Kafka secrets (`type = 'kafka'`) can be created and validated, but Routine Load Kafka credentials are not yet wired to Secret.

## 12. Routine Load

Status: "Merged to main, not yet released" (#288).

```sql
CREATE ROUTINE LOAD [database_name.]job_name ON table_name
  [COLUMNS (...)]
  [PROPERTIES ('format' = 'csv' | 'json', ...)]
  FROM KAFKA ('kafka_broker_list' = 'host:port', 'kafka_topic' = 'topic' [, ...]);
PAUSE ROUTINE LOAD FOR [database_name.]job_name;
RESUME ROUTINE LOAD FOR [database_name.]job_name;
STOP ROUTINE LOAD FOR [database_name.]job_name;
SHOW ROUTINE LOAD [FOR [database_name.]job_name];
```

- **Default builds do not include the Kafka consumer backend**: without the `ferrolap-load/kafka` feature, `CREATE ROUTINE LOAD` returns 1235 / 42000 before writing metadata, with the message ``Kafka Routine Load consumer is not enabled in the default build; rebuild with `--features ferrolap-load/kafka` ``.
- Building with `--features ferrolap-load/kafka` links `rdkafka 0.39.0` and bundled `librdkafka`. Only plaintext connections (`security.protocol = plaintext`) are currently supported. The following checks run before the consumer is created in both default and `kafka` builds, and all return 1235 / 42000:
  - A non-plaintext `property.security.protocol`: a message like `Kafka TLS / SASL is not enabled in this build: property.security.protocol = '...' is unsupported (only 'plaintext' is supported)`.
  - Any `property.sasl.*` / `property.ssl.*`: a message like `Kafka TLS / SASL is not enabled in this build: property '...' is unsupported`.
  - The `secret` property: the message `Routine Load 'secret' property is not available yet: Secret management (S1-L6) is not enabled in this build` (Routine Load Kafka credentials are not yet wired to Secret).

## Related references

- [Creating Tables and Table Models](../../user-guide/tables.en.md)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [Compatibility Differences](../compatibility-differences.en.md)
- [术语表](../../glossary.md)
