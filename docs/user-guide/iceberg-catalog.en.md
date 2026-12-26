---
title: Read-only Access to Iceberg External Catalogs
lang: en
source: iceberg-catalog.md
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-26
---

# Read-only Access to Iceberg External Catalogs

中文：[只读访问 Iceberg 外部 Catalog](iceberg-catalog.md)

This guide explains how to use an external Catalog for read-only access to Iceberg tables: creating and dropping an external Catalog, browsing and querying external tables, time travel, metadata tables, read-only limits, related metrics, and common errors. The status of the external Catalog capabilities is "Merged to main, not yet released". For the full syntax, see section 9 of the [DDL Reference](../reference/sql/ddl.en.md).

## What you will learn

- Create an external Catalog for an Iceberg warehouse in a local directory or object storage, or for an Iceberg REST catalog.
- List external Catalogs, namespaces, and tables, and query external tables.
- Understand the read-only limits of external Catalogs.

## 1. Creating an external Catalog

```sql
CREATE EXTERNAL CATALOG [IF NOT EXISTS] catalog_name PROPERTIES ("property" = "value" [, ...]);
```

`PROPERTIES` is required. `type` is `iceberg_filesystem` or `iceberg_rest`.

### 1.1 Filesystem catalogs

`iceberg_filesystem` reads Iceberg tables directly from a warehouse directory and requires `warehouse`. `warehouse` can be a local absolute path, a `file://` URI, or an `s3://` URI.

```sql
CREATE EXTERNAL CATALOG ice PROPERTIES ("type" = "iceberg_filesystem", "warehouse" = "/data/iceberg");
```

### 1.2 REST catalogs

`iceberg_rest` accesses tables through an Iceberg REST catalog service and requires `uri` and `warehouse`. `uri` can use `http://` or `https://`; `https://` connections verify the server certificate.

Authentication:

- `token`: a static Bearer token.
- `credential`: OAuth2 `client_credentials`, usually written as `client_id:client_secret`. `oauth2-server-uri` sets the address used to obtain tokens, and `scope` sets the OAuth2 scope.
- `token` and `credential` cannot be set together. When neither is set, requests are sent without authentication.

Credentials are written in `PROPERTIES`. Use placeholders or values provided by the deployment, and do not put real credentials in scripts or commit them to the repository.

### 1.3 Object storage

When `warehouse` is `s3://` or `storage.backend` is `s3`, `storage.endpoint` and `storage.bucket` are required. Access keys are configured with `storage.access_key` and `storage.secret_key`. `storage.endpoint` can use `http://` or `https://` and is written as `http(s)://host[:port]` only, without user information, a path, or query parameters.

### 1.4 Properties

| Property | Purpose |
| --- | --- |
| `type` | `iceberg_filesystem` or `iceberg_rest` |
| `warehouse` | Warehouse location; required for both types |
| `uri` | REST catalog address; required for `iceberg_rest` |
| `storage.backend`, `storage.endpoint`, `storage.bucket` | Object storage backend, endpoint, and bucket |
| `storage.access_key`, `storage.secret_key` | Object storage access keys |
| `token`, `credential`, `oauth2-server-uri`, `scope` | REST catalog authentication |

Any other property name returns 1210 / HY000.

### 1.5 Dropping an external Catalog

```sql
DROP EXTERNAL CATALOG [IF EXISTS] catalog_name;
```

Dropping an external Catalog removes only the catalog definition in Ferrolap; it does not delete data in the warehouse.

## 2. Browsing and querying

```sql
SHOW EXTERNAL CATALOGS;
SHOW DATABASES FROM ice;
SHOW TABLES FROM ice.ns;
SELECT * FROM ice.ns.t;
USE ice.ns;
SELECT * FROM t;
DESC ice.ns.t;
```

- `SHOW EXTERNAL CATALOGS` returns one column, `Catalog`.
- `SHOW DATABASES FROM catalog_name` and `SHOW SCHEMAS FROM catalog_name` list the single-level namespaces of an external Catalog.
- `SHOW TABLES FROM catalog_name.namespace` lists the tables in that namespace.
- External tables are queried with the three-part name `catalog_name.namespace.table_name`. After `USE catalog_name.namespace` selects an external namespace, the table name alone can be used.
- `DESC` / `DESCRIBE` and `SHOW [FULL] COLUMNS` support external tables and external metadata tables (such as `DESC ice.ns.t$partitions`, #279). REST catalogs automatically query `GET /v1/config` for prefix discovery, and Iceberg `decimal(p, s)` and `fixed[L]` types are mapped and queryable (#279).

### 2.1 Time travel

```sql
SELECT * FROM ice.ns.t VERSION AS OF snapshot_id;
SELECT * FROM ice.ns.t FOR SYSTEM_TIME AS OF '2026-01-01 00:00:00';
SELECT * FROM ice.ns.t TIMESTAMP AS OF '2026-01-01 00:00:00';
```

### 2.2 Metadata tables

Appending a suffix to an external table name allows read-only queries of that table's metadata: `$snapshots`, `$refs`, `$history`, `$manifests`, `$files`, and `$partitions` (#279). The suffix is case-insensitive.

```sql
SELECT * FROM ice.ns.t$snapshots;
SELECT * FROM ice.ns.t$files;
SELECT * FROM ice.ns.t$partitions;
DESC ice.ns.t$partitions;
```

- Metadata tables support `DESC` / `DESCRIBE` and `SHOW [FULL] COLUMNS` (#279).
- In the `partition` column of `$partitions` and `$files`, `decimal` identity partition values are displayed in decimal notation (#293, fixing #284).
- Other unknown suffixes are not recognized as metadata tables and are treated as ordinary table names.
- `VERSION AS OF` or `FOR SYSTEM_TIME AS OF` on a metadata table returns 1235 / 42000 with a message like `table version clause on metadata table 'ice.ns.t$snapshots' ($snapshots) is unsupported`.

For the columns of each metadata table, see section 9.5 of the [DDL Reference](../reference/sql/ddl.en.md).

## 3. Read-only limits

External Catalogs are read-only; external tables cannot be modified through Ferrolap:

| Statement | Result |
| --- | --- |
| `INSERT INTO ice.ns.t ...` | 1235 / 42000, `INSERT INTO an external catalog table is unsupported in M9` |
| `UPDATE ice.ns.t ...`, `DELETE FROM ice.ns.t ...`, `REPLACE INTO ice.ns.t ...` | 1210 / HY000, `invalid table name` |
| `DROP TABLE ice.ns.t`, `TRUNCATE TABLE ice.ns.t`, `ALTER TABLE ice.ns.t ...` | 1210 / HY000, `expected a table name with at most one database qualifier` |
| `SHOW CREATE TABLE ice.ns.t` | 1235 / 42000, `SHOW CREATE TABLE for an external table is unsupported` |

### 3.1 Read limits

- Only Iceberg v2 tables are supported. If the `format-version` of a table is not 2, querying or running `DESC` on the table returns 1235 / 42000 with a message like `Iceberg format-version 1 is unsupported; only v2 is supported in M9-1A`, where the number is the `format-version` of the table.
- Iceberg v2 delete files (position deletes and equality deletes) are merged at read time, so query results do not include deleted rows.
- Only Parquet is supported for data files and delete files. If a non-Parquet data file or delete file exists, querying or running `DESC` on the table returns 1235 / 42000 with the message `only Parquet Iceberg data files are supported in M9`.

## 4. Related metrics

`GET /metrics` exposes the following Iceberg metrics; see section 4.4 of the [HTTP API Reference](../reference/api/http.en.md):

| Series | Meaning |
| --- | --- |
| `ferrolap_iceberg_manifests_total` / `ferrolap_iceberg_manifests_pruned_total` | Total and pruned Iceberg manifests |
| `ferrolap_iceberg_files_total` / `ferrolap_iceberg_files_pruned_total` | Total and pruned Iceberg data files |
| `ferrolap_iceberg_cache_hits_total` / `ferrolap_iceberg_cache_misses_total` / `ferrolap_iceberg_cache_evictions_total` | Iceberg metadata cache hits, misses, and evictions |

## 5. Common errors

| Case | Error code | Message |
| --- | --- | --- |
| `PROPERTIES` is missing | 1210 / HY000 | `CREATE EXTERNAL CATALOG requires PROPERTIES (...)` |
| `type` is missing | 1210 / HY000 | `CREATE EXTERNAL CATALOG PROPERTIES requires type` |
| Unsupported `type` value | 1210 / HY000 | `unsupported external catalog type '...'; expected iceberg_filesystem or iceberg_rest` |
| `warehouse` or `uri` is missing | 1210 / HY000 | `iceberg_filesystem external catalog requires warehouse property`, `iceberg_rest external catalog requires uri property` |
| Unsupported or duplicate property name | 1210 / HY000 | `unsupported external catalog property '...'`, `duplicate external catalog property '...'` |
| `warehouse` is not an absolute path, `file://`, or `s3://` | 1210 / HY000 | `Iceberg warehouse local path must be absolute, or use file:// / s3://` |
| `token` and `credential` are both set | 1210 / HY000 | `iceberg_rest external catalog must not set both token and credential` |
| A built-in catalog name `ferrolap` or `information_schema` is used | 1210 / HY000 | `external catalog name '...' conflicts with a built-in catalog` |
| An external Catalog with the same name exists and `IF NOT EXISTS` is not used | 1007 / HY000 | `external catalog '...' already exists` |
| The target of `DROP EXTERNAL CATALOG` does not exist and `IF EXISTS` is not used | 1049 / 42000 | `external catalog '...' not found` |
| The namespace does not exist | 1049 / 42000 | `external namespace 'ice.ns' not found` |
| The table metadata cannot be found in the warehouse | 1210 / HY000 | `Iceberg metadata directory has no v<N>.metadata.json and no usable version-hint.text` |
| The snapshot ID of `VERSION AS OF` does not exist | 1210 / HY000 | `Iceberg snapshot-id 1 not found in table metadata` |

When an external catalog is unreachable, `information_schema` skips that catalog and records a warning, which can be viewed with `SHOW WARNINGS`; see [Connecting to Ferrolap](connect.en.md#known-differences).

## Related references

- [DDL Reference](../reference/sql/ddl.en.md), section 9
- [HTTP API Reference](../reference/api/http.en.md)
- [Error Code Summary](../reference/error-codes.en.md)
- [User Guide Index](README.en.md)
