---
title: 只读访问 Iceberg 外部 Catalog
lang: zh
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-26
---

# 只读访问 Iceberg 外部 Catalog

English: [Read-only Access to Iceberg External Catalogs](iceberg-catalog.en.md)

本文介绍如何用外部 Catalog（external Catalog）只读访问 Iceberg 表：创建和删除外部 Catalog、浏览和查询外部表、时间旅行、元数据表、只读限制、相关指标和常见错误。外部 Catalog 相关能力的状态为「main 上已合入，尚未发布」。完整语法见 [DDL 参考](../reference/sql/ddl.md)第 9 节。

## 你将完成什么

- 为本地目录或对象存储中的 Iceberg warehouse，或为 Iceberg REST 目录，创建一个外部 Catalog。
- 列出外部 Catalog、命名空间和表，并查询外部表。
- 了解外部 Catalog 的只读限制。

## 1. 创建外部 Catalog

```sql
CREATE EXTERNAL CATALOG [IF NOT EXISTS] 目录名 PROPERTIES ("属性名" = "属性值" [, ...]);
```

`PROPERTIES` 必须写出。`type` 取 `iceberg_filesystem` 或 `iceberg_rest`。

### 1.1 文件系统目录

`iceberg_filesystem` 直接读取 warehouse 目录下的 Iceberg 表，必须提供 `warehouse`。`warehouse` 可以是本地绝对路径、`file://` URI 或 `s3://` URI。

```sql
CREATE EXTERNAL CATALOG ice PROPERTIES ("type" = "iceberg_filesystem", "warehouse" = "/data/iceberg");
```

### 1.2 REST 目录

`iceberg_rest` 通过 Iceberg REST 目录服务访问表，必须提供 `uri` 和 `warehouse`。`uri` 可以使用 `http://` 或 `https://`，`https://` 连接会校验服务端证书。

认证方式：

- `token`：静态 Bearer 令牌。
- `credential`：OAuth2 `client_credentials`，通常写成 `client_id:client_secret`。`oauth2-server-uri` 指定获取令牌的地址，`scope` 指定 OAuth2 scope。
- `token` 和 `credential` 不能同时设置。两者都不设置时不带认证访问。

凭据写在 `PROPERTIES` 中，请使用占位或由部署方提供的值，不要把真实凭据写进脚本或提交到仓库。

### 1.3 对象存储

`warehouse` 为 `s3://` 或 `storage.backend` 为 `s3` 时，必须提供 `storage.endpoint` 和 `storage.bucket`。访问密钥通过 `storage.access_key` 和 `storage.secret_key` 配置。`storage.endpoint` 可以使用 `http://` 或 `https://`，只写 `http(s)://主机[:端口]`，不能带用户信息、路径或查询参数。

### 1.4 属性一览

| 属性 | 用途 |
| --- | --- |
| `type` | `iceberg_filesystem` 或 `iceberg_rest` |
| `warehouse` | warehouse 位置；两种类型都必须提供 |
| `uri` | REST 目录地址；`iceberg_rest` 必须提供 |
| `storage.backend`、`storage.endpoint`、`storage.bucket` | 对象存储后端、端点和桶 |
| `storage.access_key`、`storage.secret_key` | 对象存储访问密钥 |
| `token`、`credential`、`oauth2-server-uri`、`scope` | REST 目录认证 |

其它属性名返回 1210 / HY000。

### 1.5 删除外部 Catalog

```sql
DROP EXTERNAL CATALOG [IF EXISTS] 目录名;
```

删除外部 Catalog 只删除 Ferrolap 中的目录定义，不删除 warehouse 中的数据。

## 2. 浏览和查询

```sql
SHOW EXTERNAL CATALOGS;
SHOW DATABASES FROM ice;
SHOW TABLES FROM ice.ns;
SELECT * FROM ice.ns.t;
USE ice.ns;
SELECT * FROM t;
DESC ice.ns.t;
```

- `SHOW EXTERNAL CATALOGS` 返回一列 `Catalog`。
- `SHOW DATABASES FROM 目录名` 和 `SHOW SCHEMAS FROM 目录名` 列出外部 Catalog 的单级命名空间。
- `SHOW TABLES FROM 目录名.命名空间` 列出该命名空间中的表。
- 外部表用三段名 `目录名.命名空间.表名` 查询。`USE 目录名.命名空间` 选中外部命名空间后，可以只写表名。
- `DESC` / `DESCRIBE` 和 `SHOW [FULL] COLUMNS` 支持外部表以及外部表的元数据表（如 `DESC ice.ns.t$partitions`，#279）。REST 目录连接时会自动请求 `GET /v1/config` 发现服务端前缀，Iceberg 的 `decimal(p, s)` 与 `fixed[L]` 类型已支持映射与查询（#279）。

### 2.1 时间旅行

```sql
SELECT * FROM ice.ns.t VERSION AS OF 快照号;
SELECT * FROM ice.ns.t FOR SYSTEM_TIME AS OF '2026-01-01 00:00:00';
SELECT * FROM ice.ns.t TIMESTAMP AS OF '2026-01-01 00:00:00';
```

### 2.2 元数据表

在外部表名后加后缀，可以只读查询该表的元数据：`$snapshots`、`$refs`、`$history`、`$manifests`、`$files`、`$partitions`（#279）。后缀大小写不敏感。

```sql
SELECT * FROM ice.ns.t$snapshots;
SELECT * FROM ice.ns.t$files;
SELECT * FROM ice.ns.t$partitions;
DESC ice.ns.t$partitions;
```

- 元数据表支持 `DESC` / `DESCRIBE` 与 `SHOW [FULL] COLUMNS`（#279）。
- `$partitions` 和 `$files` 的 `partition` 列中，`decimal` identity 分区值以十进制形式显示（#293，修复 #284）。
- 其它未知后缀不被识别为元数据表，按普通表名处理。
- 对元数据表使用 `VERSION AS OF` 或 `FOR SYSTEM_TIME AS OF` 返回 1235 / 42000，消息形如 `table version clause on metadata table 'ice.ns.t$snapshots' ($snapshots) is unsupported`。

各元数据表的列见 [DDL 参考](../reference/sql/ddl.md)第 9.5 节。

## 3. 只读限制

外部 Catalog 只读，不能通过 Ferrolap 修改外部表：

| 语句 | 结果 |
| --- | --- |
| `INSERT INTO ice.ns.t ...` | 1235 / 42000，`INSERT INTO an external catalog table is unsupported in M9` |
| `UPDATE ice.ns.t ...`、`DELETE FROM ice.ns.t ...`、`REPLACE INTO ice.ns.t ...` | 1210 / HY000，`invalid table name` |
| `DROP TABLE ice.ns.t`、`TRUNCATE TABLE ice.ns.t`、`ALTER TABLE ice.ns.t ...` | 1210 / HY000，`expected a table name with at most one database qualifier` |
| `SHOW CREATE TABLE ice.ns.t` | 1235 / 42000，`SHOW CREATE TABLE for an external table is unsupported` |

### 3.1 读取限制

- 只支持 Iceberg v2 表。表的 `format-version` 不是 2 时，查询或 `DESC` 该表返回 1235 / 42000，消息形如 `Iceberg format-version 1 is unsupported; only v2 is supported in M9-1A`，其中的数字是该表的 `format-version`。
- Iceberg v2 的 delete 文件（position delete 和 equality delete）在读取时合并，查询结果不包含被删除的行。
- 数据文件和 delete 文件只支持 Parquet。存在非 Parquet 的数据文件或 delete 文件时，查询或 `DESC` 该表返回 1235 / 42000，消息为 `only Parquet Iceberg data files are supported in M9`。

## 4. 相关指标

`GET /metrics` 输出以下 Iceberg 指标，详见 [HTTP API 参考](../reference/api/http.md)第 4.4 节：

| 系列 | 含义 |
| --- | --- |
| `ferrolap_iceberg_manifests_total` / `ferrolap_iceberg_manifests_pruned_total` | Iceberg Manifest 总数与被裁剪数 |
| `ferrolap_iceberg_files_total` / `ferrolap_iceberg_files_pruned_total` | Iceberg 数据文件总数与被裁剪数 |
| `ferrolap_iceberg_cache_hits_total` / `ferrolap_iceberg_cache_misses_total` / `ferrolap_iceberg_cache_evictions_total` | Iceberg 元数据缓存命中、未命中与淘汰 |

## 5. 常见错误

| 情形 | 错误码 | 消息 |
| --- | --- | --- |
| 没有写 `PROPERTIES` | 1210 / HY000 | `CREATE EXTERNAL CATALOG requires PROPERTIES (...)` |
| 缺少 `type` | 1210 / HY000 | `CREATE EXTERNAL CATALOG PROPERTIES requires type` |
| `type` 取值不支持 | 1210 / HY000 | `unsupported external catalog type '...'; expected iceberg_filesystem or iceberg_rest` |
| 缺少 `warehouse` 或 `uri` | 1210 / HY000 | `iceberg_filesystem external catalog requires warehouse property`、`iceberg_rest external catalog requires uri property` |
| 属性名不支持或重复 | 1210 / HY000 | `unsupported external catalog property '...'`、`duplicate external catalog property '...'` |
| `warehouse` 不是绝对路径、`file://` 或 `s3://` | 1210 / HY000 | `Iceberg warehouse local path must be absolute, or use file:// / s3://` |
| `token` 和 `credential` 同时设置 | 1210 / HY000 | `iceberg_rest external catalog must not set both token and credential` |
| 使用内置目录名 `ferrolap` 或 `information_schema` | 1210 / HY000 | `external catalog name '...' conflicts with a built-in catalog` |
| 同名外部 Catalog 已存在且没有 `IF NOT EXISTS` | 1007 / HY000 | `external catalog '...' already exists` |
| `DROP EXTERNAL CATALOG` 的目标不存在且没有 `IF EXISTS` | 1049 / 42000 | `external catalog '...' not found` |
| 命名空间不存在 | 1049 / 42000 | `external namespace 'ice.ns' not found` |
| warehouse 中找不到表的元数据 | 1210 / HY000 | `Iceberg metadata directory has no v<N>.metadata.json and no usable version-hint.text` |
| `VERSION AS OF` 的快照号不存在 | 1210 / HY000 | `Iceberg snapshot-id 1 not found in table metadata` |

外部目录不可达时，`information_schema` 会跳过该目录并记录警告，可以用 `SHOW WARNINGS` 查看，见[连接 Ferrolap](connect.md#已知差异)。

## 相关参考

- [DDL 参考](../reference/sql/ddl.md)第 9 节
- [HTTP API 参考](../reference/api/http.md)
- [错误码汇总](../reference/error-codes.md)
- [用户指南索引](README.md)
