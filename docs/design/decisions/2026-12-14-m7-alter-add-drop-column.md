# 决策：M7 可选的 `ALTER TABLE ADD/DROP COLUMN`

> **状态**：已决（架构师裁定）
> **日期**：2026-12-14
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：本地提交 `bb2ec87ef55f1c11bc4d52768dbb54edabe3b340`，分支 `m7-prepared-type-impl-retest`。该提交是预处理参数类型实现后的客户端重测记录，父提交是 `98b78b468e85652a5ce2b2fa35c434964db288a9`。列存扫描按 Parquet field id 对齐 schema 的改动是本地 `3b83027604527fa5d9008b58440e3125adac11ac`，它是 `bb2ec87` 的祖先。
> **范围**：只裁定 M7 是否交付可选的 `ALTER TABLE ADD/DROP COLUMN`，以及语法范围、ADD COLUMN、DROP COLUMN、旧文件、Compaction、并发与 `schema_version`、实现和测试落点。不改生产代码。不改 opensrv pin。不做 `COM_STMT_RESET`。本文写「不改生产代码」，只限定本裁定文档自己的范围，不是跳过后续实现。

## 已核对的事实

阶段 0 的全部 `ALTER TABLE` 返回 Unsupported 1235 / 42000。`crates/ferrolap-sql/src/ddl.rs` 把 `ALTER TABLE` 标成 phase 0 unsupported，并注明 ADD/DROP COLUMN 可能在 M7 支持。

总体设计写明：可选的 M7 `ALTER TABLE ADD/DROP COLUMN` 只改元数据；旧文件读出时新列补 NULL。以后实现 ALTER 时，删除排序键或分布列须有单独规则，默认不得允许。测试计划 M7 第 4 条：若交付 ADD/DROP COLUMN，旧文件读出新列为 NULL，删除列不可见，跨 Compaction（若有）后仍正确。

`3b83027` 在列存 `build_parquet_exec` 上安装了按 `PARQUET_FIELD_ID_META_KEY` 对齐的适配器。查询侧 `table_schema` 把每个字段的该元数据写成 `ColumnId`。写入侧 `segment_schema` 同样写入 `ColumnId`。文件带 field id 时，逻辑列按 id 找到物理列；找不到且该逻辑列可空时，改写成该类型的 NULL。测试 `build_parquet_exec_fills_missing_nullable_column_with_null` 覆盖了旧文件缺一列、表 schema 多一列可空列时补 NULL。测试还覆盖了按 field id 而不是按列名对齐。文件完全没有 field id 时，回退按列名匹配。

该适配器在逻辑列不可空且文件缺少对应 field id 时返回错误，不补 NULL。

Compaction 不走这个适配器。`compact_columnar_files` 用 `handle.schema_ref()` 作为读入 schema，再 `RecordBatch::try_new` 按位置装配列。`schema_of` 生成的句柄 schema 不带 field id。输出文件按打开句柄时的当前 `TableMeta` 编码，新 Manifest 沿用输入分组的 `schema_version`。因此列数变化时 Compaction 会失败；若删除一列后再添加一列使列数相同，可能把旧列数据按位置装到新列上。

建表时 `ColumnId` 从 1 起按列序分配。目录记录没有「历史上用过的最大列 id」。`c/sch/{table_id}/{schema_version}` 在元数据设计中预留为历史 schema，当前代码没有读写它。

写入打开时同时要求 Snapshot 的 `schema_version` 和句柄上的 `TableMeta.schema_version` 等于 `expected_schema_version`。提交时要求父 Snapshot 的 `schema_version` 等于 pending 的 `expected_schema_version`，否则 `SchemaChanged`。后续 Snapshot 从父 Snapshot 复制 `schema_version`。元数据设计规定 SCHEMA 不产生 Snapshot，只改 `c/tb` 的 `schema_version`。若只改 `TableMeta` 而不改这些检查，ALTER 之后的新写入会因为 Snapshot 仍是旧 `schema_version` 而失败。

文件统计缺失某列时，谓词结果是 UNKNOWN，文件保留。因此旧文件没有新列统计时，不会因为缺统计而被裁掉。

列名按列匹配规则比较，大小写不敏感，与是否加引号无关。`CREATE TABLE` 的重复列是 `InvalidArgument`，映射为 1210 / HY000。列不存在是 1054 / 42S22。`CREATE TABLE` 不接受 `DEFAULT`。列默认可空。

## 决定

### 1. M7 交付这个可选项

M7 交付 `ALTER TABLE ADD/DROP COLUMN`。它只改元数据，不重写已有数据文件。理由是：测试计划把该项列为 M7 可选；查询扫描已经能在带 field id 的旧文件缺少可空新列时补 NULL；其余缺口可以在实现中补齐，不构成推迟该项的理由。

支持的语句每次只改一列：

- `ALTER TABLE [db.]table ADD [COLUMN] column_def [FIRST | AFTER column]`
- `ALTER TABLE [db.]table ADD [COLUMN] IF NOT EXISTS column_def [FIRST | AFTER column]`
- `ALTER TABLE [db.]table DROP [COLUMN] column`
- `ALTER TABLE [db.]table DROP [COLUMN] IF EXISTS column`

`COLUMN` 关键字可以省略。目标必须是基表。

下列 `ALTER TABLE` 仍返回 1235 / 42000：

- 一条语句中的多个操作，或一条 `DROP` 列出多个列名。
- `ALTER TABLE IF EXISTS`。
- `ADD COLUMN` 带 `DEFAULT`，或新列声明为 `NOT NULL`。
- `DROP COLUMN` 带 `CASCADE` 或 `RESTRICT`。
- 修改列类型、改名、改排序键、改分布、分区、索引，以及其他不是上述 ADD/DROP COLUMN 的形式。
- 对视图执行上述语句。

表不存在返回 1146 / 42S02。

### 2. ADD COLUMN

新列的类型必须是 `CREATE TABLE` 当前接受的类型。类型不被接受时，沿用 `CREATE TABLE` 对该类型的错误。

新列必须可空。省略 NULL 与显式 `NULL` 相同。`NOT NULL` 返回 1235 / 42000，因为旧行读出的新列是 NULL，而本项不重写旧文件，也不保存默认值。任何 `DEFAULT` 返回 1235 / 42000，包括 `DEFAULT NULL`。`COMMENT` 可以带，规则与 `CREATE TABLE` 相同。

未写位置时，新列加在当前列顺序的末尾。`FIRST` 把新列放到第一列。`AFTER column` 把新列放到指定列之后。位置只改变 `TableMeta.columns` 的顺序，不改变排序键和分布列的 `ColumnId`。建表时「显式排序键是列定义顺序的前缀」这条规则不在 ALTER 之后重新检查。`AFTER` 的列不存在时返回 1054 / 42S22。

已存在列按列名大小写不敏感判断，加引号与不加引号相同。没有 `IF NOT EXISTS` 时，冲突返回 1210 / HY000，与 `CREATE TABLE` 的重复列相同，不改表，不增加 `schema_version`。有 `IF NOT EXISTS` 且列已存在时，语句成功，不改表，不增加 `schema_version`。

新列的 `ColumnId` 取该表历史上分配过的最大 `ColumnId` 加 1。已删除列的 id 不得复用。否则旧文件里仍保存的已删除列数据，会被当成新列读出。

成功的 ADD 把 `schema_version` 加 1，并把变更前的 schema 写入 `c/sch/{table_id}/{旧 schema_version}`。

删除后再添加同名列，得到新的 `ColumnId`。旧行上该名字读出 NULL，不读出已删除列的旧值。

### 3. DROP COLUMN

可以删除既不是排序键、也不是分布列、也不是 `primary_key` 中的列，并且删除后表至少还剩一列。

下列情况拒绝：

- 列是 `clustering_key` 中的排序键：1235 / 42000。
- 列是 `HASH` 分布列：1235 / 42000。`RANDOM` 分布没有分布列，不因分布拒绝。
- 列在 `primary_key` 中：1235 / 42000。
- 删除后表没有任何列：1210 / HY000。若该列同时是排序键或分布列，按排序键或分布列返回 1235 / 42000。
- 列不存在且没有 `IF EXISTS`：1054 / 42S22。
- 列不存在且有 `IF EXISTS`：成功，不改表，不增加 `schema_version`。

删除只从当前 `TableMeta.columns` 去掉该列。旧文件中的该列数据保留，但当前 schema 不再投影它，因此删除列不可见。成功的 DROP 把 `schema_version` 加 1，并保存变更前的 schema。

### 4. 旧文件、Compaction、并发与快照隔离

**查询扫描。** `3b83027` 已经覆盖「带 field id 的旧文件缺少可空新列时补 NULL」。它没有覆盖 Compaction，也没有覆盖读取一个已经不包含该列的新文件、而本次读取所用 schema 仍包含该列且该列不可空的情况。后一种情况出现在：删除了一个 `NOT NULL` 列之后，仍按删除前的 schema 读取删除后写入的文件。

实现时，文件缺少某个逻辑列的 field id，一律把该列读成 NULL，不再因为该逻辑列不可空而报错。`NOT NULL` 只约束包含该列的 schema 下的写入。文件完全没有 field id 时，仍按列名匹配；这种文件不能用来区分删除后重用的同名列。Ferrolap 自己写入的 Segment 带 field id。

**Compaction。** 继续按 `(bucket, tier, schema_version)` 分组，输出 Manifest 沿用该组的 `schema_version`。Compaction 按输入 Manifest 的 `schema_version` 取得该版本的 schema：若该版本就是当前 `TableMeta.schema_version`，用当前 `TableMeta`；否则读 `c/sch/{table_id}/{schema_version}`。读入时按 field id 对齐到这个历史 schema，缺列补 NULL，历史 schema 之外的列不写入输出。输出文件按这个历史 schema 编码，并保留 field id。不得用当前表 schema 按位置组装旧文件。这样跨 Compaction 后，新列仍为 NULL，已删除列仍不可见。

历史 schema 至少保存列的 `ColumnId`、名称、类型、可空性和顺序。已有表在第一次 ALTER 前的 `schema_version` 是 0；第一次成功的 ALTER 写入版本 0 的历史 schema。

**`schema_version` 与写入。** SCHEMA 仍然不产生 Snapshot，不改数据文件。ALTER 在同一个元数据批次中更新 `c/tb` 并写入历史 schema，用期望的旧 `TableMeta` 做条件更新。

写入和提交不再要求 Snapshot 的 `schema_version` 等于当前表的 `schema_version`。Snapshot 的 `schema_version` 继续从父 Snapshot 复制。文件所属的 schema 以 Manifest 的 `schema_version` 为准，新写入的 Manifest 记录 writer 打开时的 `expected_schema_version`。

新打开的 writer 只要求 `expected_schema_version` 等于当前 `TableMeta.schema_version`。

提交时：

- pending 的 `expected_schema_version` 等于当前 `TableMeta.schema_version`：照常提交。
- pending 的版本小于当前版本，且从该版本到当前版本的每次变更都只是本裁定允许的 ADD/DROP COLUMN：兼容，提交这次追加或替换，Manifest 保持 writer 的 `expected_schema_version`。进行中的 INSERT 因此不会仅因为并发的 ADD/DROP COLUMN 失败。
- 其他版本不等：`SchemaChanged`，映射为 Conflict 1105 / HY000，不重试。

同一张表上的 SCHEMA 变更串行。后到的 ALTER 在前一个完成后，基于当时的 schema 执行。

**查询与快照隔离。** 数据仍按语句绑定的 Snapshot 做快照隔离。ALTER 不改文件集合，不推进 `data_epoch`。一条语句使用它绑定到的 `TableMeta` 列集合，语句执行期间不改用后来的列集合。已准备语句在 PREPARE 时绑定表，EXECUTE 复用该计划，因此列集合是 PREPARE 时的列集合。

查询绑定的列集合与随后读到的数据文件可以来自 ALTER 前后的不同时刻。按 field id 对齐后，这个列集合中的列仍然正确：文件没有的列读成 NULL，文件多出的已删除列不输出。

列出部分列的 INSERT 若省略一个可空新列，该列写入 NULL。不写列清单的 INSERT 必须为当前全部列提供值。`information_schema.columns` 和 `SHOW COLUMNS` 在 ALTER 提交后反映当前列。

### 5. 实现和测试落点

- `ferrolap-sql`：识别本裁定允许的 ALTER，校验类型、NULL、DEFAULT、位置和单列限制；其余 ALTER 继续 1235 / 42000。
- `ferrolap-session`：执行 ALTER，解析库表，把结果交给目录。
- `ferrolap-catalog`：原子更新 `TableMeta`，递增 `schema_version`，读写 `c/sch`，分配不复用的 `ColumnId`，串行同一张表的 schema 变更。
- `ferrolap-storage-api` 与 `ferrolap-storage-columnar`：调整 writer 打开和提交时的 `schema_version` 检查；Compaction 按历史 schema 和 field id 对齐。
- `ferrolap-query`：扫描时，缺少的逻辑列补 NULL，包括该列在所用 schema 中不可空的情况；`information_schema.columns` 使用当前列。
- 测试：语法接受与拒绝、已存在列的大小写不敏感冲突、`IF NOT EXISTS` / `IF EXISTS`、FIRST/AFTER、拒绝删除排序键和 HASH 分布列、拒绝删除最后一列、旧文件新列为 NULL、删除列不可见、删除后重加同名列不读出旧值、Compaction 之后仍正确、ALTER 与并发 INSERT 和查询、重启后历史 schema 仍在。

不在本裁定范围内：

- 本裁定不改生产代码，不提交，不推送。
- 不改 opensrv pin，不做 `COM_STMT_RESET`。
- 不实现列类型变更、改名、排序键变更、分布变更、分区和索引。
- 不在 ALTER 时重写旧文件。
- 不把任何客户端写成已经验收通过。
