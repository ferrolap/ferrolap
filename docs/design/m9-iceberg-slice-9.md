# M9 Iceberg 第九切片设计：REST `/v1/config` 前缀发现、规范字面量类型与 `$partitions` / `DESC`

- **基线提交**：`origin/main` `dec8c7e`（含 #235 M9-6A、#240 M9-7A、#241 S1-P1、#242 S1-L4、#243 第八批设计、#244 S1-F4）
- **关联总览**：`docs/design/phase1-batch9-slices.md`
- **在途前置**：M9-8A（`feat/m9-8a-https-oauth2`，工作树 `/workspace/ferrolap-m9-8a-https-oauth2`，HEAD `4988500`，HTTPS/TLS 与 REST OAuth2 `client_credentials`，尚未合入 `main`）
- **依赖审批状态**：**零新增第三方 crate**，不修改 `Cargo.toml`、`Cargo.lock`、`deny.toml` 与 `.github/`，不新增全局配置键。
- **硬约束**：严格排除 Iceberg v1、嵌套类型（`list` / `map` / `struct`）与外部表写入；所有自动化测试在进程内或本地 mock 完成，零成本、零外部网络依赖。

**实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**

下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。

| 切片 / 事项 | 当前状态 |
| --- | --- |
| M9-9A REST `/v1/config` 前缀发现、规范字面量类型、`$partitions` 与元数据表 `DESC` | main 上已合入，尚未发布：#279（`6ad7fac`）；decimal 分区值修复 #293（`1ec1c41`）、pyiceberg 互通测试 #283（`c320f8f`） |
| 前置 M9-8A | main 上已合入，尚未发布：#249（`c975e3c`） |
| Iceberg v1、嵌套类型、外部表写入 | 严格排除（既有 M9 裁定） |

---

## 1. 背景与 M9 剩余项盘点

截至 `dec8c7e`（计入在途的 M9-8A HTTPS/TLS 与 OAuth2），M9 已完成文件系统目录、S3 沙箱、REST 目录、时间旅行、v2 delete 读时合并、按 field id 的 schema 演化、流式 Parquet 投影与行组下推、目录浏览与命名空间列举、指标接入以及 5 张只读元数据表（`$snapshots` / `$refs` / `$history` / `$manifests` / `$files`）。在不纳入 Iceberg v1、嵌套类型与外部表写入的前提下，核实代码仍存在以下 4 项零成本可交付缺口：

1. **REST 目录缺少 `/v1/config` 前缀发现与显式 `prefix` 支持**：`crates/ferrolap-query/src/iceberg/rest.rs:600` 以 `format!("{}{path}", self.base)` 拼接请求，调用处传入的路径是 `/namespaces`（`:464`）、`/namespaces/{ns}/tables`（`:494`）与 `/namespaces/{ns}/tables/{tbl}`；`/v1` 来自 `base_uri` 本身（构造时只去掉末尾 `/`，`:398`；现有测试的 `base_uri` 均以 `/v1` 结尾，如 `:822`、`:846`）。客户端未按 Iceberg REST 规范请求 `GET /v1/config` 获取服务端下发的 `overrides.prefix` / `defaults.prefix`，也未在客户端路径中拼入前缀。遇到要求带前缀路由的 REST 目录服务时会全部 404。
2. **Iceberg v2 规范字符串形态的 `decimal(P,S)` 与 `fixed[L]` 解析缺失**：`crates/ferrolap-query/src/iceberg/meta.rs:639` 起的 `iceberg_type_to_arrow` 仅支持 JSON 对象形态 `{"type":"decimal","precision":P,"scale":S}` 与字面量 `"fixed"`，而 Iceberg v2 规范 JSON schema 标准编码为字符串 `"decimal(10, 2)"` 与 `"fixed[16]"`。当前代码会将这两种合法基本类型误判为 `ErrorKind::Unsupported`。
3. **虚拟元数据表不支持 `DESC` / `SHOW COLUMNS`**：`docs/design/m9-iceberg-slice-7.md:50` 暂缓了元数据表的列描述，目前 `DESC cat.ns.`tbl$snapshots`` 无法返回元数据表自身列定义。
4. **缺少 `$partitions` 只读元数据表**：`crates/ferrolap-query/src/iceberg/metadata_tables.rs:26` 已覆盖 `$snapshots` / `$refs` / `$history` / `$manifests` / `$files`，但按分区汇总活跃数据文件行数、文件数与字节数的 `$partitions` 尚未实现（`m9-iceberg-slice-7.md:49`）。

其余 M9 剩余项（REST 多级命名空间、`$entries` / `$all_data_files` / `$all_manifests`、外部表分布式扫描）暂缓至后续批次，见总览文档 §7。

---

## 2. 子切片 M9-9A：Iceberg REST 前缀发现、规范字面量类型、`$partitions` 与元数据表 `DESC`

- **负责角色**：查询引擎工程师
- **编号与名称**：**M9-9A** — Iceberg REST `/v1/config` 前缀发现、规范字面量类型（`decimal(P,S)` / `fixed[L]`）、元数据表 `DESC` / `SHOW COLUMNS` 与 `$partitions`
- **主责模块 / 文件**：
  - `crates/ferrolap-query/src/iceberg/rest.rs`（增加 `GET /v1/config` 懒加载前缀发现与进程内客户端缓存；按下文 §2.1 第 1 条的 `base_uri` 规则拼接 `/config` 与带 `prefix` 的 `/namespaces...`，不重复 `/v1`；当服务端 `/v1/config` 返回 404 时按规范降级为无前缀模式）
  - `crates/ferrolap-query/src/iceberg/meta.rs`（在 `iceberg_type_to_arrow` 中支持 Iceberg v2 规范字符串 `decimal(P, S)` 与 `fixed[L]` 解析，保留既有对象形态兼容；非法精度/标度/长度返回 `ErrorKind::InvalidArgument`）
  - `crates/ferrolap-query/src/iceberg/metadata_tables.rs`（在 `MetadataTableKind` 中新增 `Partitions` 变体与 `$partitions` 后缀识别；实现 `partitions_table` 按当前快照活跃数据文件的 `(spec_id, partition_json)` 聚合 `record_count` / `file_count` / `total_data_file_size_in_bytes` / `position_delete_record_count` / `position_delete_file_count` / `equality_delete_record_count` / `equality_delete_file_count`；提供按 `MetadataTableKind` 返回静态 Arrow `SchemaRef` 的函数供 `DESC` / `SHOW COLUMNS` 复用）
  - `crates/ferrolap-query/src/iceberg/mod.rs` 与 `crates/ferrolap-session/src/show.rs`（接入 `$partitions` 路由，并允许 `DESC` / `SHOW COLUMNS` 描述全部 6 张虚拟元数据表，不触发数据文件读取）
  - 测试：`crates/ferrolap-session/src/m9_9a_tests.rs`（新文件，覆盖本地文件系统与进程内 mock REST 服务端端到端验收）

### 2.1 接口与语义规格

1. **REST `/v1/config` 前缀发现**：
   - **`base_uri` 与 `/v1` 的拼接规则**：记 `base` 为去掉末尾 `/` 后的 `base_uri`，记 `root` 为 REST API 根：
     - `base` 的路径以 `/v1` 结尾（即 `base` 已含 `/v1`，与现有测试和文档示例一致）：`root = base`，不再追加 `/v1`。配置请求为 `{base}/config`，无前缀的命名空间请求为 `{base}/namespaces...`，带前缀时为 `{base}/{prefix}/namespaces...`。
     - `base` 的路径不以 `/v1` 结尾（含路径为空的情形）：`root = {base}/v1`。配置请求为 `{base}/v1/config`，无前缀的命名空间请求为 `{base}/v1/namespaces...`，带前缀时为 `{base}/v1/{prefix}/namespaces...`。
     - 判断只看路径最后一个分段是否恰为 `v1`（例如 `http://host/v10` 不算已含 `/v1`）。两种情形下都不会出现 `/v1/v1/...`。
     - 既有命名空间与表请求在 `base` 已含 `/v1` 时行为不变；`base` 不含 `/v1` 时，本切片按上述规则补上 `/v1`，使请求落到规范路径。
   - `IcebergRestClient` 首次访问命名空间/表接口前，向 `{root}/config`（携带已有的 `warehouse` 查询参数（若目录配置了 `warehouse`）与既有认证头）发起一次 `GET` 请求，结果缓存在客户端实例的 `tokio::sync::OnceCell<Option<String>>` 中。
   - 前缀提取优先级：`overrides.prefix` > `defaults.prefix` > 无前缀（`None`）。
   - 前缀归一化：去除首尾 `/`；若包含 `..`、空白、控制字符或非允许路径段，返回 `ErrorKind::InvalidArgument`；拼装路径时对非 `/` 分段做百分号编码，形成 `{root}/{prefix}/namespaces` 等路径（`root` 按上面的规则确定）。
   - 兼容性回退：若 `/v1/config` 返回 HTTP 404，视为无前缀旧式服务端并缓存 `None`，不报错；返回 401/403 返回 `ErrorKind::AccessDenied`，超时返回 `ErrorKind::Timeout`，响应体超 `REST_MAX_BODY_BYTES` 或非法 JSON 返回 `ErrorKind::InvalidArgument`。
2. **规范字符串类型解析**：
   - `decimal(P, S)`（允许逗号前后可选 ASCII 空格）：`1 <= P <= 38` 且 `0 <= S <= P`，映射为 `DataType::Decimal128(P, S)`；超出范围或无法解析整数返回 `ErrorKind::InvalidArgument`。
   - `fixed[L]`：`L >= 1`，映射为 `DataType::FixedSizeBinary(L)`（若 `L > i32::MAX` 或 `L == 0` 返回 `ErrorKind::InvalidArgument`）；既有不带长度的 `"fixed"` 保持映射 `DataType::Binary` 以向后兼容既有测试夹具。
   - 同步核对 `schema_evolution.rs` 中 `FixedSizeBinary` 列的读路径对齐与缺列 NULL 补值不误报 `Unsupported`。
3. **`$partitions` 只读元数据表**：
   - 路由后缀：大小写不敏感匹配 `$partitions`（与 `$snapshots` / `$files` 一致）；携带时间旅行子句（`VERSION AS OF` / `TIMESTAMP AS OF` / `FOR SYSTEM_TIME AS OF`）继续返回 `ErrorKind::Unsupported`。
   - 列定义（固定顺序，避免嵌套类型）：
     - `partition`（`Utf8`，不可空；按当前 `partition_spec` 字段名排序的紧凑 JSON 对象，无分区表为 `"{}"`）
     - `spec_id`（`Int32`，不可空）
     - `record_count`（`Int64`，不可空；仅计入活跃 `Data` 文件）
     - `file_count`（`Int32`，不可空；活跃 `Data` 文件数）
     - `total_data_file_size_in_bytes`（`Int64`，不可空；活跃 `Data` 文件字节数之和）
     - `position_delete_record_count`（`Int64`，不可空）
     - `position_delete_file_count`（`Int32`，不可空）
     - `equality_delete_record_count`（`Int64`，不可空）
     - `equality_delete_file_count`（`Int32`，不可空）
   - 行序确定性：按 `(spec_id, partition)` 字典序升序输出，便于精确断言；空快照或空 `manifest_list`（在本地沙箱空路径校验前直接短路）返回 0 行。
4. **虚拟元数据表 `DESC` / `SHOW COLUMNS`**：
   - 对 `<catalog>.<ns>.<table>$<kind>`（含 `USE <catalog>.<ns>` 后的一段名）执行 `DESC` / `DESCRIBE` / `SHOW COLUMNS` 时，先校验目录、命名空间与基础表存在（不存在分别返回 `ErrorKind::DatabaseNotFound` / `ErrorKind::TableNotFound`），随后直接按 `MetadataTableKind` 的静态 Arrow Schema 返回列信息，不读取任何数据文件或 manifest。

### 2.2 错误类别（`ErrorKind`）

| 场景 | `ErrorKind` |
| --- | --- |
| `/v1/config` 鉴权失败（401 / 403） | `ErrorKind::AccessDenied` |
| `/v1/config` 超时 | `ErrorKind::Timeout` |
| `/v1/config` 非法 JSON、超大小上限或非法 `prefix`（含 `..` / 控制字符） | `ErrorKind::InvalidArgument` |
| `decimal(P,S)` 精度/标度越界或 `fixed[L]` 长度非法（`L == 0`） | `ErrorKind::InvalidArgument` |
| 对 `$partitions` 使用时间旅行子句 | `ErrorKind::Unsupported` |
| 目录 / 命名空间 / 基础表不存在 | `ErrorKind::DatabaseNotFound` / `ErrorKind::TableNotFound` |
| 沙箱路径越界 | `ErrorKind::InvalidArgument` |

### 2.3 不触碰项（非目标）

- 不实现 Iceberg v1 格式支持、嵌套类型（`list` / `map` / `struct`）与外部表写入。
- 不实现 REST 多级命名空间（保持 `browse.rs:389` 的 `ErrorKind::Unsupported` 规则）。
- 不实现 `$entries`、`$all_data_files`、`$all_manifests` 元数据表。
- 不新增全局配置键，不修改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`。

### 2.4 文件触点与在途合入顺序

- **与在途 M9-8A 的顺序**：M9-9A 与 M9-8A 均修改 `crates/ferrolap-query/src/iceberg/rest.rs` 与 `crates/ferrolap-query/src/iceberg/mod.rs`（M9-8A 评审所列 HEAD 为 `4988500`，工作树当前 HEAD 为 `365bf67`）。建议 **M9-8A 先合入 `main` 后再开 M9-9A**（或先基于 `main` 完成 `meta.rs` / `metadata_tables.rs` / `show.rs`，待 M9-8A 合入后把 `main` merge 进 M9-9A 分支接入 `rest.rs`，只追加新提交）。
- **与 S1-L8 / S1-P2 的触点**：`crates/ferrolap-session/src/show.rs` 与 S1-L8（`SHOW LOAD`）、S1-P2（`SHOW COMPUTE NODES`）同文件；后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 2.5 验收标准

1. **REST `/v1/config` 前缀发现**：进程内 mock REST 服务端在 `/v1/config` 返回 `{"overrides":{"prefix":"tenant_a/catalog_1"}}` 时，`SHOW DATABASES FROM`、`SHOW TABLES` 与 `SELECT` 均命中 `/v1/tenant_a/catalog_1/namespaces...`，且同一客户端多次查询只请求一次 `/v1/config`。分别用 `base_uri = http://<addr>/v1` 与 `base_uri = http://<addr>` 运行，两者请求路径一致，且 mock 服务端记录的请求中不出现 `/v1/v1/`；当 `/v1/config` 返回 404 时自动回退无前缀路径正常查询；当 `prefix` 含 `../escape` 时返回 `ErrorKind::InvalidArgument`。
2. **规范字符串类型**：包含 `"decimal(10, 2)"` 与 `"fixed[16]"` 列的 Iceberg v2 表可被 `DESC` 与 `SELECT` 正常读取并返回精确值；`"decimal(39, 2)"`、`"decimal(5, 6)"`、`"fixed[0]"` 返回 `ErrorKind::InvalidArgument`。
3. **`$partitions` 元数据表**：多分区表（含活跃数据文件、`DELETED` 条目、position delete 与 equality delete 文件，以及 schema/spec 演化后的双 `spec_id`）查询 `<table>$partitions` 返回按 `(spec_id, partition)` 排序的准确汇总，`DELETED` 文件不计入；无分区表与空快照表行为符合规格；带 `VERSION AS OF` 返回 `ErrorKind::Unsupported`。
4. **元数据表 `DESC` / `SHOW COLUMNS`**：对全部 6 张元数据表（`$snapshots` / `$refs` / `$history` / `$manifests` / `$files` / `$partitions`）执行 `DESC` 与 `SHOW COLUMNS` 均返回与 `SELECT` 一致的列名、类型和可空性；基础表不存在时返回 `ErrorKind::TableNotFound`。

---

## 3. 架构裁定

1. **REST `/v1/config` 降级策略（已裁定）**：404 视为无前缀服务端兼容回退，非 404 错误严格按对应 `ErrorKind` 上抛，不静默忽略鉴权或网络故障；前缀发现结果按客户端实例缓存，不引入新的全局配置键。
2. **`fixed[L]` Arrow 映射（已裁定）**：带长度的 `"fixed[L]"` 映射为 `DataType::FixedSizeBinary(L)`，保留无长度 `"fixed"` 映射 `DataType::Binary` 以兼容既有测试。
3. **`$partitions` 扁平化表示（已裁定）**：延续 M9-7A 规则，不引入嵌套 `Struct` 列，`partition` 以按字段名排序的紧凑 JSON 文本输出，按 `(spec_id, partition)` 升序排列保证结果确定性。
