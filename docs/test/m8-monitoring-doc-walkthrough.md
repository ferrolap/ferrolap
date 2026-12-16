# M8 监控文档可执行性核对记录

> 本记录只核对 \`docs/ops/monitoring.md\` 在本机能否按原文执行，以及文档所述行为与实测是否一致。本记录不表示 M8 通过，也不表示软件已发布。本文面向阶段 0，软件尚未发布。

## 1. 范围与环境

- 被核对文档：\`docs/ops/monitoring.md\`（监控），取自本次基线。
- 基线：\`origin/main\` 的 \`0c736f04f848ec3ea64ffce823602315f13e7569\`（#177）。核对前先 \`git fetch origin\`，确认 \`origin/main\` 就是该提交。
- 分支：\`m8-monitoring-doc-walkthrough\`，从上述基线新建。
- 核对时间：2026-12-16 17:06 至 17:40（北京时间，UTC+8）。
- 操作系统：Debian 13（trixie），x86_64。
- 工具链：\`rust-toolchain.toml\` 指定 Rust 1.100.0，本机 \`rustc 1.100.0\`，一致。
- 构建：在本工作树执行 \`cargo build --release --bin ferrolapd\`，通过 \`CARGO_TARGET_DIR\` 把产物放到仓库外的 \`/workspace\` 下。下文用 \`<bin>\` 表示该产物。
- 运行数据、各用例配置和日志都放在仓库外的 \`/workspace\` 下。各用例从示例配置 \`conf/ferrolap.toml\` 复制，只把 \`storage.data_dir\` 改为仓库外的新空目录，并把端口改为未占用的本地回环端口（主要用 18030/19030 与 18033/19033）。只有核对默认端口的用例省略了端口配置，使用默认的 8030/9030。
- MySQL 客户端：使用官方 MySQL 客户端 8.4.13，命令形如 \`mysql --ssl-mode=DISABLED -h127.0.0.1 -P<端口> -uroot\`。
- 本机原有的其他 \`ferrolapd\` 进程没有被停止或改动；本次只停止自己启动的实例。
- 本次没有修改监控文档和代码，只新增本记录。

判定口径：**一致**表示实测结果与文档原文相符；**不一致**表示实测结果与文档原文有出入；**未核对**表示文档写了但本次没有跑到，不视为通过。文档未写明、但实测观察到的现象单独列为“补充观察”，不算不一致。

## 2. 逐项核对

### 2.1 刮取路径、状态码与 \`Content-Type\`（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “路径：\`GET /metrics\`（也接受 \`HEAD\`）”“成功状态码：\`200\`”“\`Content-Type\`：\`text/plain; version=0.0.4; charset=utf-8\`”“正文：Prometheus **文本**格式” |
| 实际结果 | \`GET /metrics\` 返回 \`200\`，响应头 \`content-type: text/plain; version=0.0.4; charset=utf-8\`，正文为逐行的 Prometheus 文本样本。\`HEAD /metrics\` 返回 \`200\`，\`Content-Type\` 与 \`Content-Length\` 和 \`GET\` 相同，没有正文。 |
| 是否一致 | 一致 |

### 2.2 端口（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “端口：与 HTTP 共用 \`http.port\`，默认 **8030**”“示例（默认回环监听）：\`curl -i "http://127.0.0.1:8030/metrics"\`” |
| 实际结果 | 从示例配置中删去两处 \`port\` 后启动，标准输出为 \`http listening 127.0.0.1:8030\`。按示例原文执行 \`curl -i "http://127.0.0.1:8030/metrics"\`，返回 \`200\` 和上述 \`Content-Type\`。其余用例把 \`http.port\` 改为其他值后，\`/metrics\` 随之出现在改后的 HTTP 端口上。 |
| 是否一致 | 一致 |

### 2.3 不鉴权（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “鉴权：**无**。能访问该 HTTP 地址即可读取指标”“\`GET /api/health\` 与 \`GET /metrics\` 都不鉴权” |
| 实际结果 | 不带凭据请求 \`/metrics\` 返回 \`200\`；带错误口令 \`-u root:wrong\` 请求 \`/metrics\` 也返回 \`200\`。不带凭据请求 \`/api/health\` 返回 \`200\`，JSON 中 \`status\` 为 \`ok\`、\`ready\` 为 \`true\`。同一实例上，带错误口令的 Stream Load 请求返回 \`401\`。 |
| 是否一致 | 一致 |

### 2.4 非回环监听时的指标暴露（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “把 \`listen_host\` 改到非回环时，指标也会对能访问该地址的客户端开放。” |
| 实际结果 | \`listen_host = "0.0.0.0"\` 且 \`root\` 为空口令时，启动被拒绝：\`ferrolapd: access denied: refusing to start: user "root" has an empty password and listen_host 0.0.0.0 is not loopback\`，退出码 1。给 \`root\` 设置非空口令后以 \`0.0.0.0\` 启动，从本机非回环地址 \`172.30.0.2:18034\` 不带凭据请求 \`/metrics\`，返回 \`200\` 和指标正文。 |
| 是否一致 | 一致 |

### 2.5 其他方法（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`POST\` / \`PUT\` \`/metrics\` 返回 **405**，\`Allow: GET,HEAD\`。” |
| 实际结果 | \`POST\` 与 \`PUT\` 都返回 \`405 Method Not Allowed\`，响应头 \`allow: GET,HEAD\`，正文为空。另外 \`DELETE\` 也返回同样的 405。 |
| 是否一致 | 一致 |

### 2.6 \`# HELP\`、\`# TYPE\`、\`process_*\` 与 \`ferrolap_build_info\`（§1、§5）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “当前实现**没有** \`# HELP\` 行。部分系列带 \`# TYPE\`（暂存 GC、表头 gauge、按表 GC、连接 / 查询 / 导入 / Compaction）；快照缓存与 Parquet 元数据缓存系列目前**只有样本行、没有** \`# TYPE\`。”“**没有** \`process_*\` 系列，也**没有** \`ferrolap_build_info\`。” |
| 实际结果 | 所有刮取结果中 \`# HELP\` 行数为 0。带 \`# TYPE\` 的系列为：暂存 GC 六个系列、\`ferrolap_table_files\`、\`ferrolap_table_manifests\`、按表 GC 七个系列、连接三个系列、\`ferrolap_queries_total\`、\`ferrolap_query_duration_seconds\`、导入七个系列、Compaction 两个系列。九个快照缓存与 Parquet 元数据缓存系列只有样本行，没有 \`# TYPE\`。没有 \`process_\` 开头的系列，也没有 \`ferrolap_build_info\`。 |
| 是否一致 | 一致 |

### 2.7 刮取不加载 Snapshot（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “刮取**不会**为了填指标去加载 Snapshot。” |
| 实际结果 | 间接观察：重启后、对已有表 \`demo.t\` 做任何写入之前，\`ferrolap_table_files\` / \`ferrolap_table_manifests\` 没有该表的样本，即使此时已多次刮取，并对该表执行过 \`SELECT count(*)\`；对该表再写入一行后才出现样本。连续刮取三次前后，各缓存系列的命中、未命中和条目数都没有变化。代码中 \`/metrics\` 的处理只拼接已在内存中维护的系列。 |
| 是否一致 | 一致（间接观察与代码相符，没有直接观测内部是否读取 Snapshot） |

### 2.8 连接指标（§2.1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_connections\`：gauge，\`protocol\`=\`mysql\` / \`http\`，当前 TCP 连接数（不是按请求计）”“\`ferrolap_connections_accepted_total\`：counter，\`protocol\`”“\`ferrolap_connections_rejected_total\`：counter，\`protocol\`，\`reason\`=\`access_denied\` / \`limit\` / \`closing\` / \`invalid\`” |
| 实际结果 | 三个系列都出现，\`# TYPE\` 分别为 gauge、counter、counter。空闲时 \`ferrolap_connections{protocol="mysql"} 0\`。保持两个到 MySQL 端口的 TCP 连接期间为 \`2\`，连接关闭后回到 \`0\`；\`ss\` 同时显示的已建立连接数与之相同。刮取本身使 \`ferrolap_connections{protocol="http"}\` 为 \`1\`。\`ferrolap_connections_accepted_total\` 随连接增加。用错误口令连接一次后，\`ferrolap_connections_rejected_total{protocol="mysql",reason="access_denied"}\` 从 0 变为 1。\`reason\` 为 \`limit\`、\`closing\`、\`invalid\` 的组合都输出了 0 样本。 |
| 是否一致 | 一致（\`limit\`、\`closing\`、\`invalid\` 三种拒绝原因只确认了输出 0 样本，未构造触发） |

### 2.9 查询计数与直方图（§2.1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_queries_total\`：counter，\`protocol\`，\`stmt_kind\`=\`select\` / \`insert\` / \`ddl\` / \`other\`，\`status\`=\`ok\` / \`error\` / \`cancelled\` / \`timeout\`”“\`ferrolap_query_duration_seconds\`：histogram，\`stmt_kind\`”“本地实测：MySQL 协议上的 DDL / \`INSERT\` / \`SELECT\` 会使对应 \`ferrolap_queries_total{protocol="mysql",...}\` 增加；\`protocol="http"\` 的查询计数保持 0。直方图桶上界为 \`0.005\`、\`0.01\`、\`0.025\`、\`0.05\`、\`0.1\`、\`0.25\`、\`0.5\`、\`1\`、\`2.5\`、\`5\`、\`10\`、\`30\`、\`60\`、\`120\`、\`300\`、\`600\` 秒，以及 \`+Inf\`。”“QPS 用 \`rate(ferrolap_queries_total[...])\` 计算，**没有**单独的 QPS gauge。” |
| 实际结果 | 执行 \`CREATE DATABASE\`、\`CREATE TABLE\` 后 \`stmt_kind="ddl",status="ok"\` 增加；两次 \`INSERT\` 后 \`stmt_kind="insert",status="ok"\` 增加 2；\`SELECT\` 成功与失败分别计入 \`status="ok"\` 与 \`status="error"\`；\`SHOW DATABASES\` 计入 \`stmt_kind="other",status="ok"\`。执行过 Stream Load 与 HTTP 手动 Compaction 后，所有 \`protocol="http"\` 的查询计数仍为 0。直方图按 \`stmt_kind\` 输出 \`_bucket\`、\`_sum\`、\`_count\`，桶上界与文档列出的完全相同。输出中没有 QPS 系列。 |
| 是否一致 | 一致（\`cancelled\` 与 \`timeout\` 两种状态只确认了输出 0 样本，未构造触发） |

### 2.10 导入指标（§2.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_load_requests_total\`：counter，\`job_kind\`=\`stream_load\` / \`insert\` / \`files\`，\`status\`=\`success\` / \`fail\` / \`label_exists\` / \`resource_exhausted\`”“\`ferrolap_load_rows_total\` / \`_filtered_rows_total\` / \`_null_converted_rows_total\` / \`_bytes_total\`：counter，\`job_kind\`，行数与字节累计（会输出；当前实现下 SQL \`INSERT\` 后行数 / 字节仍可为 0）”“\`ferrolap_load_in_flight\`：gauge，\`job_kind\`”“\`ferrolap_load_duration_seconds\`：histogram，\`job_kind\`，\`phase\`=\`read\` / \`write\` / \`commit\`”“\`ferrolap_load_timeout_clamped_total\`：counter，无标签”“SQL \`INSERT\` 计入 \`job_kind="insert"\`；HTTP Stream Load 计入 \`job_kind="stream_load"\`。本地实测：两次成功 \`INSERT\` 后 \`ferrolap_load_requests_total{job_kind="insert",status="success"}\` 为 2，同时 \`ferrolap_load_rows_total{job_kind="insert"}\` 与 \`ferrolap_load_bytes_total{job_kind="insert"}\` 仍为 0。” |
| 实际结果 | 上列系列全部出现，标签组合与文档一致，\`ferrolap_load_requests_total\` 为三种 \`job_kind\` 与四种 \`status\` 的全部组合输出了样本。两次成功 \`INSERT\` 后 \`ferrolap_load_requests_total{job_kind="insert",status="success"}\` 为 2，\`ferrolap_load_rows_total{job_kind="insert"}\` 与 \`ferrolap_load_bytes_total{job_kind="insert"}\` 仍为 0。一次成功的 Stream Load（写入 2 行）后 \`job_kind="stream_load",status="success"\` 为 1；用相同 Label 再发一次，返回 \`Label Already Exists\`，\`status="label_exists"\` 为 1；失败的 Stream Load 计入 \`status="fail"\`。带 \`timeout: 99999\` 的 Stream Load 响应中提示被截断到 1800s，\`ferrolap_load_timeout_clamped_total\` 从 0 变为 1。一次成功的 \`INSERT ... SELECT ... FROM FILES(...)\` 计入 \`job_kind="insert"\`。\`status="resource_exhausted"\` 与 \`job_kind="files"\` 的各组合都输出 0 样本。 |
| 是否一致 | 一致（\`resource_exhausted\` 与 \`job_kind="files"\` 只确认了输出 0 样本） |

补充：成功的 Stream Load 之后，\`ferrolap_load_rows_total{job_kind="stream_load"}\` 与 \`ferrolap_load_bytes_total{job_kind="stream_load"}\` 也为 0；\`ferrolap_load_duration_seconds_count\` 在各 \`job_kind\` 与 \`phase\` 组合上也都为 0。文档只说这些系列“会输出”，并只对 SQL \`INSERT\` 说明可为 0，因此不算不一致。

### 2.11 Compaction 指标（§2.2、§5）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_compaction_requests_total\`：counter，\`kind\`=\`data\` / \`manifest_merge\`，\`status\`=\`started\` / \`already_running\` / \`success\` / \`fail\`”“\`ferrolap_compaction_in_flight\`：gauge，\`kind\`”“手动数据 Compaction（SQL \`ADMIN COMPACT TABLE\` 或 HTTP \`POST /api/{db}/{table}/_compact\`）记入 \`kind="data"\`。没有可合并文件时立即结果为 \`success\`（本地实测两次手动触发后 \`ferrolap_compaction_requests_total{kind="data",status="success"}\` 为 2），\`ferrolap_compaction_in_flight\` 不增加。已启动的任务会使 \`ferrolap_compaction_in_flight{kind="data"}\` 加 1，结束时减 1，并再记一次 \`success\` 或 \`fail\`。” |
| 实际结果 | 两个系列都出现，标签组合与文档一致。对只有少量文件的表执行两次 SQL \`ADMIN COMPACT TABLE\` 和一次 HTTP \`POST .../_compact\`，三次都返回 \`no compaction needed\`，之后 \`kind="data",status="success"\` 为 3，\`ferrolap_compaction_in_flight\` 保持 0。对约 8900 个文件的表执行一次 SQL \`ADMIN COMPACT TABLE\`，返回 \`STARTED\`；随后 \`kind="data",status="started"\` 为 1，\`ferrolap_compaction_in_flight{kind="data"}\` 为 1，\`ferrolap_table_files\` 持续下降；结束后 \`in_flight\` 回到 0，\`kind="data",status="success"\` 变为 1，文件数降为 12。 |
| 是否一致 | 一致（\`already_running\`、\`fail\` 与 \`kind="manifest_merge"\` 只确认了输出 0 样本） |

### 2.12 缓存与表头指标（§2.3）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_snapshot_cache_hits\` / \`_misses\` / \`_entries\` / \`_capacity\`”“\`ferrolap_parquet_metadata_cache_key_lookup_hits\` / \`_key_lookup_misses\` / \`_entries\` / \`_used_bytes\` / \`_capacity_bytes\`”“\`ferrolap_table_files\`：gauge，\`table_id\`，当前表头所指 Snapshot 的可见文件数”“\`ferrolap_table_manifests\`：gauge，\`table_id\`”“\`table_id\` 是表内部数字 ID 的十进制字符串。无表时仍输出 \`# TYPE ferrolap_table_files\` / \`ferrolap_table_manifests\`，但没有带标签的样本。本地实测：建表并写入后出现 \`ferrolap_table_files{table_id="1"}\` 与 \`ferrolap_table_manifests{table_id="1"}\`。”“缓存容量默认来自配置：\`storage.cache.snapshot_cache_entries\`（默认 1024）、\`storage.cache.metadata_cache_size\`（默认 \`512MB\`，对应 \`ferrolap_parquet_metadata_cache_capacity_bytes\`）。” |
| 实际结果 | 九个缓存系列都出现。默认配置下 \`ferrolap_snapshot_cache_capacity 1024\`、\`ferrolap_parquet_metadata_cache_capacity_bytes 536870912\`；改为 \`snapshot_cache_entries = 7\`、\`metadata_cache_size = "64MB"\` 后分别为 \`7\` 与 \`67108864\`。新建空数据目录启动后，只有两行 \`# TYPE\`，没有带 \`table_id\` 的样本。建表并两次 \`INSERT\` 后出现 \`ferrolap_table_files{table_id="1"} 2\` 与 \`ferrolap_table_manifests{table_id="1"} 2\`；之后每次写入都会增加。新建表并写入后出现 \`table_id="3"\` 的样本，\`DROP\` 该表后其样本消失。 |
| 是否一致 | 一致 |

### 2.13 暂存 GC（§3.1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_staging_gc_scanned_total\` / \`_deleted_total\` / \`_retained_total\` / \`_failed_total\` / \`_rounds_skipped_total\`”“\`ferrolap_staging_gc_last_run_timestamp_seconds\`：gauge，最近一次**完成收集**的 Unix 秒；跳过的轮次不更新；从未完成过为 0”“这些系列在 memory 后端或尚未有可清理对象时也会输出，计数可为 0。进程启动恢复路径会先跑一轮暂存孤儿收集；此后后台循环的间隔为 **24 小时**（代码常量，不是配置项）。本地实测：启动后即可看到上述六个样本，且 \`ferrolap_staging_gc_last_run_timestamp_seconds\` 为非 0。” |
| 实际结果 | \`local\` 后端启动后六个系列都有样本，计数为 0，\`last_run\` 为 \`1797412097\`（非 0，对应启动时刻）。省略 \`storage.backend\`（memory 后端）启动时，六个系列同样输出，计数为 0，但 \`last_run\` 为 \`0\`。代码中后台循环间隔常量为 24 小时。 |
| 是否一致 | 一致（24 小时间隔只看了代码，没有等待验证；“跳过的轮次不更新”未核对） |

### 2.14 按表 GC（§3.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`ferrolap_gc_retained_snapshots\` / \`_live_manifests\` / \`_live_files\` / \`_orphan_files\` / \`_orphan_bytes\` / \`_last_success_timestamp_seconds\` / \`_delete_failures_total\`，均为 \`table_id\` 标签”“**始终**输出上述系列的 \`# TYPE\`；某表尚无成功样本时，没有带 \`table_id\` 的行。”“后台按表 GC 在启动后**立即**跑一轮，然后每隔 **24 小时**再跑（代码常量，不是配置项）。若表是在首轮之后才创建的，需要等到下一轮才会出现该表的 \`ferrolap_gc_*\` 样本。”“\`ferrolap_table_files\` / \`ferrolap_table_manifests\` 在提交发布与 \`DROP\` 时维护；\`ferrolap_gc_*\` 只在按表 GC 成功路径更新。” |
| 实际结果 | 新建空数据目录启动后，七个系列都有 \`# TYPE\`，没有带 \`table_id\` 的行。建表、写入、\`DROP\` 之后仍没有带 \`table_id\` 的行。重启后，启动时已存在的表出现了七个系列的 \`table_id\` 样本；重启后新建并写入的表只有 \`ferrolap_table_files\` / \`ferrolap_table_manifests\` 样本，没有 \`ferrolap_gc_*\` 样本。代码中后台循环间隔常量为 24 小时。 |
| 是否一致 | 一致（24 小时间隔只看了代码；没有等到下一轮观察新表样本出现） |

### 2.15 GC 相关配置键（§3.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “\`storage.snapshot_retention\`：\`24h\`”“\`storage.orphan_grace_period\`：\`1h\`”“\`storage.gc_clock_skew_margin\`：\`5m\`”“示例见 \`conf/ferrolap.toml\`” |
| 实际结果 | \`conf/ferrolap.toml\` 中三个键都存在，值分别为 \`"24h"\`、\`"1h"\`、\`"5m"\`。 |
| 是否一致 | 一致（只核对了配置文件中的键和值，没有验证它们对 GC 行为的作用） |

### 2.16 文件数上限（§4）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “默认上限：\`10_000\`”“配置文件：示例配置里 \`max_files_per_table\` **被注释为尚未对用户开放**；改 \`conf/ferrolap.toml\` **不能**覆盖该上限”“观测：看 \`ferrolap_table_files{table_id="..."}\`”“触发后果：打开 writer / 写入中 / 提交前都会检查；失败信息含 \`max_files_per_table\` 与「enable Compaction or load in larger batches」”“Manifest 个数由 \`storage.compaction.max_manifests\`（默认 64）单独限制，**不占用**文件数上限” |
| 实际结果 | \`conf/ferrolap.toml\` 中该键以注释形式出现，注释写明本阶段不开放。取消注释并写成 \`max_files_per_table = 5\` 后可以正常启动；连续单行 \`INSERT\` 后 \`ferrolap_table_files\` 超过 5，一直增长到 8、208 以及数千，没有被限制在 5。写成 \`max_files_per_table = "abc"\` 也能正常启动。代码中的默认值为 \`10_000\`，失败信息包含文档所述文字。文件数增长到数千时，\`ferrolap_table_manifests\` 保持在 64 至 66 之间，与文件数明显不同。 |
| 是否一致 | 已核对部分一致：配置不能覆盖上限、用 \`ferrolap_table_files\` 观测、Manifest 数与文件数分开，均与文档相符。 |
| 未核对 | 默认上限 10_000 本身，以及超过上限后的错误和 \`resource_exhausted\` 计数。原因：连续单行 \`INSERT\` 使该实例内存持续增长，文件数约 8900 时本机可用内存已不足 1 GB，为避免触发内存耗尽而停止了写入，没有写到上限。 |

### 2.17 文件数压力下的 Compaction（§4）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “需要归并时，用 SQL \`ADMIN COMPACT TABLE\` 或 HTTP \`POST /api/{db}/{table}/_compact\` 手动触发；或将 \`storage.compaction.enabled\` 设为 \`true\` 开启后台自动数据 Compaction（默认 \`false\`）。”“用 \`ferrolap_compaction_requests_total\` / \`ferrolap_compaction_in_flight\` 确认触发与在途任务。” |
| 实际结果 | \`conf/ferrolap.toml\` 中 \`enabled = false\`。对约 8900 个文件的表用 SQL 手动触发后，Compaction 指标显示 \`started\` 与在途任务，文件数从约 8900 降到 12（见 2.11）。 |
| 是否一致 | 一致（\`enabled = true\` 的后台自动 Compaction 未核对） |

### 2.18 实测摘要中的指标名清单（§5）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | §5 表格各项，以及“实际出现过的指标名”清单。 |
| 实际结果 | 状态码、\`Content-Type\`、无 \`# HELP\`、无 \`process_*\`、无 \`ferrolap_build_info\`、暂存 GC 六个系列、表头样本、按表 GC 的 \`# TYPE\`、无可合并文件时的手动 Compaction，均与 §5 表格相符。本次输出中出现的指标名（含直方图的 \`_bucket\` / \`_sum\` / \`_count\`）与清单逐项相同，没有多出或缺少的名字。 |
| 是否一致 | 一致 |

## 3. 汇总

| 编号 | 核对项 | 结论 |
| --- | --- | --- |
| 2.1 | 路径、状态码、\`Content-Type\`、正文格式 | 一致 |
| 2.2 | 端口与默认 8030 | 一致 |
| 2.3 | 不鉴权 | 一致 |
| 2.4 | 非回环监听时的指标暴露 | 一致 |
| 2.5 | \`POST\` / \`PUT\` 返回 405 | 一致 |
| 2.6 | \`# HELP\`、\`# TYPE\`、\`process_*\`、\`ferrolap_build_info\` | 一致 |
| 2.7 | 刮取不加载 Snapshot | 一致（间接观察） |
| 2.8 | 连接指标 | 一致 |
| 2.9 | 查询计数与直方图 | 一致 |
| 2.10 | 导入指标 | 一致 |
| 2.11 | Compaction 指标 | 一致 |
| 2.12 | 缓存与表头指标 | 一致 |
| 2.13 | 暂存 GC | 一致（间隔只看代码） |
| 2.14 | 按表 GC | 一致（间隔只看代码） |
| 2.15 | GC 相关配置键 | 一致 |
| 2.16 | 文件数上限 | 已核对部分一致；上限触发未核对 |
| 2.17 | 文件数压力下的 Compaction | 一致 |
| 2.18 | 实测摘要 | 一致 |

不一致项：无。

未核对项：

1. 文件数达到默认上限 10_000 后写入失败的错误信息和 \`resource_exhausted\` 计数（因内存压力提前停止）。
2. 拒绝连接原因 \`limit\`、\`closing\`、\`invalid\`，查询状态 \`cancelled\`、\`timeout\`，导入状态 \`resource_exhausted\`，Compaction 状态 \`already_running\`、\`fail\` 和 \`kind="manifest_merge"\`：只确认输出了 0 样本，没有构造触发。
3. 暂存 GC 与按表 GC 的 24 小时后台间隔（只看了代码），以及暂存 GC 跳过轮次不更新 \`last_run\`。
4. \`storage.compaction.enabled = true\` 时的后台自动数据 Compaction。
5. GC 相关三个配置键对 GC 行为的实际作用。

补充观察（文档未写明，不算不一致）：

1. 成功的 Stream Load 之后，\`stream_load\` 的行数、字节累计以及 \`ferrolap_load_duration_seconds\` 的计数仍为 0。
2. 省略 \`storage.backend\` 的 memory 后端启动后，暂存 GC 六个系列输出，但 \`last_run\` 为 0。
3. 重启后，已有表的 \`ferrolap_table_files\` / \`ferrolap_table_manifests\` 样本不会立即出现，要等该表下一次写入后才出现；同一时刻按表 GC 系列已有该表样本。
4. \`DELETE /metrics\` 与 \`POST\` / \`PUT\` 一样返回 405 和 \`allow: GET,HEAD\`。
5. \`listen_host = "0.0.0.0"\` 且 \`root\` 为空口令时，进程拒绝启动。

本次没有修改监控文档和代码。本记录不表示 M8 通过，也不表示软件已发布。
