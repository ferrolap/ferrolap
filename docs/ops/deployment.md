---
title: 单机部署
lang: zh
status: draft
owner: 运维与发布工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 单机部署

> 本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。适用于里程碑 M8 及之后已合入 `main` 的部署与配置，只描述当前代码与示例配置中确实存在的行为。尚未实现、计划提供的能力标为「规划中」。本文不表示 M8 通过，也不表示软件已发布。

本文说明如何在一台机器上以单个 `ferrolapd` 进程部署 Ferrolap：构建与启动、配置项、环境变量、数据目录，以及安全注意事项。

## 1. 安全警告

> **警告：MySQL 协议端口和 HTTP 端口不提供 TLS。不要把 Ferrolap 直接暴露到不可信网络。**

- **没有 TLS。** MySQL 协议端口和 HTTP 端口都只接受明文连接。MySQL 客户端请关闭 TLS（例如 `mysql` 客户端使用 `--ssl-mode=DISABLED`），见[连接 Ferrolap](../user-guide/connect.md)。
- **默认只监听回环地址。** `server.listen_host` 默认为 `127.0.0.1`。MySQL 协议端口（`mysql.port`，默认 9030）和 HTTP 端口（`http.port`，默认 8030）都绑定在这一个地址上，没有单独的监听地址配置。
- **默认账户没有密码。** 示例配置中的 `root` 账户 `password_sha1 = ""`，表示空密码。配置中没有名为 `root` 的账户时，服务端会补一个空密码的隐式 `root`。
- **空密码账户与非回环监听不能同时存在。** 任一账户（含隐式 `root`）的 `password_sha1` 为空，且 `server.listen_host` 不是回环地址时，`ferrolapd` 拒绝启动，并在标准错误输出：

  ```text
  ferrolapd: access denied: refusing to start: user "root" has an empty password and listen_host 0.0.0.0 is not loopback
  ```

  此时不会创建数据目录。回环地址按 `127.0.0.0/8` 与 `::1` 判断。
- **`listen_host` 必须是 IP 字面量。** 主机名（例如 `localhost`）不会被解析，启动时报 `listen_host "localhost" is not an IP address`。
- **HTTP 接口没有独立的访问控制开关。** `GET /api/health` 与 `GET /metrics` 不需要认证；Stream Load、导入错误日志与 Compaction 入口按 HTTP Basic 认证校验同一组账户。HTTP 与 MySQL 协议共用 `listen_host`，因此改为非回环监听时，健康检查和指标也会对能访问该地址的客户端开放。

如确需从其他机器访问，请先为**所有**账户设置非空密码，只把 `listen_host` 改到受信任的内网地址，并用防火墙或安全组限制来源。当前不建议生产使用。

## 2. 构建与启动

### 2.1 构建

使用仓库 `rust-toolchain.toml` 指定的工具链（Rust 1.100.0）：

```bash
cargo build --release --bin ferrolapd
```

产物为 `target/release/ferrolapd`。

### 2.2 启动

`ferrolapd` 必须通过 `--config` 指定配置文件才会启动服务。仓库提供示例配置 `conf/ferrolap.toml`：

```bash
ferrolapd --config conf/ferrolap.toml
```

不带 `--config` 运行时，`ferrolapd` 只打印版本号后退出，不监听任何端口。可用的命令行选项只有 `--config <PATH>`、`--help`（短选项 `-h`）和 `--version`（短选项 `-V`）。

以示例配置启动成功时，标准输出依次出现：

```text
http listening 127.0.0.1:8030
ferrolapd 0.1.0
config ok (mysql); listen 127.0.0.1
mysql listening 127.0.0.1:9030
ferrolapd ready
```

若省略 `storage.backend`，标准错误会提示：

```text
WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失
```

启动失败时，错误写到标准错误，进程以退出码 1 结束。

### 2.3 验证

```bash
curl -i http://127.0.0.1:8030/api/health
```

就绪时返回 HTTP 200，响应体形如：

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

启动中或关闭中返回 503，`status` 分别为 `starting` 或 `shutting_down`。`GET /metrics` 在同一 HTTP 端口以 Prometheus 文本格式输出指标。

用 MySQL 客户端连接（示例配置中的 `root` 为空密码）：

```bash
mysql --protocol=TCP --host=127.0.0.1 --port=9030 --user=root --ssl-mode=DISABLED -e 'SELECT 1'
```

### 2.4 停止

向 `ferrolapd` 发送 SIGTERM 或 SIGINT（Ctrl+C）。进程停止接受新连接，按顺序关闭会话、引擎、存储和元数据，最后释放数据目录锁后退出。

## 3. 配置文件

配置文件为 TOML。除特别说明外，省略的键使用下表中的默认值。顶层各段和 `[server]`、`[mysql]`、`[http]`、`[storage]`、`[query]` 中未识别的键会被忽略；`[storage.s3]`、`[storage.cache]`、`[storage.compaction]` 中的未知键会导致加载失败。

当前版本**不支持用环境变量覆盖任何配置键**，所有配置只能写在配置文件中。环境变量 `FERROLAP_MASTER_KEY` 不是配置键的覆盖，而是 Secret 主密钥的来源之一，见第 3.8 节和第 4 节。

时长写成整数加单位 `s`、`m`、`h` 或 `d`，例如 `"30s"`、`"24h"`。大小写成整数加单位 `B`、`KB`/`K`、`MB`/`M`、`GB`/`G`（不区分大小写，按 1024 进制），例如 `"512MB"`。

### 3.1 `[server]`

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `listen_host` | `"127.0.0.1"` | MySQL 协议与 HTTP 共用的监听 IP 字面量，必须是 IP，不解析主机名 |
| `max_concurrent_queries` | `64` | 同时接纳的查询数上限，必须大于 0 |
| `queue_timeout` | `"30s"` | 查询等待并发名额的最长时间，必须为正 |
| `max_concurrent_loads` | `16` | 同时进行的同步导入数上限，必须大于 0 |

### 3.2 `[mysql]`

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 是否监听 MySQL 协议端口 |
| `port` | `9030` | MySQL 协议端口 |
| `server_version` | `"8.0.33-ferrolap"` | 握手时报告的服务端版本字符串，不能为空，不能含 NUL 字节 |
| `max_connections` | `1024` | 同时接纳的连接数上限（含握手中的连接），必须大于 0 |

### 3.3 `[http]`

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 是否监听 HTTP 端口（健康检查、指标、Stream Load 等） |
| `port` | `8030` | HTTP 端口 |
| `stream_load_max_bytes` | `"10GB"` | Stream Load 请求体大小上限 |
| `stream_load_default_timeout` | `"10m"` | 请求未指定 `timeout` 时使用的超时 |
| `stream_load_max_timeout` | `"30m"` | Stream Load 超时上限 |

### 3.4 `[storage]`

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `backend` | `"memory"` | 对象存储后端：`local`、`memory` 或 `s3`。省略时使用 `memory`，数据只存在内存中，进程退出即丢失。持久化部署请显式写 `backend = "local"` |
| `data_dir` | `"./data"` | 数据目录，见第 5 节 |
| `snapshot_retention` | `"24h"` | 历史 Snapshot 的保留窗口 |
| `commit_max_retries` | `10` | 表头提交冲突的重试次数，范围 0 到 100 |
| `orphan_grace_period` | `"1h"` | 孤儿文件回收前的最小存活时间；必须大于 `max(storage.txn_timeout, http.stream_load_max_timeout) + storage.gc_clock_skew_margin`，否则拒绝启动 |
| `txn_timeout` | `"30m"` | 事务超时 |
| `gc_clock_skew_margin` | `"5m"` | 孤儿回收使用的时钟偏差余量 |
| `files_allowed_dirs` | `[]` | `FILES()` 可读取的本地目录列表；空列表表示拒绝 `FILES()`。条目中不能写 URL |

`[storage.cache]`：

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `snapshot_cache_entries` | `1024` | Snapshot 缓存条目数，必须大于 0 |
| `metadata_cache_size` | `"512MB"` | Parquet 元数据缓存大小 |

`[storage.compaction]`：

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `false` | 是否开启后台自动数据 Compaction |
| `manifest_merge` | `true` | 是否开启 Manifest 合并 |
| `max_manifests` | `64` | 当前 Snapshot 的 Manifest 数超过该值时触发合并，必须大于 0 |
| `target_file_size` | `"256MB"` | 数据 Compaction 的单文件目标大小 |
| `tier_base_size` | `"16MB"` | 数据 Compaction 的分层起始大小 |
| `tier_fanout` | `4` | 分层倍率 |
| `min_merge_count` | `4` | 一层最少合并文件数 |
| `max_merge_count` | `16` | 单次最多合并文件数 |

`[storage.s3]`：仅在 `backend = "s3"` 时使用，此时该段必填。该后端接受 `http` 与 `https` 端点，主要用于测试环境，不建议用于单机生产部署。`https` 端点在 main 上已合入，尚未发布（#249）。

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `endpoint` | 无 | `http://host[:port]` 或 `https://host[:port]`，不带路径；其他协议拒绝启动，报 `storage.s3.endpoint must start with http:// or https://`。`https` 端点会校验服务端证书，信任的根证书为内置的公开根证书集合，没有配置自定义 CA 证书的配置键，也没有跳过证书校验的开关 |
| `bucket` | 无 | 桶名 |
| `prefix` | `""` | 对象键前缀 |
| `region` | `"us-east-1"` | 签名区域 |
| `allow_http` | `false` | 非回环端点使用明文 `http` 时必须显式设为 `true`；`https` 端点不受此项限制 |

### 3.5 `[query]`

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `memory_limit` | `"70%"` | 查询内存预算，为进程内存的整数百分比，范围 1% 到 100% |
| `query_timeout` | `"300s"` | 查询获准执行后的最长执行时间，必须为正 |

### 3.6 `[[auth.users]]`

每个账户一个 `[[auth.users]]` 段：

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `name` | 无 | 账户名，不能重复 |
| `password_sha1` | `""` | 密码的 `SHA1(SHA1(password))`，40 位十六进制，可带前导 `*`，大小写不敏感；空字符串表示空密码 |

账户名不能重复，`password_sha1` 格式不合法时拒绝启动。配置中没有名为 `root` 的账户时，会补一个空密码的隐式 `root`。

可以用 `openssl` 计算 `password_sha1`：

```bash
printf '%s' 'your-password' | openssl dgst -sha1 -binary | openssl dgst -sha1 | awk '{print toupper($NF)}'
```

### 3.7 `[postgres]`

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `false` | 预留的配置键。设为 `true` 时服务拒绝启动，错误消息为 `refusing to start: [postgres] enabled=true is not implemented in phase 0` |

示例配置 `conf/ferrolap.toml` 中该段的注释为 `reserved, phase 3`。保持默认值 `false` 或不写该段时，不影响启动。

### 3.8 示例配置中其余的键：不生效的与会被读取的

`conf/ferrolap.toml` 中还写有以下键和段。当前版本不读取它们，修改这些值不会改变服务行为：

- `server.io_threads`、`server.cpu_threads`
- `storage.format`、`storage.load_memory_quota`、`storage.load_memory_limit`、`storage.load_memory_global_limit`、`storage.maintenance_memory_limit`、`storage.non_query_memory_limit`、`storage.meta_batch_max_ops`
- `query.target_partitions`
- `[log]`（`level`、`dir`）。当前日志写到标准输出和标准错误，不会在 `./log` 下生成日志文件。

以下键和段会被读取（S1-L6 #289、S1-L7 #288，main 上已合入，尚未发布）：

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `server.max_concurrent_background_loads` | `4` | Routine Load 后台导入任务的并发上限，与同步导入的 `server.max_concurrent_loads` 相互独立。引擎启动时按该值建立后台导入并发信号量，必须为正整数，为 `0` 时拒绝启动 |
| `[security] master_key_file` | 未设置 | Secret 信封加密所用主密钥文件的路径。文件内容（去除首尾空白后）为 64 位十六进制，或 32 字节密钥的标准 Base64 编码。未配置主密钥时服务仍可启动，只在操作 Secret 时返回 1210 / HY000 |

主密钥的优先级：环境变量 `FERROLAP_MASTER_KEY` 非空时优先使用它；否则读取 `[security] master_key_file`；两者都未配置时视为未配置主密钥。`FERROLAP_MASTER_KEY` 的取值格式与密钥文件内容相同。不要把主密钥写进配置文件或提交到仓库。

## 4. 环境变量

| 环境变量 | 作用 |
| --- | --- |
| `AWS_ACCESS_KEY_ID` | `storage.backend = "s3"` 时的访问密钥 ID |
| `AWS_SECRET_ACCESS_KEY` | `storage.backend = "s3"` 时的访问密钥 |
| `FERROLAP_MASTER_KEY` | Secret 信封加密的主密钥，非空时优先于 `[security] master_key_file`，见第 3.8 节 |

`AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY` 只在 `backend = "s3"` 时读取；任一缺失或为空都会拒绝启动。凭据和主密钥都不要写进配置文件。

除此之外，服务端不读取用于覆盖配置的环境变量。

## 5. 数据目录

数据目录由 `storage.data_dir` 指定，默认为 `./data`。相对路径相对于**启动 `ferrolapd` 时的当前工作目录**，而不是配置文件所在目录。

以示例配置、`backend = "local"` 启动后，数据目录的内容如下：

| 路径 | 内容 |
| --- | --- |
| `<data_dir>/LOCK` | 数据目录锁文件。同一 `data_dir` 同时只能被一个 `ferrolapd` 进程打开，第二个进程启动失败并报 `conflict: acquire (held by another process)` |
| `<data_dir>/meta/ferrolap.redb` | 元数据存储。启动时自动创建 `<data_dir>/meta` |
| `<data_dir>/storage/` | 本地后端的对象目录，存放 Snapshot、Manifest 和 Segment（数据文件），按 `db_<库编号>/tbl_<表编号>/` 组织 |

省略 `storage.backend`（即使用 `memory`）时，仍会创建 `<data_dir>/LOCK` 与 `<data_dir>/meta/`，但不会创建 `<data_dir>/storage/`，表数据不会写入磁盘。

使用 `backend = "s3"` 时，对象存放在 S3 桶中，`LOCK` 与 `meta/` 仍在本地 `data_dir` 下。

启动时 `ferrolapd` 需要在 `data_dir` 上有创建和写入权限。备份时先正常停止进程，再整体复制 `data_dir`。

## 6. 相关文档

- [连接 Ferrolap](../user-guide/connect.md)
- [与导入相关的 HTTP 入口](../user-guide/http-interfaces.md)
- [数据 Compaction](../user-guide/compaction.md)
- [术语表](../glossary.md)
