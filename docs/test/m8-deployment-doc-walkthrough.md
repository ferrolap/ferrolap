# M8 部署文档可执行性核对记录

> 本记录只核对 `docs/ops/deployment.md` 在本机能否按原文执行，以及文档所述行为与实测是否一致。本记录不表示 M8 通过，也不表示软件已发布。本文面向阶段 0，软件尚未发布。

## 1. 范围与环境

- 被核对文档：`docs/ops/deployment.md`（单机部署），取自本次基线。
- 基线：`origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。核对前先 `git fetch origin`，确认 `origin/main` 就是该提交。
- 分支：`m8-deployment-doc-walkthrough`，从上述基线新建。
- 核对时间：2026-12-16 03:45 至 03:53（America/New_York，UTC-5）。
- 操作系统：Debian 13（trixie），x86_64。
- 工具链：`rust-toolchain.toml` 指定 Rust 1.100.0，本机 `rustc 1.100.0`、`cargo 1.100.0`，一致。
- 构建产物目录通过 `CARGO_TARGET_DIR` 放到仓库外的 `/workspace` 下，构建命令本身与文档一致。下文用 `<bin>` 表示该产物 `ferrolapd`。
- 运行数据、各用例配置和日志都放在仓库外的 `/workspace` 下。除按示例配置从仓库根目录启动的用例外，其余用例把 `storage.data_dir` 改为仓库外的绝对路径，端口改为未占用的本地回环端口 18030/19030（锁冲突用例的第二个进程用 18040/19040）。从仓库根目录启动示例配置时生成的 `./data` 已在核对后删除，未入库。
- 本机原有的其他 `ferrolapd` 进程没有被停止或改动；本次只停止自己启动的实例。核对结束时，本次启动的实例都已退出。
- MySQL 客户端：本机原先没有 `mysql` 命令。先从系统软件源安装了一个 `mysql` 客户端，该客户端不接受 `--ssl-mode` 选项；随后下载官方 MySQL 客户端 8.4.13 的二进制包，用它按文档原文执行。
- 本次没有修改部署文档和代码，只新增本记录。

判定口径：**一致**表示实测结果与文档原文相符；**不一致**表示实测结果与文档原文有出入；文档未写明、但实测观察到的现象单独列为“补充观察”，不算不一致。

## 2. 逐项核对

### 2.1 构建（§2.1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “使用仓库 `rust-toolchain.toml` 指定的工具链（Rust 1.100.0）：`cargo build --release --bin ferrolapd`”“产物为 `target/release/ferrolapd`。” |
| 实际结果 | 工具链为 1.100.0。构建成功，退出码 0，用时约 5 分 20 秒。产物为 `ferrolapd` 可执行文件，`--version` 输出 `ferrolapd 0.1.0`。 |
| 是否一致 | 一致 |

### 2.2 不带 `--config` 运行（§2.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “不带 `--config` 运行时，`ferrolapd` 只打印版本号后退出，不监听任何端口。可用的命令行选项只有 `--config <PATH>`、`--help` 和 `--version`。” |
| 实际结果 | 不带参数运行：标准输出只有 `ferrolapd 0.1.0`，标准错误为空，退出码 0，没有监听端口。`--version` 输出相同。`--help` 列出的选项为 `--config <PATH>`、`-h, --help`、`-V, --version`；`-h` 与 `--help` 输出相同，`-V` 与 `--version` 输出相同。`--config` 后不给路径，或给出未知选项 `--unknown` 时，退出码为 2，错误由命令行解析给出。 |
| 是否一致 | 基本一致，有一处出入：不带 `--config` 的行为一致；但除文档列出的三个长选项外，还有等价的短选项 `-h` 和 `-V`，文档写“只有”这三个选项不够完整。 |

### 2.3 带 `--config` 启动与启动输出（§2.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`ferrolapd` 必须通过 `--config` 指定配置文件才会启动服务。”“`ferrolapd --config conf/ferrolap.toml`”“以示例配置启动成功时，标准输出依次出现：`http listening 127.0.0.1:8030`、`ferrolapd 0.1.0`、`config ok (mysql); listen 127.0.0.1`、`mysql listening 127.0.0.1:9030`、`ferrolapd ready`” |
| 实际结果 | 在仓库根目录执行 `<bin> --config conf/ferrolap.toml`，进程保持运行。标准输出依次为： |

```text
http listening 127.0.0.1:8030
ferrolapd 0.1.0
config ok (mysql); listen 127.0.0.1
mysql listening 127.0.0.1:9030
ferrolapd ready
```

标准错误为空。`ss` 显示 `127.0.0.1:8030` 与 `127.0.0.1:9030` 由该进程监听。

| 项目 | 内容 |
| --- | --- |
| 是否一致 | 一致 |

### 2.4 省略 `storage.backend` 的提示（§2.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “若省略 `storage.backend`，标准错误会提示：`WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失`” |
| 实际结果 | 从示例配置副本中删除 `backend` 行后启动，标准错误为 `WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失`，服务正常就绪，健康检查返回 200。 |
| 是否一致 | 一致 |

### 2.5 启动失败的输出与退出码（§2.2）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “启动失败时，错误写到标准错误，进程以退出码 1 结束。” |
| 实际结果 | 下列启动失败都把错误写到标准错误，退出码都是 1：配置文件不存在、TOML 语法错误、`listen_host = "localhost"`、空密码加 `0.0.0.0`、未知配置键、宽限期过短、时长或大小格式错误、账户重复、`password_sha1` 格式错误、数据目录锁冲突。 |
| 是否一致 | 一致 |
| 补充观察 | 部分启动失败在报错前，标准输出已经打印了 `http listening <地址>:<端口>`：数据目录锁冲突、`https` 的 S3 端点、`backend = "s3"` 但缺少凭据。配置文件不存在等在加载阶段失败的情况，标准输出为空。 |

配置文件不存在时的标准错误：

```text
ferrolapd: internal: read /workspace/.../cases/does-not-exist.toml: No such file or directory (os error 2)
```

TOML 语法错误时的标准错误：

```text
ferrolapd: invalid argument: parse config: unclosed table, expected `]` (line 1, column 8)
```

### 2.6 健康检查（§2.3）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`curl -i http://127.0.0.1:8030/api/health`”“就绪时返回 HTTP 200，响应体形如：`{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}`” |
| 实际结果 | `HTTP/1.1 200 OK`，`content-type: application/json`，响应体与文档完全相同： |

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

| 项目 | 内容 |
| --- | --- |
| 是否一致 | 一致 |
| 未核对 | “启动中或关闭中返回 503”：启动和关闭过程很短，本次没有抓到这两个状态，未核对。 |

### 2.7 指标入口（§2.3、§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`GET /metrics` 在同一 HTTP 端口以 Prometheus 文本格式输出指标。”“`GET /api/health` 与 `GET /metrics` 不需要认证” |
| 实际结果 | `curl -i http://127.0.0.1:8030/metrics` 返回 200，`content-type: text/plain; version=0.0.4; charset=utf-8`，正文含 30 个 `# TYPE` 行。不带任何认证访问 `/api/health` 与 `/metrics` 都返回 200。 |
| 是否一致 | 一致 |

### 2.8 MySQL 客户端 `SELECT 1`（§2.3）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “用 MySQL 客户端连接（示例配置中的 `root` 为空密码）：`mysql --protocol=TCP --host=127.0.0.1 --port=9030 --user=root --ssl-mode=DISABLED -e 'SELECT 1'`” |
| 实际结果 | 用官方 MySQL 客户端 8.4.13 按原文执行，输出表头 `1` 和一行 `1`，退出码 0。用系统软件源安装的 `mysql` 客户端按原文执行，报 `mysql: unknown variable 'ssl-mode=DISABLED'`，退出码 7；改用该客户端的 `--skip-ssl` 后，`SELECT 1` 返回 `1`，退出码 0。 |
| 是否一致 | 一致（按文档原文使用支持 `--ssl-mode` 的 MySQL 客户端时通过）。补充观察：文档 §1 把 `--ssl-mode=DISABLED` 写成“例如”，但 §2.3 的命令直接使用该选项；部分名为 `mysql` 的客户端不接受这个选项，文档没有说明。 |

### 2.9 SIGTERM 与 SIGINT 停止（§2.4）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “向 `ferrolapd` 发送 SIGTERM 或 SIGINT（Ctrl+C）。进程停止接受新连接，按顺序关闭会话、引擎、存储和元数据，最后释放数据目录锁后退出。” |
| 实际结果 | SIGTERM：进程在 1 秒内退出，退出码 0，8030/9030 不再监听，标准输出和标准错误没有新增内容。随后用同一数据目录再次启动成功，说明数据目录锁已释放。SIGINT：进程退出，退出码 0，端口不再监听。“停止接受新连接”和内部关闭顺序没有从外部单独观察。 |
| 是否一致 | 一致（就外部可观察的退出、释放端口和释放数据目录锁而言） |

### 2.10 空密码与非回环监听（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “任一账户（含隐式 `root`）的 `password_sha1` 为空，且 `server.listen_host` 不是回环地址时，`ferrolapd` 拒绝启动，并在标准错误输出：`ferrolapd: access denied: refusing to start: user "root" has an empty password and listen_host 0.0.0.0 is not loopback`”“此时不会创建数据目录。回环地址按 `127.0.0.0/8` 与 `::1` 判断。” |
| 实际结果 | `root` 空密码、`listen_host = "0.0.0.0"`：退出码 1，标准错误与文档原文逐字相同，数据目录未创建。删除 `[[auth.users]]` 段（隐式 `root`）、`listen_host = "0.0.0.0"`：同样的错误和退出码，数据目录未创建。空密码、`listen_host = "127.0.0.2"`：启动成功，监听 `127.0.0.2`。空密码、`listen_host = "::1"`：启动成功，监听 `[::1]`，健康检查返回 200。给 `root` 设置非空 `password_sha1` 后，`listen_host = "0.0.0.0"` 启动成功，监听 `0.0.0.0:18030` 与 `0.0.0.0:19030`。 |
| 是否一致 | 一致 |

### 2.11 `listen_host` 必须是 IP 字面量（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “主机名（例如 `localhost`）不会被解析，启动时报 `listen_host "localhost" is not an IP address`。” |
| 实际结果 | 退出码 1，数据目录未创建，标准错误为： |

```text
ferrolapd: invalid argument: listen_host "localhost" is not an IP address; names such as "localhost" are not resolved
```

| 项目 | 内容 |
| --- | --- |
| 是否一致 | 一致（文档引用的文字包含在实际输出中；实际输出前面有 `ferrolapd: invalid argument: `，后面还有 `; names such as "localhost" are not resolved`） |

### 2.12 默认监听与默认账户（§1）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`server.listen_host` 默认为 `127.0.0.1`。MySQL 协议端口（`mysql.port`，默认 9030）和 HTTP 端口（`http.port`，默认 8030）都绑定在这一个地址上”“示例配置中的 `root` 账户 `password_sha1 = ""`，表示空密码。” |
| 实际结果 | 示例配置启动后，两个端口都只监听 `127.0.0.1`。示例配置中 `root` 的 `password_sha1` 为空，MySQL 客户端不带密码可以执行 `SELECT 1`。给 `root` 设置非空密码后，不带密码连接返回 `ERROR 1045 (28000): Access denied for user 'root' (using password: NO)`。 |
| 是否一致 | 一致 |

### 2.13 未识别的配置键（§3）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “顶层各段和 `[server]`、`[mysql]`、`[http]`、`[storage]`、`[query]` 中未识别的键会被忽略；`[storage.s3]`、`[storage.cache]`、`[storage.compaction]` 中的未知键会导致加载失败。” |
| 实际结果 | 在 `[server]` 中加入未知键：启动成功。在顶层加入未知段：启动成功。在 `[storage.cache]`、`[storage.compaction]`、`[storage.s3]` 中分别加入未知键：都退出码 1，未创建数据目录，标准错误分别为“unknown field `unknown_cache_key`”、“unknown field `unknown_compaction_key`”、“unknown field `unknown_s3_key`”。`[mysql]`、`[http]`、`[storage]`、`[query]` 中的未知键本次没有逐一测试。 |
| 是否一致 | 一致（已测部分） |

### 2.14 环境变量不能覆盖配置（§3、§4）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “当前版本**不支持用环境变量覆盖任何配置键**，所有配置只能写在配置文件中。”“除此之外，服务端不读取用于覆盖配置的环境变量。” |
| 实际结果 | 设置 `FERROLAP_LISTEN_HOST=0.0.0.0`、`FERROLAP_SERVER_LISTEN_HOST=0.0.0.0`、`FERROLAP_MYSQL_PORT=19031`、`FERROLAP_HTTP_PORT=18031`、`MYSQL_PORT=19031`、`HTTP_PORT=18031`、`FERROLAP_DATA_DIR=<另一目录>`、`FERROLAP_STORAGE_BACKEND=memory` 后启动，监听地址和端口仍为配置文件中的 `127.0.0.1:18030` 与 `127.0.0.1:19030`，数据目录仍为配置文件指定的目录，`FERROLAP_DATA_DIR` 指向的目录没有创建，标准错误没有省略后端的提示。 |
| 是否一致 | 一致（就本次尝试的变量名而言） |

### 2.15 S3 凭据与 `https` 端点（§3.4、§4）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`https` 端点拒绝启动”“这两个变量只在 `backend = "s3"` 时读取；任一缺失或为空都会拒绝启动。” |
| 实际结果 | `backend = "s3"` 且 `endpoint = "https://127.0.0.1:9000"`：退出码 1，标准错误 `ferrolapd: unsupported: storage.s3.endpoint: https is not supported in the current phase (http only)`。`backend = "s3"`、回环 `http` 端点、环境中没有两个凭据变量：退出码 1，标准错误 `ferrolapd: invalid argument: storage.backend = "s3" requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the environment`。两种情况下标准输出都先打印了 `http listening 127.0.0.1:18030`，并在本地 `data_dir` 下创建了 `LOCK` 与 `meta/ferrolap.redb`。 |
| 是否一致 | 一致 |

### 2.16 时长、大小与其他配置校验（§3）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “时长写成整数加单位 `s`、`m`、`h` 或 `d`”“大小写成整数加单位 `B`、`KB`/`K`、`MB`/`M`、`GB`/`G`”“`orphan_grace_period`……必须大于 `max(storage.txn_timeout, http.stream_load_max_timeout) + storage.gc_clock_skew_margin`，否则拒绝启动”“`files_allowed_dirs`……条目中不能写 URL”“`max_concurrent_queries`……必须大于 0”“账户名不能重复，`password_sha1` 格式不合法时拒绝启动” |
| 实际结果 | 均为退出码 1，未创建数据目录： |

| 用例 | 标准错误 |
| --- | --- |
| `snapshot_retention = "24x"` | `ferrolapd: invalid argument: invalid duration "24x": expected an integer followed by s, m, h, or d` |
| `metadata_cache_size = "512XB"` | `ferrolapd: invalid argument: storage.cache.metadata_cache_size must be a size such as "512MB", got "512XB"` |
| `orphan_grace_period = "30m"` | `ferrolapd: invalid argument: refusing to start: storage.orphan_grace_period (1800s) must be greater than max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin (2100s)` |
| `files_allowed_dirs = ["http://example.invalid/dir"]` | `ferrolapd: invalid argument: storage.files_allowed_dirs entries must be local directories` |
| `max_concurrent_queries = 0` | `ferrolapd: invalid argument: server concurrency limits must be positive` |
| 两个 `root` 账户 | `ferrolapd: invalid argument: invalid auth.users configuration: duplicate username "root"` |
| `password_sha1 = "xyz"` | `ferrolapd: invalid argument: invalid auth.users configuration: password_sha1 for "root" must be empty or 40 hex digits of SHA1(SHA1(password)), optionally prefixed with '*'` |

| 项目 | 内容 |
| --- | --- |
| 是否一致 | 一致 |

### 2.17 用 `openssl` 计算 `password_sha1`（§3.6）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`printf '%s' 'your-password' \| openssl dgst -sha1 -binary \| openssl dgst -sha1 \| awk '{print toupper($NF)}'`”“可带前导 `*`” |
| 实际结果 | 命令正常输出 40 位大写十六进制。把 `walkthrough-pass` 按同一命令算出的值写入 `password_sha1`，用该密码连接并执行 `SELECT 1` 成功；在该值前加 `*` 后同样连接成功。 |
| 是否一致 | 一致 |

### 2.18 数据目录位置（§5）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “相对路径相对于**启动 `ferrolapd` 时的当前工作目录**，而不是配置文件所在目录。” |
| 实际结果 | 配置文件放在一个目录，`data_dir = "./rel-data"`，从另一个工作目录启动：`rel-data` 出现在启动时的工作目录下，配置文件所在目录下没有出现。按示例配置从仓库根目录启动时，生成了仓库根目录下的 `./data`。 |
| 是否一致 | 一致 |

### 2.19 数据目录内容（§5）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “以示例配置、`backend = "local"` 启动后”，数据目录含 `LOCK`、`meta/ferrolap.redb`、`storage/`。“省略 `storage.backend`（即使用 `memory`）时，仍会创建 `<data_dir>/LOCK` 与 `<data_dir>/meta/`，但不会创建 `<data_dir>/storage/`” |
| 实际结果 | 示例配置启动后：`data/LOCK`、`data/meta/ferrolap.redb`、`data/storage/`。省略 `backend` 启动后：`LOCK`、`meta/ferrolap.redb`，没有 `storage/`。 |
| 是否一致 | 一致 |
| 未核对 | “使用 `backend = "s3"` 时，对象存放在 S3 桶中”：本次没有启动可用的对象存储服务做完整的 S3 后端启动，未核对。 |

### 2.20 数据目录锁冲突（§5）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “同一 `data_dir` 同时只能被一个 `ferrolapd` 进程打开，第二个进程启动失败并报 `conflict: acquire (held by another process)`” |
| 实际结果 | 第一个进程运行中，第二个进程使用同一 `data_dir`、不同端口启动：退出码 1，标准错误为 `ferrolapd: conflict: acquire (held by another process) /workspace/.../data/lock-conflict/LOCK: operation would block`，标准输出先打印了 `http listening 127.0.0.1:18040`。第一个进程经 SIGTERM 退出后，再用同一 `data_dir` 启动成功。 |
| 是否一致 | 一致（文档引用的文字包含在实际输出中） |
| 补充观察 | 第二个进程若与第一个进程使用相同端口，会先因端口占用失败，标准错误为 `ferrolapd: internal: bind http 127.0.0.1:18030: Address already in use (os error 98)`，看不到锁冲突信息。 |

### 2.21 日志目录（§3.7）

| 项目 | 内容 |
| --- | --- |
| 文档原文 | “`[log]`（`level`、`dir`）。当前日志写到标准输出和标准错误，不会在 `./log` 下生成日志文件。” |
| 实际结果 | 示例配置含 `[log]` 且 `dir = "./log"`。启动、运行和停止后，仓库根目录下都没有出现 `./log`。 |
| 是否一致 | 一致 |

## 3. 汇总

| 编号 | 核对项 | 结论 |
| --- | --- | --- |
| 2.1 | 构建 | 一致 |
| 2.2 | 不带 `--config` 与命令行选项 | 基本一致；短选项 `-h`、`-V` 也可用，文档写“只有”三个选项不够完整 |
| 2.3 | 带 `--config` 启动与启动输出 | 一致 |
| 2.4 | 省略 `storage.backend` 的提示 | 一致 |
| 2.5 | 启动失败输出与退出码 1 | 一致 |
| 2.6 | 健康检查 | 一致（503 状态未核对） |
| 2.7 | `/metrics` 与无需认证 | 一致 |
| 2.8 | MySQL 客户端 `SELECT 1` | 一致（支持 `--ssl-mode` 的 MySQL 客户端） |
| 2.9 | SIGTERM / SIGINT 停止 | 一致 |
| 2.10 | 空密码与非回环监听 | 一致 |
| 2.11 | `listen_host` 主机名 | 一致 |
| 2.12 | 默认监听与默认账户 | 一致 |
| 2.13 | 未识别的配置键 | 一致（已测部分） |
| 2.14 | 环境变量不能覆盖配置 | 一致 |
| 2.15 | S3 凭据与 `https` 端点 | 一致 |
| 2.16 | 时长、大小与其他配置校验 | 一致 |
| 2.17 | `openssl` 计算 `password_sha1` | 一致 |
| 2.18 | 数据目录相对路径 | 一致 |
| 2.19 | 数据目录内容 | 一致（S3 后端未核对） |
| 2.20 | 数据目录锁冲突 | 一致 |
| 2.21 | 日志目录 | 一致 |

不一致项只有 1 处，且是措辞完整性问题：§2.2 写“可用的命令行选项只有 `--config <PATH>`、`--help` 和 `--version`”，实际还接受短选项 `-h` 和 `-V`。

补充观察（文档未写明，不算不一致）：

1. 部分启动失败（数据目录锁冲突、S3 配置失败）在报错前，标准输出已打印 `http listening ...`，并且可能已经创建了 `data_dir` 下的 `LOCK` 与 `meta/`。
2. 第二个进程与已运行实例端口和 `data_dir` 都相同时，先报端口占用，不报锁冲突。
3. 系统软件源安装的某些名为 `mysql` 的客户端不接受 `--ssl-mode=DISABLED`。

未核对项：健康检查在启动中、关闭中返回 503；停止过程中“停止接受新连接”和内部关闭顺序；S3 后端启动后的数据目录。

本次没有修改部署文档和代码。本记录不表示 M8 通过，也不表示软件已发布。
