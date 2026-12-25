# M5 真实客户端探测和空闲连接测量

本机没有 Docker，采用与 E3 镜像同一发行方的官方通用 Linux tarball，记录 tarball SHA-256 作为本机安装包指纹。版本与门禁范围见 [版本清单](versions.md)，逐项期望见 [探测清单](probe_queries.md)。

## 客户端准备

本机已有安装可直接执行 `source /opt/ferrolap/tmp/m5-s7-env.sh`。新环境可运行 `tests/clients/fetch_clients.sh <dir>`。脚本从以下来源下载精确版本，在解压前核对脚本内的 SHA-256，原包和 JAR 保留在 `<dir>/dl`。使用 Python 3.12 或更新版本。解压采用 `tarfile`，支持没有 `xz` 命令的环境。

| 文件 | 来源 |
| --- | --- |
| MySQL CLI 与库 8.4.13.1 | [官方 Linux tarball](https://cdn.mysql.com/Downloads/MySQL-8.4/mysql-8.4.13.1-linux-glibc2.28-x86_64-minimal.tar.xz)，SHA-256 `88a70ec3dd9b55a79c0767b352022de95ff9b6ba7db439b6a7577544b4dce160` |
| MySQL CLI 与库 9.7.4.1 | [官方 Linux tarball](https://cdn.mysql.com/Downloads/MySQL-9.7/mysql-9.7.4.1-linux-glibc2.28-x86_64-minimal.tar.xz)，SHA-256 `ff0efe8e5eb17d9f1b59efcac34bb6037c98244e32d61624d1b4eb20f9ea676c` |
| Temurin 25.0.5.1+2 | [官方发行包](https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5.1%2B2/OpenJDK25U-jdk_x64_linux_hotspot_25.0.5.1_2.tar.gz)，SHA-256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0` |
| Connector/J 8.4.0、9.7.0、26.10.0 | [Maven Central 8.4.0](https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/)、[9.7.0](https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/9.7.0/)、[26.10.0](https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/)。JAR 另可用同目录的 `.jar.sha1` 核对。 |
| PyMySQL 1.2.4、mysqlclient 2.3.2 | [PyPI PyMySQL 1.2.4](https://pypi.org/project/PyMySQL/1.2.4/#files)、[PyPI mysqlclient 2.3.2](https://pypi.org/project/mysqlclient/2.3.2/#files)。核对所用 wheel 和源码包文件详情中的 SHA-256。 |

`MYSQL84_HOME` 和 `MYSQL97_HOME` 指向各自解压目录，`JAVA_HOME` 指向 Temurin 解压目录，`CONNECTOR_J_DIR` 指向存放三个 JAR 的目录。`PY84` 和 `PY97` 分别指向两个虚拟环境的 `bin/python`。两个环境都安装 PyMySQL，mysqlclient 从源码分别链接对应安装包的 `libmysqlclient`。需要 Python 开发头文件、C 编译器及 uv。下面的构建示例假设已导出两个 MySQL 安装目录，并用绝对路径指定 `clients_dir`。

```bash
for line in 84 97; do
  home_var="MYSQL${line}_HOME"
  mysql_home=${!home_var}
  venv="$clients_dir/venv-$line"
  uv venv "$venv"
  MYSQLCLIENT_CFLAGS="-I$mysql_home/include" \
  MYSQLCLIENT_LDFLAGS="-L$mysql_home/lib -Wl,-rpath,$mysql_home/lib -lmysqlclient" \
    uv pip install --python "$venv/bin/python" --no-cache --no-binary mysqlclient \
    'mysqlclient==2.3.2' 'PyMySQL==1.2.4'
  extension=$("$venv/bin/python" -c 'from MySQLdb import _mysql; print(_mysql.__file__)')
  ldd "$extension"
  "$venv/bin/python" -c 'from MySQLdb import _mysql; print(_mysql.get_client_info())'
done
export PY84="$clients_dir/venv-84/bin/python" PY97="$clients_dir/venv-97/bin/python"
```

上述 C API 版本和 `mysql --version` 可能只显示前三段。第四段使用安装包 SHA-256 核对。构建通过 Cargo 读取目标目录，支持 `CARGO_TARGET_DIR`。

## 运行及读数

```bash
tests/clients/run_probes.sh /tmp/m5-probes
tests/clients/authswitch_9x.sh /tmp/m5-authswitch
tests/clients/idle_connections_rss.sh /tmp/m5-idle-rss 1000
```

每次使用新的输出目录便于留存。服务仅在回环地址监听，入口在退出时关闭服务的 stdin，触发同步关闭。各次运行生成的口令位于 `server-*/password`（0600），可在查完本次记录后和临时数据目录一起删除。运行目录还保留配置及服务日志。环境需要允许创建 TCP 回环 socket。

- S7 在 `results.tsv` 输出无表头的四列 `pq_id、client、status、detail`，各客户端子目录保留原始驱动日志与 JSONL。进程退出码和协议终包提供互补信息。Python / JDBC 回放还会写出 `PROBE_STMT` / `PROBE_REPLAY` 标记：断言按逐条消费结果判定，不能只凭退出码 0。PQ-CM-03 逐结果集核对终包与 `SERVER_MORE_RESULTS_EXISTS`。PQ-CM-01 在 `COM_QUIT` 与对端掉线后用 `SHOW PROCESSLIST` 确认会话已从服务端消失。总体分母为 33，`summary.md` 列出每个门禁 PQ-id 的总体状态和失败客户端。一个 PQ-id 的所有门禁路径均通过才算通过。门禁失败时入口返回非零。Connector/J 26.10.0 只记录对照，HS-06 单列为进程级项，HS-09 与 MC-02 保留实测证据，M7 与 RSS 不进入分母。
- S8 也由 S7 调用，产物为 `authswitch_9x.md`、`authswitch_9x.tsv`、逐个尝试的驱动日志、抓包及动态加载日志。报告按 `default`、`plugin-dir`、CLI 补充对照 `default-auth` 以及 `authswitch` 分节。`plugin-dir` 是 §3 的主观察组，CLI 通过 `--plugin-dir` 指定目录，mysqlclient 通过 `LIBMYSQL_PLUGIN_DIR` 指定目录。`authswitch` 强制客户端首个登录包为 `caching_sha2_password` 并提供可加载的 `mysql_native_password`，用于寻找「仅靠 AuthSwitch 连上」的成功样本；除 9.x CLI / mysqlclient 外，若环境可用还会试 Connector/J 9.7.0 与 PyMySQL 1.2.4。报告末节按「同一连接内按序出现：客户端首个登录包 `caching_sha2_password`、`AuthSwitchRequest(mysql_native_password)`、认证 OK，且退出码 0」汇总成功样本；若没有样本，则列出已尝试的客户端与结果。加载器日志中若无匹配项，表示本次未观察到加载记录。以安装包校验、`ldd`、客户端版本和抓包一起复核，尤其注意客户端可能在服务端认证终包产生前退出。
- S9 产物 `idle_rss.md` 包含基线、三次采样、门禁值、构建前 Git 工作区状态与机器指纹。采样完成后记录服务端 socket 描述符数，并从独立观察连接记录 `SHOW PROCESSLIST` 的 Sleep 行数。报告与标准输出同时给出「测量完成」「取证」「满足门槛」三项，只有测量完成且取证成功、并在 N=1000 时 VmRSS 低于 200,000,000 字节才退出 0；取证失败（含取证阶段进程异常）或超过门槛时退出 2，未跑完时退出 1，入口参数错误退出 64。本入口测量的是探测用 `probe_server` 示例进程（release 构建），不是发布二进制 `ferrolapd`；正式签收应测量 `ferrolapd`，本次不改测量对象。PyMySQL 直接连接被测进程，只完成认证。VmRSS 取三次最大值，按 Linux 的 KiB 换算字节。本地报告按 200 MB = 200,000,000 字节展示，只有 N=1000 才比较。E0 数字不能代替正式机型。入口尝试将文件描述符软上限提到 4096，受硬上限约束。较大的 N 需要先提高上限。

## 探测归属

| PQ-id | 客户端及断言入口 |
| --- | --- |
| HS-01–05、07–08、10–13 | CLI 8.4、两个门禁 JDBC、PyMySQL、mysqlclient 8.4 的 `handshakes`，用同一组正反认证场景与问候抓包 |
| HS-06 / HS-09 | 进程级项单列；9.x CLI 与 9.x 库的 mysqlclient 由 `run_authswitch` 记录 |
| CLI-01–03 / CLI-04 | CLI 8.4 的 `client_queries`；交互终端的 `cli_field_list` 检查真实列定义 |
| JDBC-01–04 | 三个 JDBC JAR 的默认初始化及显式读回，由 `client_queries` 检查 |
| PY-01–02 | PyMySQL 的默认初始化与读回，由 `assert_names`、`py_autocommit` 检查 |
| MC-01–02 | mysqlclient 8.4 的 `client_queries`；9.x 初始化证据在 S8 |
| CM-01 / CM-04–05 / CM-08–11 | 全部门禁客户端在 `common` 检查命令、事务、警告、日期和列定义 |
| CM-02 / CM-07 | CLI 与 PyMySQL 的 `lifecycle`。CLI 也执行普通及完整列表与 KILL QUERY，PyMySQL 观察连接负责时序及原始命令。 |
| CM-03 | CLI 8.4、mysqlclient 8.4 默认多语句，加 PyMySQL 默认 flags 拒绝断言 |
| CM-06 | PyMySQL `unsupported` 使用内部 API 发原始命令，抓包读取 SQLSTATE 并检验 CLOSE 无响应 |

CLI 无独立 PING 命令，冒烟使用 `SELECT 1` 探活，PyMySQL 补查原始 COM_PING。JSONL 记录每个连接、命令编号、逐字 SQL、列定义、认证插件和终包。每个结果集最多记录前 128 行，足够覆盖本清单的小结果集。抓包省略认证应答负载。

## AuthSwitch 成功样本（#122）

`authswitch_9x.md` 的 `authswitch` 组在本机零成本环境下得到 4 条成功样本：同一连接内按序出现客户端首个登录包 `caching_sha2_password`、`AuthSwitchRequest(mysql_native_password)` 与认证 OK，且退出码为 0。客户端为 CLI 9.7.4.1、mysqlclient 2.3.2（链 9.7.4.1）、Connector/J 9.7.0、PyMySQL 1.2.4。前提是客户端能加载 `mysql_native_password` 插件：CLI 与 mysqlclient 指定 `--plugin-dir` / `LIBMYSQL_PLUGIN_DIR`；Connector/J 与 PyMySQL 内置该插件。PyMySQL 通过库内 `_DEFAULT_AUTH_PLUGIN`（测试钩子）强制客户端首个登录包，Connector/J 通过 `defaultAuthenticationPlugin`，mysqlclient 通过 `auth_plugin`。若该钩子不存在则直接失败。`default` 组（未提供插件目录）仍报 2059，属客户端缺插件，不是服务端缺陷。
