---
title: M5 / P9 客户端精确版本
lang: zh
status: draft
owner: 测试经理
module: testing
doc_version: "2"
product_version: unreleased
milestone: M5
last_updated: 2026-11-27
---

# M5 / P9 客户端精确版本

> **status**: draft（协议与工程基础工程师 2026-11-27 确认可按现口径落地；正式冻结仍在 P9 前）
> **owner**: 测试经理
> **评审人**: 协议与工程基础工程师（2026-11-27 评审已采纳，按现口径落地）
> **日期 / last_updated**: 2026-11-27（Asia/Shanghai）
> **查阅日期**: 2026-11-27（Asia/Shanghai）
>
> 正式落地文件仍是本文件 `tests/clients/versions.md`。现在 **不要新建** `benchmarks/versions.toml`。
>
> 镜像 digest 等首次在 E0 本地拉取后再补，**不编造 digest**。本机此次未执行 `docker pull`，也未安装 JDK / 官方 `libmysqlclient`。

## 1. 落地与使用纪律

- **正式落地**：`tests/clients/versions.md`（本文件）。预定与探测清单一并入库为 `tests/clients/versions.md`。
- 附录 TOML 片段仅供日后若创建 `benchmarks/versions.toml` 时并入，**不是正式源**。
- 测试环境默认 **E0 本地 + 本地 E3 公共镜像**。批准前不得在会花钱的托管 CI / 云主机上拉取镜像或安装客户端，也不得采购云资源。
- 下表产品版本已由测试经理 2026-11-27 官方页核实，并经协议工程师 2026-11-27 评审同意保持；另按评审加 Connector/J **26.10.0** 作**非门禁对照**（不得替代 9.7.0）。本文件 YAML 保持 draft，这些版本尚未作为已冻结的发行结论。
- 正式冻结时同时记录：安装路径或镜像 digest、mysqlclient 所链 `libmysqlclient` 的 SONAME 与版本指纹，以及 JDBC 所用 JDK 的发行版与补丁。digest 待首次本地拉取后补。

## 2. 已同意冻结的版本

| 产品 | 精确版本 | 门禁角色 | 为何选它 | 官方来源与交叉证实（查阅 2026-11-27，Asia/Shanghai） | 建议获取方式与关闭 TLS |
| --- | --- | --- | --- | --- | --- |
| MySQL CLI / 官方客户端（8.4 LTS） | **8.4.13.1** | M5/P9 门禁 | 8.4 LTS 当前最新稳定 patch（2026-11-24 Critical Security Patch Update） | 发布说明 https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-4-13-1.html ；下载页 https://dev.mysql.com/downloads/mysql/8.4.html 。协议工程师 2026-11-27 复核：Docker Hub 官方库标签 `mysql:8.4.13.1` 于 2026-11-24 推送，未见 8.4.14 / 8.4.13.2。说明：当天从评审机器访问 dev.mysql.com 发布说明为 403，版本号已由 Docker Hub / Maven 等官方仓库交叉证实；测试经理此前已读到发布说明与下载页标题 | **本地 E3 公共镜像**：`mysql:8.4.13.1`（同内容还有 `mysql:8.4.13.1-oracle`、`mysql:8.4.13.1-oraclelinux9`）。Docker Hub API：https://hub.docker.com/v2/repositories/library/mysql/tags?page_size=20&name=8.4.13 。不要用会漂的 `mysql:8.4` / `latest`。digest 待首次本地拉取后写入，不编造 |
| MySQL CLI / 官方客户端（9.x） | **9.7.4.1** | 只用于 AuthSwitch §3 实测，连通性结论出来之前 **不计入** 探测 100% | 9.7 是原语义化版本的最后一条 9.x LTS 线；9.7.4.1 是该线当前最新稳定 patch（2026-11-24） | 发布说明 https://dev.mysql.com/doc/relnotes/mysql/9.7/en/news-9-7-4-1.html ；下载页 https://dev.mysql.com/downloads/mysql/9.7.html 。协议工程师 2026-11-27 复核：Docker Hub `mysql:9.7.4.1` 于 2026-11-24 推送，未见 9.7.5；另有 Innovation 标签 `26.10.0.1`，**不纳入 CLI 9.x** | **本地 E3 公共镜像**：`mysql:9.7.4.1`（以及 `mysql:9.7.4.1-oracle`、`mysql:9.7.4.1-oraclelinux9`）。API：https://hub.docker.com/v2/repositories/library/mysql/tags?page_size=10&name=9.7.4.1 。不得预写能连 / 不能连。digest 待首次本地拉取后补 |
| Connector/J 8.x | **8.4.0** | M5/P9 门禁 | 官方 8.x 线最后一条 GA（2024-04-30） | 发布说明 https://dev.mysql.com/doc/relnotes/connector-j/en/news-8-4-0.html ；Maven Central https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.pom 。协议工程师 2026-11-27 复核：Maven Central 上 8.4.0 是最后一条 8.x | 本地 Maven / Gradle：`com.mysql:mysql-connector-j:8.4.0`。连接串必须 **`sslMode=DISABLED`**。在推荐冻结的 JDK 25 LTS 线上运行（见 §3；具体发行版与补丁在实际安装后记入）。不编造专用镜像名 |
| Connector/J 9.x | **9.7.0** | M5/P9 门禁 | 官方 9.x 线最后一条 GA（发布说明 2026-04-22）。**不得**被 26.10.0 替代 | 发布说明 https://dev.mysql.com/doc/relnotes/connector-j/en/news-9-7-0.html ；下载页 https://dev.mysql.com/downloads/connector/j/9.7.html ；Maven Central https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/9.7.0/mysql-connector-j-9.7.0.pom 。协议工程师 2026-11-27 复核：Maven Central 上 9.7.0 是最后一条 9.x | `com.mysql:mysql-connector-j:9.7.0`，**`sslMode=DISABLED`**，同一条推荐冻结的 JDK 25 LTS 线 |
| Connector/J 当前官方推荐线 | **26.10.0** | **非门禁对照**，不替代 9.7.0 | 现行官方推荐 GA（2026-10-21）。协议工程师已核对：26.10.0 的 `loadServerVariables` 查询拼接与 8.4.0 / 9.7.0 相同 | 发布说明 https://dev.mysql.com/doc/relnotes/connector-j/en/news-26-10-0.html ；官方下载默认页 https://dev.mysql.com/downloads/connector/j/ 与 https://dev.mysql.com/downloads/connector/j/26.10.html ；Maven Central https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.pom （2026-11-27 HTTP 200）。协议工程师 2026-11-27 复核：Maven Central 的 latest/release 都是 26.10.0（`lastUpdated` 20261020114319） | `com.mysql:mysql-connector-j:26.10.0`，**`sslMode=DISABLED`**，同一条推荐冻结的 JDK 25 LTS 线。对照结果记入兼容性记录，不计入探测 100% 分母 |
| PyMySQL | **1.2.4** | M5/P9 门禁 | PyPI 最新稳定版，未 yank | https://pypi.org/project/PyMySQL/1.2.4/ ；JSON https://pypi.org/pypi/PyMySQL/json 。协议工程师 2026-11-27 复核：最新稳定、未 yank，上传 **2026-11-09T09:37:07Z**（与测试经理此前读取的 wheel 上传时间一致） | `python3 -m pip install PyMySQL==1.2.4`。关闭 TLS：官方参数 **`ssl_disabled=True`**（文档：setting this to True explicitly prohibits the use of TLS, even if the server supports it；https://pymysql.readthedocs.io/en/latest/modules/connections.html ，查阅 2026-11-27）。默认 `connect()` 为门禁路径（见探测清单）。不必为探测安装 `PyMySQL[rsa]` |
| mysqlclient（mysqlclient-python） | **2.3.2** | P9 门禁路径只测链接 **8.4.13.1** 的 `libmysqlclient`。另准备一套链接 **9.7.4.1** 的构建，只并入 AuthSwitch 实测，结论出来之前不计入 100% | PyPI 最新稳定版，未 yank。这是包装层版本，不等于所链 C 库 | https://pypi.org/project/mysqlclient/2.3.2/ ；JSON https://pypi.org/pypi/mysqlclient/2.3.2/json 。协议工程师 2026-11-27 复核：最新稳定、未 yank，sdist 上传 **2026-11-18T10:16:02.218773Z** | `python3 -m pip install mysqlclient==2.3.2`。用官方镜像 / 开发库编译，分别链接 8.4.13.1（门禁）与 9.7.4.1（仅 §3），并记录 SONAME 与版本指纹。关闭 TLS：官方用户指南关键字 **`ssl_mode="DISABLED"`**（https://mysqlclient.readthedocs.io/user_guide.html ；v2.3.2 源 `doc/user_guide.rst` 写明仅可取 DISABLED / PREFERRED / REQUIRED / VERIFY_CA / VERIFY_IDENTITY；查阅 2026-11-27）。**阶段 0 门禁不要走 MariaDB C Connector** |

## 3. JDBC 测试用 JDK LTS（已核实最低版本后推荐）

先核各驱动官方最低 Java，再选一条同时满足三者的现行 LTS。查阅日期 2026-11-27（Asia/Shanghai）。**冻结的是 JDK 25 这条 LTS 线，不是某一个混用的补丁号**；允许随后的 25.x 安全更新。实际安装后再把所用发行版与补丁记入指纹。不要用 JDK 27 替代（查阅日 Oracle 下载页同时写 “JDK 27 is the latest release”，它不是 LTS）。

| 驱动 | 官方最低 Java | 来源 |
| --- | --- | --- |
| Connector/J **8.4.0** | **编译需要 Java 8**。该 tag 的 `build.xml` 原文：“This product requires Java 8 for compiling the source code.” 这是编译要求，不是一份官方运行时兼容声明。8.4 专属兼容性章节 `https://dev.mysql.com/doc/connector-j/8.4/en/connector-j-versions.html` 在查阅日返回 404，故 **8.4.0 运行时下限待核实**。不把未读到的专页句子写成已引用，也不把 26.10 手册的运行时句子算作 8.4 专页声明 | https://raw.githubusercontent.com/mysql/mysql-connector-j/8.4.0/build.xml |
| Connector/J **9.7.0** | **9.7 专属运行时下限待核实。** 查阅日打开的 https://docs.oracle.com/cd/E17952_01/connector-j-en/connector-j-versions.html 与 https://dev.mysql.com/doc/connector-j/en/connector-j-versions.html 正文均写 Connector/J **26.10** 支持 “JRE 8 or higher”；`https://dev.mysql.com/doc/connector-j/9.7/en/connector-j-versions.html` 返回 404。不把 26.10 手册句子算作已核实的 9.7 专页声明 | 查阅日未能打开一份仅属于 9.7 的兼容性专页 |
| Connector/J **26.10.0** | **JRE 8 or higher**（运行）；编译需要 JDK 8.0 or higher。查阅日（2026-11-27）下述两份现行手册均可打开并读到该句。WL #17343 更新的是第三方库与构建工具版本，现行手册仍写 JDK / JRE 8 | https://docs.oracle.com/cd/E17952_01/connector-j-en/connector-j-versions.html ；https://dev.mysql.com/doc/connector-j/en/connector-j-versions.html ；从源码安装仍写 JDK 1.8.x：https://dev.mysql.com/doc/connector-j/en/connector-j-installing-source.html |

**推荐冻结 JDK 25 这条 LTS 线**，用来跑 8.4.0 / 9.7.0 门禁与 26.10.0 对照。查阅日 Oracle 下载页写明：“JDK 25 is the latest Long-Term Support (LTS) release of the Java SE Platform.” https://www.oracle.com/java/technologies/downloads/

查阅日各出处的补丁号必须分开标注，不得混用：

1. **Oracle 归档下载页**：**25.0.5.0.3**（该页列出的 JDK 25 归档包最新为 Java SE Development Kit 25.0.5.0.3，**不是** 25.0.5.1）。https://www.oracle.com/java/technologies/javase/jdk25-archive-downloads.html
2. **Oracle 当前下载页与综合发行说明**：当前下载页章节标题为 “Java SE Development Kit 25.0.5.1 downloads”；综合说明列出 **25.0.5.1**（GA / CPU 发布日 2026-11-17）。同版本号之后还有 2026-11-24 的 BPR，**不把 BPR 当作正文推荐补丁**。https://www.oracle.com/java/technologies/downloads/ ；https://www.oracle.com/java/technologies/javase/25all-relnotes.html
3. **Eclipse Temurin / Adoptium GA**：**25.0.5.1+2-LTS**。https://api.adoptium.net/v3/info/release_versions?release_type=ga&version=%5B25%2C26%29&page_size=20&sort_order=DESC ；GitHub 发行标签 https://github.com/adoptium/temurin25-binaries/releases/tag/jdk-25.0.5.1%2B2 （Published 2026-11-18T19:34:09Z，即 Asia/Shanghai 2026-11-19 03:34）

发行版由工程在已核实的 Oracle JDK 与 Temurin 等构建中自选；选定并实际安装后再记入发行版与补丁。不要把 Temurin 的 `25.0.5.1+2-LTS` 或当前下载页的 `25.0.5.1` 写成 Oracle 归档页编号，也不要把归档页的 `25.0.5.0.3` 写成 Temurin 或当前下载页的编号。

26.10 现行手册保证的是 JRE 8 or higher，官方兼容性章没有单独给出「已在 JDK 25 上认证」的测试矩阵。选用当前 LTS 是为了用同一条受支持的 LTS 跑三个驱动，而不是声称存在一份 JDK 25 专属认证表。8.4.0 / 9.7.0 的专属运行时下限仍待核实，不把「三者官方运行时下限都是 JRE 8」写成已引用的官方句。本环境只跑已发布的驱动 JAR，不从源码编译 Connector/J。

不推荐把 Java 8 本身作为测试 JDK：对已读到的 26.10 手册而言它是下限，不是当前 LTS。JDK 21 仍是 LTS，但查阅日 Oracle 下载页指出 JDK 21.0.13 及更新已改用 OTN 许可；若选用 21，须自行确认发行版与许可。本文件推荐冻结 JDK 25 线，不要改用 JDK 27。

## 4. 明确不纳入的线

| 线 | 说明 |
| --- | --- |
| MySQL Innovation / 日历版本（如 Docker Hub 标签 `26.10.0.1`） | 不是 CLI 9.x，不纳入 9.x 冻结或 AuthSwitch §3 的「CLI 9.x」行 |
| MySQL 8.0 其它小版本 | 测试计划里是可选对照，不是本次必冻；需要时再按官方页追加，不猜 patch |
| 浮动镜像标签（`mysql:8.4`、`mysql:9.7`、`mysql:lts`、`latest`） | 禁止作为冻结标签 |
| MariaDB C Connector | 阶段 0 门禁与 AuthSwitch 实测都不要走这条路径 |

## 5. 仍待补写、但不编造的项

1. `mysql:8.4.13.1` / `mysql:9.7.4.1` 的镜像 digest：等 E0 首次本地拉取后写入，本次不编造、不拉取。
2. mysqlclient 两套构建的 SONAME 与 `libmysqlclient` 版本指纹：用官方镜像 / 开发库在本地编好后再记。
3. JDBC 所用 JDK 25 的具体发行版与补丁在实际安装后记入指纹（查阅日各出处补丁见 §3，不预先钉成单一混用号）。

## 6. 附录：若日后并入 `benchmarks/versions.toml` 的片段（非正式源）

正式源仍是本文表格。现在不要新建该文件。

```toml
# 非正式草案。来源：tests/clients/versions.md（查阅 2026-11-27，Asia/Shanghai）
# 客户端矩阵（M5 / 工作包 P9）。不是基准查询或数据集的 pin。

[clients.mysql_cli_8_4_lts]
product = "MySQL Community Server / client"
version = "8.4.13.1"
image = "mysql:8.4.13.1"
# digest = ""  # 首次本地拉取后再填，不编造
sources = [
  "https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-4-13-1.html",
  "https://dev.mysql.com/downloads/mysql/8.4.html",
  "https://hub.docker.com/v2/repositories/library/mysql/tags?page_size=20&name=8.4.13",
]
checked_on = "2026-11-27"
role = "M5/P9-gate"

[clients.mysql_cli_9_x]
product = "MySQL Community Server / client"
version = "9.7.4.1"
image = "mysql:9.7.4.1"
sources = [
  "https://dev.mysql.com/doc/relnotes/mysql/9.7/en/news-9-7-4-1.html",
  "https://dev.mysql.com/downloads/mysql/9.7.html",
  "https://hub.docker.com/v2/repositories/library/mysql/tags?page_size=10&name=9.7.4.1",
]
checked_on = "2026-11-27"
role = "authswitch-trial-only"  # 不得预写连通性结论；不计入 100%

[clients.connector_j_8]
product = "MySQL Connector/J"
version = "8.4.0"
maven = "com.mysql:mysql-connector-j:8.4.0"
ssl = "sslMode=DISABLED"
sources = [
  "https://dev.mysql.com/doc/relnotes/connector-j/en/news-8-4-0.html",
  "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.pom",
]
checked_on = "2026-11-27"
role = "M5/P9-gate"

[clients.connector_j_9]
product = "MySQL Connector/J"
version = "9.7.0"
maven = "com.mysql:mysql-connector-j:9.7.0"
ssl = "sslMode=DISABLED"
sources = [
  "https://dev.mysql.com/doc/relnotes/connector-j/en/news-9-7-0.html",
  "https://dev.mysql.com/downloads/connector/j/9.7.html",
  "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/9.7.0/mysql-connector-j-9.7.0.pom",
]
checked_on = "2026-11-27"
role = "M5/P9-gate"

[clients.connector_j_current_recommended]
product = "MySQL Connector/J"
version = "26.10.0"
maven = "com.mysql:mysql-connector-j:26.10.0"
ssl = "sslMode=DISABLED"
sources = [
  "https://dev.mysql.com/doc/relnotes/connector-j/en/news-26-10-0.html",
  "https://dev.mysql.com/downloads/connector/j/",
  "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.pom",
]
checked_on = "2026-11-27"
role = "non-gate-comparison"  # 不替代 9.7.0；不计入 100%

[clients.jdk_lts]
product = "JDK LTS (runtime for Connector/J 8.4.0, 9.7.0, 26.10.0)"
line = "25"
# 不是单一混用补丁。查阅日（2026-11-27）各出处分别如下。
oracle_archive_patch = "25.0.5.0.3"  # https://www.oracle.com/java/technologies/javase/jdk25-archive-downloads.html
oracle_current_downloads_patch = "25.0.5.1"  # current downloads + 25all-relnotes; GA 2026-11-17; do not use 2026-11-24 BPR as the main pin
temurin_ga = "25.0.5.1+2-LTS"  # Adoptium API + temurin25-binaries tag jdk-25.0.5.1+2
checked_on = "2026-11-27"
sources = [
  "https://www.oracle.com/java/technologies/javase/jdk25-archive-downloads.html",
  "https://www.oracle.com/java/technologies/downloads/",
  "https://www.oracle.com/java/technologies/javase/25all-relnotes.html",
  "https://api.adoptium.net/v3/info/release_versions?release_type=ga&version=%5B25%2C26%29&page_size=20&sort_order=DESC",
  "https://github.com/adoptium/temurin25-binaries/releases/tag/jdk-25.0.5.1%2B2",
  "https://dev.mysql.com/doc/connector-j/en/connector-j-versions.html",
  "https://docs.oracle.com/cd/E17952_01/connector-j-en/connector-j-versions.html",
  "https://raw.githubusercontent.com/mysql/mysql-connector-j/8.4.0/build.xml",
]
note = "Freeze the JDK 25 LTS line (not JDK 27). Allow later 25.x security updates. Record vendor and patch after install. Do not mix source numbers. 26.10 manuals state JRE 8 or higher; 8.4 / 9.7 version-specific runtime floors remain unverified on 2026-11-27."

[clients.pymysql]
product = "PyMySQL"
version = "1.2.4"
pip = "PyMySQL==1.2.4"
ssl = "ssl_disabled=True"
sources = [
  "https://pypi.org/project/PyMySQL/1.2.4/",
  "https://pypi.org/pypi/PyMySQL/json",
  "https://pymysql.readthedocs.io/en/latest/modules/connections.html",
]
checked_on = "2026-11-27"
role = "M5/P9-gate"

[clients.mysqlclient_python]
product = "mysqlclient"
version = "2.3.2"
pip = "mysqlclient==2.3.2"
ssl = 'ssl_mode="DISABLED"'
libmysqlclient_gate = "8.4.13.1"
libmysqlclient_authswitch_trial = "9.7.4.1"
sources = [
  "https://pypi.org/project/mysqlclient/2.3.2/",
  "https://pypi.org/pypi/mysqlclient/2.3.2/json",
  "https://mysqlclient.readthedocs.io/user_guide.html",
]
checked_on = "2026-11-27"
role = "M5/P9-gate-with-8.4.13.1-libmysqlclient"
```

## 7. 修订记录

| 日期（Asia/Shanghai） | 版本 | 说明 |
| --- | --- | --- |
| 2026-11-27 | 1 | 按官方页面核实精确 patch，提交评审 |
| 2026-11-27 | 2 | 采纳协议与工程基础工程师 2026-11-27 评审：保持原冻结版本；加 Connector/J 26.10.0 非门禁对照；写入评审交叉证实；补充 TLS 关闭参数；核实并推荐 JDK 25 LTS；明确 mysqlclient 门禁只链 8.4.13.1、9.7.4.1 仅并入 AuthSwitch 实测 |
| 2026-11-27 | 2（同日补记） | 按项目经理要求分开 JDK 补丁出处：Oracle 归档页 `25.0.5.0.3`，Oracle 当前下载页 / 综合说明 `25.0.5.1`（GA 2026-11-17；同号 BPR 2026-11-24 不写入正文推荐），Temurin / Adoptium GA `25.0.5.1+2-LTS`。冻结的是 JDK 25 线（不要用 JDK 27），允许后续 25.x 安全更新，实际安装后再记发行版与补丁。查阅日 8.4 / 9.7 专属运行时「JRE 8 or higher」专页未能打开，26.10 现行手册仍可读到该句并已保留 URL。YAML 保持 draft，不把版本写成已经冻结 |
