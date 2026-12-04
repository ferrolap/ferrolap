---
title: M5 验收要点
lang: zh
status: review
owner: 测试经理
module: testing
doc_version: "1"
product_version: unreleased
milestone: m5
last_updated: 2026-12-04
---

# M5 协议 v1 验收

验收依据为测试计划 [§4.4 M5](test-plan.md#m5-mysql-协议-v1) 与 §2.10，以及[单机 MVP](../design/phase1-standalone-mvp.md) §9 M5 和 §10.2 P5。客户端口径见[探测清单](../../tests/clients/probe_queries.md)和[运行说明](../../tests/clients/README.md)。

官方检查基线为 `df4a233`。工作区测试 945 通过、0 失败、13 忽略，doctest 6 通过。测试原始日志为 `/opt/ferrolap/tmp/m5-s7-off-test.log` 和 `/opt/ferrolap/tmp/m5-s7-off-doc.log`。本文沿用已有检查结果。

## 1. 逐条验收

| ID | 要点 | 来源 | 状态 | 证据 | 受阻原因/依赖 | 备注 |
| --- | --- | --- | --- | --- | --- | --- |
| M5-01 | 真实客户端探测 100% | §4.4 第 1 条、§2.10.1–2 | 部分完成 | S7 本机 32/33，唯一失败为 PyMySQL 的 PQ-PY-02。问候包与认证 OK 包的 `status=0x0000`，缺少 `SERVER_STATUS_AUTOCOMMIT`（`0x0002`）。驱动因此未发 `SET AUTOCOMMIT = 0`，`SELECT @@autocommit` 实得 1，期望 0。 | 产品问题 [#120](https://github.com/ferrolap/ferrolap/issues/120) | 版本及分母见 §2。 |
| M5-02 | 仓库内 `.slt` 经协议全部通过，与进程内逐条对照 | §4.4 第 2 条、§2.4 | 通过 | S6 已合入 [#119](https://github.com/ferrolap/ferrolap/pull/119)。官方 `sqllogictest` 集成目标 7/7，含经协议运行仓库内用例及进程内跑法，共用预期。 | — | `mysql_async` 0.37.1。进程列表按协议 8 列、进程内 7 列验收。文本协议无法直接编码的 TIME 和纳秒时间戳原始查询在进程内验收。 |
| M5-03 | 9.x 客户端连通性与 P5 AuthSwitch 验证 | §4.4 第 3 条、§2.10.1、MVP §10.2 P5 | 通过 | 默认组 6/6 在收到 `AuthSwitch(mysql_native_password)` 后仍报客户端 2059（未提供插件目录，服务端无认证终包）。`plugin-dir` / `default-auth` 配置组正确口令 3/3 连通，客户端首个登录包即为 `mysql_native_password`。`authswitch` 组强制客户端首个登录包为 `caching_sha2_password`，同一连接内按序完成 `AuthSwitchRequest(mysql_native_password)` 与认证 OK，4 个客户端正确口令均连通：CLI 9.7.4.1、mysqlclient 2.3.2（链 9.7.4.1）、Connector/J 9.7.0、PyMySQL 1.2.4。错误口令和未知用户仍为 1045 / 28000。证据见 [#140](https://github.com/ferrolap/ferrolap/pull/140) 与 `tests/clients/authswitch_9x.py`，本机记录见运行目录 `authswitch_9x.md`。 | — | 分组和参数见 §3。[#122](https://github.com/ferrolap/ferrolap/issues/122) 的成功样本缺口已由 #140 补齐。默认组 2059 为客户端缺插件目录，不否定「仅靠 AuthSwitch 可连通」。 |
| M5-04 | 1000 条空闲连接时进程 RSS < 200 MB | §4.4 第 4 条、§2.10.2 | 部分完成 | S9 的 E0 本地三次 VmRSS 均为 29636 KiB（30.347 MB，取最大值，不扣基线），进程列表 1000 条 `Sleep` 均匹配本轮连接。 | 缺正式机型，见 [#121](https://github.com/ferrolap/ferrolap/issues/121) | 已跑但非正式机型。正式口径为 E4/E5，`c6a.4xlarge` 级 Ubuntu 24.04。 |
| M5-05 | 类型、错误码映射表逐行经协议验证 | §4.4 第 5 条、§2.10.5–6 | 部分完成 | 官方 `mysql_column_def` 2/2。S7 的 PQ-CM-09 至 11 三个编号通过，覆盖日期时间、浮点文本、列定义等。另有真实认证错误 1045 / 28000、选库错误 1049 / 42000 和拒绝命令 1047 / 08S01 的证据。 | 逐行协议证据待核对，包括 `Conflict`、`ResourceExhausted` 的 1105 / HY000 和运行期非法参数的 1210 / HY000。 | 列定义回归和总测试计数无法证明整个映射表逐行取证。 |
| M5-06 | 经协议 SF1 22/22，热查询几何平均协议开销 ≤ 10% | §4.4 第 6 条、基准方案 §6.1 | 未跑 | 本轮无 SF1 协议比对计数或热查询对照耗时。 | — | — |
| M5-07 | Q13 进程列表、终止及跨包取消 | §4.4 第 7 条、§2.10.2 | 通过 | S7 的 PQ-CM-07 在 CLI 8.4 和 PyMySQL 上 2/2 通过，取消返回 1317 / 70100。官方 `mysql_disconnect` 11/11。协议库测试 42/42，含进程命令与 SQL 对照、终止自身先回 OK、满长消息空续包及真实续包的中断用例。 | — | 经协议检查 8 列及普通列表 100 字符截断。 |
| M5-08 | 装配后的拒绝启动 | §4.4 第 8 条、§2.10.2、Q-T12 | 通过 | 官方 `startup.rs` 16 通过、0 失败、1 忽略。已通过的用例覆盖不支持的前端开关、非回环下缺省或显式空口令账户、宽限期不足。 | — | PQ-HS-06 取进程级退出与诊断证据。 |

## 2. S7 客户端探测与差异

本机使用发行方的 Linux 安装包。实测版本为 CLI 8.4.13.1 和 9.7.4.1、Connector/J 8.4.0、9.7.0 和 26.10.0、PyMySQL 1.2.4、mysqlclient 2.3.2（S7 门禁链接 8.4.13.1，S8 另测链接 9.7.4.1）。每个 PQ-id 的全部门禁路径通过才计 1 项。33 项为清单 36 项扣除进程级 PQ-HS-06、9.x 对照 PQ-HS-09 和仍待冻结期望的 PQ-MC-02。Connector/J 26.10.0、M7 观察项及 RSS 独立记录。

- `COM_INIT_DB` 和 7 位字节 scramble 的产品修复见 [PR #123](https://github.com/ferrolap/ferrolap/pull/123)。S7 的 PQ-CM-01（选库）、PQ-HS-13（扰码）各有 5 个门禁客户端通过。
- PQ-CM-05 在 5 个门禁客户端上均看到未知 `SET` 的 OK 包 warning 数为 1。后续 `SHOW WARNINGS` 在 6 条记录中均返回 1235 / 42000，没有返回 warning 行，归入 PQ-M7-01。
- Connector/J 另有 `@@session.transaction_read_only` 返回 1105 的记录（出自早一轮 run3 的 Connector/J 抓包，错误信息为 “variable ["@@session", "transaction_read_only"] has no type information”；该抓包未随仓库提交，最终轮已用 `readOnlyPropagatesToServer=false` 绕开，未复现）。[issue #120](https://github.com/ferrolap/ferrolap/issues/120)

原始记录位于 `/opt/ferrolap/tmp/m5-s7-run4/`，总体计数见 `summary.md`，逐客户端明细见 `results.tsv`。

## 3. S8 P5 认证分组

| 客户端与配置 | 正确口令 | 错误口令和未知用户 |
| --- | --- | --- |
| CLI 9.7.4.1、mysqlclient 链接 9.7.4.1，默认组 | 0/2 连通 | 4/4 报客户端 2059，服务端无认证终包 |
| CLI 加 `--plugin-dir`，mysqlclient 设置 `LIBMYSQL_PLUGIN_DIR` | 2/2 连通 | 4/4 收到服务端 1045 / 28000 |
| CLI 同时加 `--plugin-dir` 和 `--default-auth=mysql_native_password` | 1/1 连通 | 2/2 收到服务端 1045 / 28000 |
| `authswitch` 组：CLI `--plugin-dir` 加 `--default-auth=caching_sha2_password`，mysqlclient 设 `LIBMYSQL_PLUGIN_DIR` 与 `auth_plugin`，另试 Connector/J 9.7.0 与 PyMySQL 1.2.4 | 4/4 连通（同一连接内：客户端首个登录包 `caching_sha2_password` → `AuthSwitchRequest(mysql_native_password)` → 认证 OK） | 8/8 收到服务端 1045 / 28000 |

默认组六次抓包都看到了 AuthSwitch，但客户端随后因缺插件目录报 2059。配置组抓包显示客户端首个登录包已经使用 `mysql_native_password`，正确口令直接收到认证 OK。`authswitch` 组在提供插件目录（或内置该插件的驱动）的前提下强制客户端首个登录包为 `caching_sha2_password`，得到仅靠 AuthSwitch 连通的成功样本。原始记录见探测运行目录的 `authswitch_9x.md`、`authswitch_9x.tsv`，判定逻辑见 `tests/clients/authswitch_9x.py`。

## 4. S9 空闲连接资源记录

`/opt/ferrolap/tmp/m5-s9-run3/idle_rss.md` 记录了干净工作区 `df4a233` 的 release 构建。分配器为系统 glibc malloc，`Cargo.lock` SHA-256 为 `95c7774b1c25a04e8f23c945f9ab6286e1d32b0ee906a352b37b9ba2a0568ec8`。E0 机器为 Debian 13，8 个可用逻辑核。建立 1000 条已认证连接，稳定 5 秒后每隔 1 秒采样，共三次。基线 VmRSS 为 20500 KiB，增量为 9136 KiB。采样后的独立观察连接查得 1000 条匹配的 `Sleep` 行。总 RSS 低于本地比较线 200 MB，正式机型待测。该入口测量的是探测用 `probe_server` 示例进程，不是发布二进制 `ferrolapd`；正式签收应测量 `ferrolapd`，本次不改测量对象。

## 5. 签收

M5 签收待 Wei 与测试经理确认。
