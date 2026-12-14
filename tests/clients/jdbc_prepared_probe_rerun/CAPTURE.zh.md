# M7-02 JDBC 预处理生命周期探测 — 本地重跑抓包记录

> 本地重跑抓包，未推送、未开 PR、未开 CI，未改生产代码。认证应答字节未写入任何记录（原始帧中只记长度与「认证应答字节，不记录」）。**不是客户端验收，不把 M7-02 或 M7 写成通过。**

## 方法

- 代理：`tests/clients/go_prepared_probe/capture_raw_frames.py`（复用 `tests/clients/capture_proxy.py`，额外写原始帧）
- 整理：`decode_capture.py`，输出 `capture-8.4.0-decoded.txt`、`capture-9.7.0-decoded.txt`；事件日志 `capture-*-events.jsonl`
- 上游：`ferrolapd` `127.0.0.1:19073`；代理 8.4.0 `127.0.0.1:33779`，9.7.0 `127.0.0.1:49057`
- 每个版本单独起一个代理，依次运行 `PreparedProbe.java`（连接 1）和 `PrepPropCheck.java`（连接 2，只读属性）
- 原始帧保存在仓库外 `/workspace/ferrolap-m7-jdbc-prepared-rerun-logs/capture-*-raw.jsonl`

## 连接 1（探测程序）命令顺序，两个版本相同

1. `COM_QUERY` ×3：驱动会话初始化（变量查询、`SET character_set_results = NULL`、`SET autocommit=1`）
2. `COM_QUERY` ×5：建库、`USE`、删表、建表、插入
3. 用例 1：`COM_STMT_PREPARE` `SELECT id, name FROM t ORDER BY id`（stmt 1）→ `COM_STMT_EXECUTE` stmt 1 → `COM_STMT_CLOSE` stmt 1
4. 用例 2：`COM_STMT_PREPARE` `SELECT id, name FROM t WHERE id = ?`（stmt 2）→ `COM_STMT_EXECUTE` stmt 2（带参数）→ `COM_STMT_CLOSE` stmt 2
5. 用例 3：`COM_STMT_PREPARE` `SELECT id, name FROM t WHERE id = ?`（stmt 3）→ `COM_STMT_EXECUTE` stmt 3（带参数）→ `COM_STMT_CLOSE` stmt 3
6. 用例 4：`COM_STMT_PREPARE` `SELECT id FROM t WHERE id = ?`（stmt 4）→ `COM_STMT_CLOSE` stmt 4 → 直接 `COM_QUIT`，中间没有 `COM_STMT_EXECUTE`
7. `COM_QUIT`

连接 2（属性检查）只有 `COM_QUERY` ×3 和 `COM_QUIT`，没有 `COM_STMT_*`。

## 次数

| 连接 | COM_STMT_PREPARE | COM_STMT_EXECUTE | COM_STMT_CLOSE | COM_STMT_RESET | 服务端 ERR |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8.4.0 连接 1 | 4 | 3 | 4 | 0 | 0 |
| 9.7.0 连接 1 | 4 | 3 | 4 | 0 | 0 |

两个版本原始帧逐帧比较：112 帧中只有 2 帧不同，都是驱动初始化的变量查询，差异仅在注释里的驱动版本号和修订号；命令序列相同。

## PREPARE 响应

| 用例 | SQL | stmt_id | column_count | param_count |
| --- | --- | ---: | ---: | ---: |
| 1 | `SELECT id, name FROM t ORDER BY id` | 1 | 2 | 0 |
| 2 | `SELECT id, name FROM t WHERE id = ?` | 2 | 2 | 1 |
| 3 | `SELECT id, name FROM t WHERE id = ?` | 3 | 2 | 1 |
| 4 | `SELECT id FROM t WHERE id = ?` | 4 | 1 | 1 |

两个版本相同，与旧记录一致。EXECUTE 响应首包是列数包，其后是结果列定义和二进制行；用例 1 返回 3 行，用例 2 返回 `2, bob`，用例 3 返回 `1, alice`。

## 关闭后再执行

用例 4 中 `COM_STMT_CLOSE` stmt 4 之后客户端直接发 `COM_QUIT`，没有关闭后的 `COM_STMT_EXECUTE`。客户端抛出 `No operations allowed after statement closed.`，因此这一条**仍然只是客户端拦截**，没有观察到服务端对关闭后执行的响应。服务端对未知 / 已关闭 statement id 的响应另见 `RESULTS.zh.md` 的附加记录，那不是这四条用例本身。

## 与旧抓包比较

旧抓包两个版本共用一个代理、两条连接，合计 PREPARE 8、EXECUTE 6、CLOSE 8，无 RESET；本轮每个版本各 4 / 3 / 4，合计相同，PREPARE 列数和参数数相同。
