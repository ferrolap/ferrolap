# M7 Go 驱动服务端预处理探测记录

> 本地探测，未推送、未开 PR、未开 CI。未测 Connector/J / DBeaver。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `17294a3d6896b0bba95e8b5cba736794db07c5d4`（`m7-docs-compat`） |
| 探测分支 | `m7-go-prepared-probe` |
| 工作树 | `/workspace/ferrolap-m7-go-prepared-probe` |
| 构建目录 | `/opt/ferrolap/tmp/ferrolap-m7-go-prepared-probe-target` |
| 日志目录 | `/workspace/ferrolap-m7-go-prepared-probe-logs/` |
| 监听 | `127.0.0.1:19030`（HTTP 关闭） |
| 构建完成时间（Asia/Shanghai） | 2026-12-13 20:32:37 CST |
| Go | go1.27.3 |
| 驱动 | `github.com/go-sql-driver/mysql@v1.9.2`（`GOMODCACHE=/opt/ferrolap/tmp/gopath/pkg/mod`，`GOPROXY=off` 离线） |
| 默认服务端预处理 | 是。DSN **未**设置 `interpolateParams=true`；驱动 `NewConfig` 不置该字段，零值为 `false`，`database/sql` 的 `Prepare`/`Query` 走 `COM_STMT_PREPARE`/`EXECUTE`/`CLOSE` |

## 探测程序

路径：`tests/clients/go_prepared_probe/`

- `main.go`：七条探测用例
- `go.mod` / `go.sum`：固定 `v1.9.2`，`replace` 指向本机模块缓存绝对路径，保证离线构建

## 逐条结果

| 用例 | 结果 | 实际观察 |
| --- | --- | --- |
| SELECT 无参数 Prepare / 执行 / Close | 通过 | `rows=[1:alice,2:bob,3:carol]` |
| SELECT 带参数 Prepare / 执行 / Close | 通过 | `id=2 name=bob`（`WHERE id = ?`，参数 `2`） |
| PREPARE 结果列可见 | 通过 | `columns=[id/INT/nullable=true; name/VARCHAR/nullable=true]` |
| EXECUTE 二进制结果行 | 通过 | `id=3 name=carol types=[INT VARCHAR]`；默认 `interpolateParams=false` 下 Stmt.Query 走二进制行解码 |
| 关闭后再执行报错 | 通过 | Close 后再 `Query` 得到 `sql: statement is closed`（database/sql 客户端侧拦截；本轮未向服务端发送伪造/未知 statement id） |
| BI：`SHOW WARNINGS` | 通过 | 先 `SET unknown_setting = 1`，再 `SHOW WARNINGS` 得 `Level/Code/Message` = `Warning|1193|Unknown system variable 'unknown_setting'` |
| BI：`information_schema.tables` | 通过 | `m7_go_probe.t:BASE TABLE` |

汇总：**7 通过 / 0 失败**。

## 原始输出

探测 stdout 见仓库外日志 `/workspace/ferrolap-m7-go-prepared-probe-logs/probe.run.log`。

JSON：

```json
{
  "cases": [
    {
      "name": "SELECT无参数_Prepare_Execute_Close",
      "pass": true,
      "detail": "",
      "observe": "rows=[1:alice,2:bob,3:carol]"
    },
    {
      "name": "SELECT带参数_Prepare_Execute_Close",
      "pass": true,
      "detail": "",
      "observe": "id=2 name=bob"
    },
    {
      "name": "PREPARE结果列可见",
      "pass": true,
      "detail": "",
      "observe": "columns=[id/INT/nullable=true; name/VARCHAR/nullable=true]"
    },
    {
      "name": "EXECUTE二进制结果行",
      "pass": true,
      "detail": "",
      "observe": "id=3 name=carol types=[INT VARCHAR] scan_ok=true (database/sql+go-sql-driver 默认服务端预处理走二进制行)"
    },
    {
      "name": "关闭后再执行报错",
      "pass": true,
      "detail": "",
      "observe": "err=sql: statement is closed"
    },
    {
      "name": "BI探测_SHOW_WARNINGS",
      "pass": true,
      "detail": "",
      "observe": "columns=[Level Code Message] rows=[Warning|1193|Unknown system variable 'unknown_setting']"
    },
    {
      "name": "BI探测_information_schema.tables",
      "pass": true,
      "detail": "",
      "observe": "rows=[m7_go_probe.t:BASE TABLE]"
    }
  ],
  "driver": "github.com/go-sql-driver/mysql@v1.9.2",
  "dsn": "root@tcp(127.0.0.1:19030)/?timeout=10s\u0026readTimeout=30s\u0026writeTimeout=30s",
  "fail": 0,
  "interpolateParams": false,
  "pass": 7,
  "server_prep_default": true
}
```

## 仍未覆盖的缺口

1. **Connector/J**、**DBeaver**：本机无 Java，本轮明确未测，不能记为通过。
2. **`COM_STMT_RESET`**：按任务要求不做。
3. **未知 statement id 的服务端 1047**：Go `database/sql` 在 `Close` 后不会把执行发到服务端，本轮只观察到客户端 `sql: statement is closed`；未用原始协议包伪造未知 id。
4. **未做抓包**：未用 tcpdump/Wireshark 核对 `COM_STMT_*` 帧；依据驱动默认配置与 Stmt API 行为推断走服务端预处理。
5. **`ALTER TABLE ADD/DROP COLUMN`**：按要求不做。
6. **`interpolateParams=true` 文本插值对照路径**：本轮只测默认服务端预处理，未测客户端插值对照。
7. **非 SELECT 的 Prepare**：文档写明目前只接受 SELECT；本轮未故意 Prepare 非 SELECT 以记录 1235。

## 生产代码

本轮**未改**生产代码、未改依赖 pin、未改 `deny.toml`、未改 `.github`、未注册 `DphypJoinReorder`。
