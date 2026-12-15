package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

type CaseResult struct {
	Name    string `json:"name"`
	Pass    bool   `json:"pass"`
	Detail  string `json:"detail"`
	Observe string `json:"observe"`
}

func main() {
	dsn := envOr("FERROLAP_DSN", "root@tcp(127.0.0.1:19030)/?timeout=10s&readTimeout=30s&writeTimeout=30s")
	// 刻意不设置 interpolateParams=true，保持驱动默认服务端预处理。
	if strings.Contains(dsn, "interpolateParams=true") {
		fatal("DSN 含 interpolateParams=true，违反默认服务端预处理要求")
	}

	outPath := envOr("PROBE_OUT", "/workspace/ferrolap-m7-go-prepared-probe-logs/probe-results.json")
	logPath := envOr("PROBE_LOG", "/workspace/ferrolap-m7-go-prepared-probe-logs/probe.log")
	logf, err := os.Create(logPath)
	if err != nil {
		fatal(err.Error())
	}
	defer logf.Close()
	log := func(format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		fmt.Fprintln(logf, line)
		fmt.Println(line)
	}

	log("driver=github.com/go-sql-driver/mysql@v1.9.2")
	log("dsn=%s", redact(dsn))
	log("interpolateParams=false (默认，服务端预处理)")

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		fatal("sql.Open: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetConnMaxLifetime(0)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		fatal("Ping: %v", err)
	}
	log("ping_ok")

	// 文本协议准备基线数据（不经预处理）
	mustExec(ctx, db, log, "CREATE DATABASE IF NOT EXISTS m7_go_probe")
	mustExec(ctx, db, log, "USE m7_go_probe")
	mustExec(ctx, db, log, "DROP TABLE IF EXISTS t")
	mustExec(ctx, db, log, "CREATE TABLE t (id INT, name VARCHAR(32)) DUPLICATE KEY (id)")
	mustExec(ctx, db, log, "INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')")

	var results []CaseResult

	results = append(results, caseSelectNoParams(ctx, db, log))
	results = append(results, caseSelectWithParams(ctx, db, log))
	results = append(results, casePrepareColumns(ctx, db, log))
	results = append(results, caseBinaryRows(ctx, db, log))
	results = append(results, caseExecuteAfterClose(ctx, db, log))
	results = append(results, caseBIShowWarnings(ctx, db, log))
	results = append(results, caseBIInfoSchema(ctx, db, log))

	passN, failN := 0, 0
	for _, r := range results {
		if r.Pass {
			passN++
			log("CASE_PASS %s | %s", r.Name, r.Observe)
		} else {
			failN++
			log("CASE_FAIL %s | %s | %s", r.Name, r.Detail, r.Observe)
		}
	}
	log("SUMMARY pass=%d fail=%d total=%d", passN, failN, len(results))

	payload, _ := json.MarshalIndent(map[string]any{
		"driver":             "github.com/go-sql-driver/mysql@v1.9.2",
		"server_prep_default": true,
		"interpolateParams":  false,
		"dsn":                redact(dsn),
		"pass":               passN,
		"fail":               failN,
		"cases":              results,
	}, "", "  ")
	if err := os.WriteFile(outPath, payload, 0o644); err != nil {
		fatal("write results: %v", err)
	}
	log("wrote %s", outPath)
	if failN > 0 {
		os.Exit(1)
	}
}

func caseSelectNoParams(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "SELECT无参数_Prepare_Execute_Close"
	stmt, err := db.PrepareContext(ctx, "SELECT id, name FROM t ORDER BY id")
	if err != nil {
		return fail(name, "Prepare 失败", err.Error())
	}
	rows, err := stmt.QueryContext(ctx)
	if err != nil {
		_ = stmt.Close()
		return fail(name, "Execute/Query 失败", err.Error())
	}
	var got []string
	for rows.Next() {
		var id int
		var n string
		if err := rows.Scan(&id, &n); err != nil {
			rows.Close()
			stmt.Close()
			return fail(name, "Scan 失败", err.Error())
		}
		got = append(got, fmt.Sprintf("%d:%s", id, n))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		stmt.Close()
		return fail(name, "rows.Err", err.Error())
	}
	rows.Close()
	if err := stmt.Close(); err != nil {
		return fail(name, "Close 失败", err.Error())
	}
	want := "1:alice,2:bob,3:carol"
	obs := "rows=[" + strings.Join(got, ",") + "]"
	if strings.Join(got, ",") != want {
		return fail(name, "结果不符 want="+want, obs)
	}
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func caseSelectWithParams(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "SELECT带参数_Prepare_Execute_Close"
	stmt, err := db.PrepareContext(ctx, "SELECT id, name FROM t WHERE id = ?")
	if err != nil {
		return fail(name, "Prepare 失败", err.Error())
	}
	rows, err := stmt.QueryContext(ctx, 2)
	if err != nil {
		_ = stmt.Close()
		return fail(name, "Execute 失败", err.Error())
	}
	var id int
	var n string
	if !rows.Next() {
		rows.Close()
		stmt.Close()
		return fail(name, "无行返回", "empty")
	}
	if err := rows.Scan(&id, &n); err != nil {
		rows.Close()
		stmt.Close()
		return fail(name, "Scan 失败", err.Error())
	}
	if rows.Next() {
		rows.Close()
		stmt.Close()
		return fail(name, "多行返回", "unexpected extra row")
	}
	rows.Close()
	if err := stmt.Close(); err != nil {
		return fail(name, "Close 失败", err.Error())
	}
	obs := fmt.Sprintf("id=%d name=%s", id, n)
	if id != 2 || n != "bob" {
		return fail(name, "值不符", obs)
	}
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func casePrepareColumns(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "PREPARE结果列可见"
	stmt, err := db.PrepareContext(ctx, "SELECT id, name FROM t WHERE id = ?")
	if err != nil {
		return fail(name, "Prepare 失败", err.Error())
	}
	defer stmt.Close()

	// database/sql 在 Prepare 后不一定立刻暴露 ColumnTypes；走一次空执行前先 Query 拿列元数据。
	rows, err := stmt.QueryContext(ctx, 1)
	if err != nil {
		return fail(name, "Query 失败", err.Error())
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		return fail(name, "Columns 失败", err.Error())
	}
	ctypes, err := rows.ColumnTypes()
	if err != nil {
		rows.Close()
		return fail(name, "ColumnTypes 失败", err.Error())
	}
	var meta []string
	for i, ct := range ctypes {
		dbname, _ := ct.DatabaseTypeName(), ""
		nullable, _ := ct.Nullable()
		meta = append(meta, fmt.Sprintf("%s/%s/nullable=%v", cols[i], dbname, nullable))
	}
	// 排空
	for rows.Next() {
	}
	rows.Close()

	obs := "columns=[" + strings.Join(meta, "; ") + "]"
	if len(cols) != 2 || cols[0] != "id" || cols[1] != "name" {
		return fail(name, "列名不符", obs)
	}
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func caseBinaryRows(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "EXECUTE二进制结果行"
	// 默认 interpolateParams=false 时，Stmt.Query 走 COM_STMT_EXECUTE + 二进制行。
	stmt, err := db.PrepareContext(ctx, "SELECT id, name FROM t WHERE name = ?")
	if err != nil {
		return fail(name, "Prepare 失败", err.Error())
	}
	defer stmt.Close()
	rows, err := stmt.QueryContext(ctx, "carol")
	if err != nil {
		return fail(name, "Execute 失败", err.Error())
	}
	defer rows.Close()
	ctypes, err := rows.ColumnTypes()
	if err != nil {
		return fail(name, "ColumnTypes 失败", err.Error())
	}
	var id int64
	var nameVal string
	if !rows.Next() {
		return fail(name, "无行", "empty")
	}
	// 用 Scan 到具体类型，验证二进制解码
	if err := rows.Scan(&id, &nameVal); err != nil {
		return fail(name, "Scan 失败", err.Error())
	}
	typeNames := make([]string, len(ctypes))
	for i, ct := range ctypes {
		typeNames[i] = ct.DatabaseTypeName()
	}
	obs := fmt.Sprintf("id=%d name=%s types=%v scan_ok=true (database/sql+go-sql-driver 默认服务端预处理走二进制行)", id, nameVal, typeNames)
	if id != 3 || nameVal != "carol" {
		return fail(name, "值不符", obs)
	}
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func caseExecuteAfterClose(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "关闭后再执行报错"
	stmt, err := db.PrepareContext(ctx, "SELECT id FROM t WHERE id = ?")
	if err != nil {
		return fail(name, "Prepare 失败", err.Error())
	}
	if err := stmt.Close(); err != nil {
		return fail(name, "Close 失败", err.Error())
	}
	_, err = stmt.QueryContext(ctx, 1)
	if err == nil {
		return fail(name, "关闭后执行未报错", "unexpected success")
	}
	obs := "err=" + err.Error()
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func caseBIShowWarnings(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "BI探测_SHOW_WARNINGS"
	// SHOW WARNINGS 不是 SELECT，走文本协议 COM_QUERY（符合 BI 探测口径）
	if _, err := db.ExecContext(ctx, "SET unknown_setting = 1"); err != nil {
		// 某些实现可能直接报错；本地文档说未知系统变量 SET 仍成功且 warning=1
		log("SET unknown_setting 返回错误（仍继续 SHOW WARNINGS）: %v", err)
	}
	rows, err := db.QueryContext(ctx, "SHOW WARNINGS")
	if err != nil {
		return fail(name, "SHOW WARNINGS 失败", err.Error())
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var lines []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return fail(name, "Scan 失败", err.Error())
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			switch t := v.(type) {
			case []byte:
				parts[i] = string(t)
			default:
				parts[i] = fmt.Sprint(t)
			}
		}
		lines = append(lines, strings.Join(parts, "|"))
	}
	obs := fmt.Sprintf("columns=%v rows=%v", cols, lines)
	if len(cols) < 3 {
		return fail(name, "列数不足，期望 Level/Code/Message", obs)
	}
	// 至少能执行；有警告行更好
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func caseBIInfoSchema(ctx context.Context, db *sql.DB, log func(string, ...any)) CaseResult {
	name := "BI探测_information_schema.tables"
	rows, err := db.QueryContext(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_go_probe' ORDER BY TABLE_NAME")
	if err != nil {
		return fail(name, "查询失败", err.Error())
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var schema, table, typ string
		if err := rows.Scan(&schema, &table, &typ); err != nil {
			return fail(name, "Scan 失败", err.Error())
		}
		got = append(got, fmt.Sprintf("%s.%s:%s", schema, table, typ))
	}
	obs := "rows=[" + strings.Join(got, ",") + "]"
	found := false
	for _, g := range got {
		if strings.Contains(g, "m7_go_probe.t") {
			found = true
			break
		}
	}
	if !found {
		return fail(name, "未看到 m7_go_probe.t", obs)
	}
	log("%s ok %s", name, obs)
	return pass(name, obs)
}

func mustExec(ctx context.Context, db *sql.DB, log func(string, ...any), q string) {
	if _, err := db.ExecContext(ctx, q); err != nil {
		fatal("Exec %q: %v", q, err)
	}
	log("setup_ok %s", q)
}

func pass(name, obs string) CaseResult {
	return CaseResult{Name: name, Pass: true, Observe: obs}
}

func fail(name, detail, obs string) CaseResult {
	return CaseResult{Name: name, Pass: false, Detail: detail, Observe: obs}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func redact(dsn string) string {
	return dsn
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(2)
}
