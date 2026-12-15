package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

type CaseResult struct {
	Kind          string `json:"kind"`
	Name          string `json:"name"`
	SQL           string `json:"sql"`
	ClientType    string `json:"client_type"`
	BoundValue    string `json:"bound_value,omitempty"`
	Threw         bool   `json:"threw"`
	ErrorCode     int    `json:"error_code,omitempty"`
	SQLState      string `json:"sqlstate,omitempty"`
	ErrorText     string `json:"error_text,omitempty"`
	ReturnedValue string `json:"returned_value,omitempty"`
	SeenType      string `json:"seen_type,omitempty"`
	BinaryRowHint string `json:"binary_row_hint,omitempty"`
	Detail        string `json:"detail,omitempty"`
}

func main() {
	dsn := envOr("FERROLAP_DSN", "root@tcp(127.0.0.1:57995)/?timeout=10s&readTimeout=30s&writeTimeout=30s")
	if strings.Contains(dsn, "interpolateParams=true") {
		fatal("DSN 含 interpolateParams=true，违反默认服务端预处理要求")
	}
	outPath := envOr("PROBE_OUT", "probe-go-results.json")
	logPath := envOr("PROBE_LOG", "probe-go.log")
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
	log("dsn=%s", dsn)
	log("interpolateParams=false (默认，服务端预处理)")
	log("NOTE=本地补测 TINYINT/SMALLINT/INT/FLOAT/CHAR/STRING；不是客户端验收")

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		fatal("sql.Open: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	db.SetConnMaxLifetime(0)

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		fatal("Ping: %v", err)
	}
	log("ping_ok")

	mustExec(ctx, db, log, "CREATE DATABASE IF NOT EXISTS m7_prep_type_gaps")
	mustExec(ctx, db, log, "USE m7_prep_type_gaps")
	mustExec(ctx, db, log, "DROP TABLE IF EXISTS typed_gaps")
	mustExec(ctx, db, log, "CREATE TABLE typed_gaps (id INT, t TINYINT, s SMALLINT, i INT, f FLOAT, c CHAR(8), str STRING) DUPLICATE KEY (id)")
	mustExec(ctx, db, log, "INSERT INTO typed_gaps VALUES (1, 7, 300, 100000, 1.5, 'abcdefgh', 'string-val')")

	var results []CaseResult

	results = append(results, paramCase(ctx, db, log, "param_TINYINT_int8", "SELECT id FROM typed_gaps WHERE t = ?", "int8", "7", int8(7)))
	results = append(results, paramCase(ctx, db, log, "param_TINYINT_int64", "SELECT id FROM typed_gaps WHERE t = ?", "int64", "7", int64(7)))
	results = append(results, paramCase(ctx, db, log, "param_SMALLINT_int16", "SELECT id FROM typed_gaps WHERE s = ?", "int16", "300", int16(300)))
	results = append(results, paramCase(ctx, db, log, "param_SMALLINT_int64", "SELECT id FROM typed_gaps WHERE s = ?", "int64", "300", int64(300)))
	results = append(results, paramCase(ctx, db, log, "param_INT_int32", "SELECT id FROM typed_gaps WHERE i = ?", "int32", "100000", int32(100000)))
	results = append(results, paramCase(ctx, db, log, "param_INT_int64", "SELECT id FROM typed_gaps WHERE i = ?", "int64", "100000", int64(100000)))
	results = append(results, paramCase(ctx, db, log, "param_FLOAT_float32", "SELECT id FROM typed_gaps WHERE f = ?", "float32", "1.5", float32(1.5)))
	results = append(results, paramCase(ctx, db, log, "param_FLOAT_float64", "SELECT id FROM typed_gaps WHERE f = ?", "float64", "1.5", float64(1.5)))
	results = append(results, paramCase(ctx, db, log, "param_CHAR", "SELECT id FROM typed_gaps WHERE c = ?", "string", "abcdefgh", "abcdefgh"))
	results = append(results, paramCase(ctx, db, log, "param_STRING", "SELECT id FROM typed_gaps WHERE str = ?", "string", "string-val", "string-val"))

	results = append(results, resultCase(ctx, db, log, "result_TINYINT", "SELECT t FROM typed_gaps WHERE id = ?", int64(1)))
	results = append(results, resultCase(ctx, db, log, "result_SMALLINT", "SELECT s FROM typed_gaps WHERE id = ?", int64(1)))
	results = append(results, resultCase(ctx, db, log, "result_INT", "SELECT i FROM typed_gaps WHERE id = ?", int64(1)))
	results = append(results, resultCase(ctx, db, log, "result_FLOAT", "SELECT f FROM typed_gaps WHERE id = ?", int64(1)))
	results = append(results, resultCase(ctx, db, log, "result_CHAR", "SELECT c FROM typed_gaps WHERE id = ?", int64(1)))
	results = append(results, resultCase(ctx, db, log, "result_STRING", "SELECT str FROM typed_gaps WHERE id = ?", int64(1)))
	results = append(results, resultCase(ctx, db, log, "result_multi_gaps", "SELECT t, s, i, f, c, str FROM typed_gaps WHERE id = ?", int64(1)))

	payload, _ := json.MarshalIndent(map[string]any{
		"client":            "go-sql-driver/mysql@v1.9.2",
		"server_prep":       true,
		"interpolateParams": false,
		"dsn":               dsn,
		"note":              "本地补测，不是客户端验收；不把 M7-03/M7 写成通过",
		"cases":             results,
	}, "", "  ")
	if err := os.WriteFile(outPath, payload, 0o644); err != nil {
		fatal("write: %v", err)
	}
	log("wrote %s cases=%d", outPath, len(results))
	for _, r := range results {
		if r.Threw {
			log("CASE_ERR %s | %d/%s | %s", r.Name, r.ErrorCode, r.SQLState, r.ErrorText)
		} else {
			log("CASE_OK %s | ret=%s seen=%s", r.Name, r.ReturnedValue, r.SeenType)
		}
	}
}


func paramCase(ctx context.Context, db *sql.DB, log func(string, ...any), name, sqlText, clientType, bound string, arg any) CaseResult {
	r := CaseResult{Kind: "param_bind", Name: name, SQL: sqlText, ClientType: clientType, BoundValue: bound, BinaryRowHint: "COM_STMT_PREPARE/EXECUTE/CLOSE"}
	stmt, err := db.PrepareContext(ctx, sqlText)
	if err != nil {
		fillErr(&r, err)
		r.Detail = "Prepare 失败"
		log("%s prepare_err %v", name, err)
		return r
	}
	defer stmt.Close()
	rows, err := stmt.QueryContext(ctx, arg)
	if err != nil {
		fillErr(&r, err)
		r.Detail = "Execute/Query 失败"
		log("%s exec_err %v", name, err)
		return r
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id sql.NullInt64
		if err := rows.Scan(&id); err != nil {
			fillErr(&r, err)
			r.Detail = "Scan 失败"
			return r
		}
		if id.Valid {
			ids = append(ids, fmt.Sprintf("%d", id.Int64))
		} else {
			ids = append(ids, "NULL")
		}
	}
	if err := rows.Err(); err != nil {
		fillErr(&r, err)
		r.Detail = "rows.Err"
		return r
	}
	r.ReturnedValue = "ids=[" + strings.Join(ids, ",") + "]"
	r.Detail = "参数绑定成功（实际协议类型以抓包为准）"
	log("%s ok %s", name, r.ReturnedValue)
	return r
}

func paramSelectQ(ctx context.Context, db *sql.DB, log func(string, ...any), name, sqlText, clientType, bound string, arg any) CaseResult {
	r := CaseResult{Kind: "param_bind", Name: name, SQL: sqlText, ClientType: clientType, BoundValue: bound, BinaryRowHint: "SELECT ?"}
	stmt, err := db.PrepareContext(ctx, sqlText)
	if err != nil {
		fillErr(&r, err)
		r.Detail = "Prepare 失败"
		return r
	}
	defer stmt.Close()
	rows, err := stmt.QueryContext(ctx, arg)
	if err != nil {
		fillErr(&r, err)
		r.Detail = "Execute 失败"
		return r
	}
	defer rows.Close()
	if !rows.Next() {
		r.ReturnedValue = "empty"
		r.Detail = "无行"
		return r
	}
	var v any
	if err := rows.Scan(&v); err != nil {
		fillErr(&r, err)
		r.Detail = "Scan 失败"
		return r
	}
	ctypes, _ := rows.ColumnTypes()
	seen := fmt.Sprintf("%T", v)
	if len(ctypes) > 0 {
		seen = ctypes[0].DatabaseTypeName() + "/" + seen
	}
	r.SeenType = seen
	r.ReturnedValue = fmtValue(v)
	r.Detail = "SELECT ? 成功"
	log("%s ok ret=%s seen=%s", name, r.ReturnedValue, r.SeenType)
	return r
}

func resultCase(ctx context.Context, db *sql.DB, log func(string, ...any), name, sqlText string, arg any) CaseResult {
	r := CaseResult{Kind: "result_decode", Name: name, SQL: sqlText, BoundValue: fmt.Sprint(arg), BinaryRowHint: "二进制结果行"}
	stmt, err := db.PrepareContext(ctx, sqlText)
	if err != nil {
		fillErr(&r, err)
		r.Detail = "Prepare 失败"
		return r
	}
	defer stmt.Close()
	var rows *sql.Rows
	if arg == nil && !strings.Contains(sqlText, "?") {
		rows, err = stmt.QueryContext(ctx)
	} else {
		rows, err = stmt.QueryContext(ctx, arg)
	}
	if err != nil {
		fillErr(&r, err)
		r.Detail = "Execute 失败"
		return r
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	ctypes, _ := rows.ColumnTypes()
	typeNames := make([]string, len(ctypes))
	for i, ct := range ctypes {
		typeNames[i] = ct.DatabaseTypeName()
	}
	if !rows.Next() {
		r.ReturnedValue = "empty"
		r.SeenType = strings.Join(typeNames, ",")
		r.Detail = "无行"
		return r
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		fillErr(&r, err)
		r.Detail = "Scan 失败"
		return r
	}
	parts := make([]string, len(vals))
	goTypes := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = fmtValue(v)
		goTypes[i] = fmt.Sprintf("%T", v)
	}
	r.ReturnedValue = strings.Join(parts, " | ")
	r.SeenType = "db=[" + strings.Join(typeNames, ",") + "] go=[" + strings.Join(goTypes, ",") + "]"
	r.Detail = "结果解码成功"
	log("%s ok ret=%s seen=%s", name, r.ReturnedValue, r.SeenType)
	return r
}

func fillErr(r *CaseResult, err error) {
	r.Threw = true
	r.ErrorText = err.Error()
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		r.ErrorCode = int(me.Number)
		r.SQLState = string(me.SQLState[:])
	}
}

func fmtValue(v any) string {
	switch t := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		hex := make([]string, len(t))
		for i, b := range t {
			hex[i] = fmt.Sprintf("%02X", b)
		}
		return "bytes:" + strings.Join(hex, "") + "/str:" + string(t)
	case time.Time:
		return t.Format("2006-01-02 15:04:05.999999")
	default:
		return fmt.Sprintf("%v", t)
	}
}

func mustExec(ctx context.Context, db *sql.DB, log func(string, ...any), q string) {
	if _, err := db.ExecContext(ctx, q); err != nil {
		fatal("Exec %q: %v", q, err)
	}
	log("setup_ok %s", q)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(2)
}
