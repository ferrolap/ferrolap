import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** M7 预处理参数类型实现重测。useServerPrepStmts=true。每用例独立连接。含 JSON。 */
public class PreparedTypeProbe {
    record CaseResult(
            String kind, String name, String sql, String clientType, String boundValue,
            boolean threw, int errorCode, String sqlState, String errorText,
            String returnedValue, String seenType, String binaryRowHint, String detail) {}

    static String host, port, user, password, url;

    public static void main(String[] args) throws Exception {
        host = env("PROBE_HOST", "127.0.0.1");
        port = env("PROBE_PORT", "57995");
        user = env("PROBE_USER", "root");
        password = env("MYSQL_PWD", "");
        String driverVer = env("PROBE_DRIVER_VERSION", "unknown");
        String outPath = env("PROBE_OUT", "probe-jdbc-results.json");
        String logPath = env("PROBE_LOG", "probe-jdbc.log");
        boolean includeNull = !"0".equals(env("PROBE_INCLUDE_NULL", "1"));

        url = "jdbc:mysql://" + host + ":" + port
                + "/?sslMode=DISABLED"
                + "&useServerPrepStmts=true"
                + "&readOnlyPropagatesToServer=false"
                + "&connectTimeout=10000"
                + "&socketTimeout=30000";

        StringBuilder log = new StringBuilder();
        logf(log, "driver=mysql-connector-j-" + driverVer);
        logf(log, "url=" + url);
        logf(log, "useServerPrepStmts=true sslMode=DISABLED per_case_connection=true");

        DriverManager.setLoginTimeout(10);
        try (Connection setup = connect()) {
            logf(log, "connect_ok setup");
            setupDb(setup, log);
        }

        List<CaseResult> results = new ArrayList<>();
        // 非 NULL 用例先跑；setNull 可能打垮 opensrv worker，放最后并由 PROBE_INCLUDE_NULL 控制
        results.add(paramBind("param_BOOL", "SELECT id FROM typed WHERE b = ?", "setBoolean", "true",
                ps -> ps.setBoolean(1, true), log));
        results.add(paramBind("param_INT", "SELECT id FROM typed WHERE i = ?", "setLong", "42",
                ps -> ps.setLong(1, 42L), log));
        results.add(paramBind("param_FLOAT_double", "SELECT id FROM typed WHERE f = ?", "setDouble", "3.5",
                ps -> ps.setDouble(1, 3.5d), log));
        results.add(paramBind("param_DECIMAL_BigDecimal", "SELECT id FROM typed WHERE d = ?", "setBigDecimal", "12.34",
                ps -> ps.setBigDecimal(1, new BigDecimal("12.34")), log));
        results.add(paramBind("param_DATE", "SELECT id FROM typed WHERE dt = ?", "setDate", "2024-06-15",
                ps -> ps.setDate(1, Date.valueOf("2024-06-15")), log));
        results.add(paramBind("param_DATETIME", "SELECT id FROM typed WHERE ts = ?", "setTimestamp", "2024-06-15 13:45:30",
                ps -> ps.setTimestamp(1, Timestamp.valueOf("2024-06-15 13:45:30")), log));
        results.add(paramBind("param_STRING", "SELECT id FROM typed WHERE s = ?", "setString", "hello",
                ps -> ps.setString(1, "hello"), log));
        results.add(paramBind("param_BINARY_utf8", "SELECT id FROM typed WHERE s = ?", "setBytes(utf8)", "hello",
                ps -> ps.setBytes(1, "hello".getBytes(java.nio.charset.StandardCharsets.UTF_8)), log));
        results.add(paramBind("param_BINARY_non_utf8", "SELECT id FROM typed WHERE vb = ?", "setBytes(0x00FF)", "0x00FF",
                ps -> ps.setBytes(1, new byte[]{0x00, (byte) 0xFF}), log));
        results.add(paramBind("param_JSON", "SELECT id FROM typed WHERE j = ?", "setString(json)", "{\"a\":1}",
                ps -> ps.setString(1, "{\"a\":1}"), log));
        results.add(paramSelectQ("param_SELECT_Q_INT", "setLong", "7", ps -> ps.setLong(1, 7L), log));
        results.add(paramSelectQ("param_SELECT_Q_STRING", "setString", "abc", ps -> ps.setString(1, "abc"), log));
        results.add(paramSelectQ("param_SELECT_Q_FLOAT", "setDouble", "1.25", ps -> ps.setDouble(1, 1.25d), log));

        results.add(resultDecode("result_BOOL", "SELECT b FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_INT", "SELECT i FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_FLOAT", "SELECT f FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_DECIMAL", "SELECT d FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_DATE", "SELECT dt FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_DATETIME", "SELECT ts FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_STRING", "SELECT s FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_VARBINARY", "SELECT vb FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_JSON", "SELECT j FROM typed WHERE id = ?", true, log));
        results.add(resultDecode("result_NULL_literal", "SELECT CAST(NULL AS INT)", false, log));
        results.add(resultDecode("result_multi_cols",
                "SELECT b, i, f, d, dt, ts, s, vb, j FROM typed WHERE id = ?", true, log));

        if (includeNull) {
            results.add(0, paramNull(log)); // 记录在列表前部；可能打垮服务端
        } else {
            logf(log, "SKIP param_NULL (PROBE_INCLUDE_NULL=0)");
        }

        for (CaseResult r : results) {
            if (r.threw()) logf(log, "CASE_ERR " + r.name() + " | " + r.errorCode() + "/" + r.sqlState() + " | " + r.errorText());
            else logf(log, "CASE_OK " + r.name() + " | ret=" + r.returnedValue() + " seen=" + r.seenType());
        }
        logf(log, "SUMMARY total=" + results.size());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("driver", "mysql-connector-j-" + driverVer);
        payload.put("useServerPrepStmts", true);
        payload.put("sslMode", "DISABLED");
        payload.put("url", url);
        payload.put("per_case_connection", true);
        payload.put("include_null_param", includeNull);
        List<Map<String, Object>> cases = new ArrayList<>();
        for (CaseResult r : results) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("kind", r.kind());
            m.put("name", r.name());
            m.put("sql", r.sql());
            m.put("client_type", r.clientType());
            m.put("bound_value", r.boundValue());
            m.put("threw", r.threw());
            m.put("error_code", r.errorCode());
            m.put("sqlstate", r.sqlState());
            m.put("error_text", r.errorText());
            m.put("returned_value", r.returnedValue());
            m.put("seen_type", r.seenType());
            m.put("binary_row_hint", r.binaryRowHint());
            m.put("detail", r.detail());
            cases.add(m);
        }
        payload.put("cases", cases);
        java.nio.file.Files.writeString(java.nio.file.Path.of(outPath), toJson(payload));
        logf(log, "wrote " + outPath);
        java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
        System.out.print(log);
    }

    @FunctionalInterface interface Binder { void bind(PreparedStatement ps) throws SQLException; }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    private static void setupDb(Connection conn, StringBuilder log) throws SQLException {
        try (Statement st = conn.createStatement()) {
            exec(st, log, "CREATE DATABASE IF NOT EXISTS m7_prep_type");
            exec(st, log, "USE m7_prep_type");
            exec(st, log, "DROP TABLE IF EXISTS typed");
            exec(st, log, "CREATE TABLE typed (id INT, b BOOLEAN, i BIGINT, f DOUBLE, d DECIMAL(10,2), dt DATE, ts DATETIME, s VARCHAR(64), vb VARBINARY, j JSON) DUPLICATE KEY (id)");
            exec(st, log, "INSERT INTO typed VALUES (1, TRUE, 42, 3.5, 12.34, '2024-06-15', '2024-06-15 13:45:30', 'hello', X'00FF', '{\"a\":1}')");
        }
    }

    private static void exec(Statement st, StringBuilder log, String sql) throws SQLException {
        st.execute(sql);
        logf(log, "setup_ok " + sql);
    }

    private static CaseResult paramNull(StringBuilder log) {
        String name = "param_NULL";
        String sql = "SELECT id FROM typed WHERE id = ?";
        try (Connection conn = connect();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            // 切库：新连接默认无库
            try (Statement st = conn.createStatement()) { st.execute("USE m7_prep_type"); }
            ps.setNull(1, Types.INTEGER);
            try (ResultSet rs = ps.executeQuery()) {
                List<String> ids = new ArrayList<>();
                while (rs.next()) ids.add(String.valueOf(rs.getInt(1)));
                String ret = "ids=[" + String.join(",", ids) + "]";
                logf(log, name + " ok " + ret);
                return ok("param_bind", name, sql, "setNull(INTEGER)", "<null>", ret, "", "参数绑定成功");
            }
        } catch (SQLException e) {
            CaseResult r = err("param_bind", name, sql, "setNull(INTEGER)", "<null>", e);
            logf(log, name + " err " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            return r;
        }
    }

    private static CaseResult paramBind(String name, String sql, String clientType, String bound,
                                        Binder binder, StringBuilder log) {
        try (Connection conn = connect()) {
            try (Statement st = conn.createStatement()) { st.execute("USE m7_prep_type"); }
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                binder.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    List<String> ids = new ArrayList<>();
                    while (rs.next()) {
                        int v = rs.getInt(1);
                        ids.add(rs.wasNull() ? "NULL" : String.valueOf(v));
                    }
                    String ret = "ids=[" + String.join(",", ids) + "]";
                    logf(log, name + " ok " + ret);
                    return ok("param_bind", name, sql, clientType, bound, ret, "", "参数绑定成功");
                }
            }
        } catch (SQLException e) {
            CaseResult r = err("param_bind", name, sql, clientType, bound, e);
            logf(log, name + " err " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            return r;
        }
    }

    private static CaseResult paramSelectQ(String name, String clientType, String bound,
                                           Binder binder, StringBuilder log) {
        String sql = "SELECT ?";
        try (Connection conn = connect();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            binder.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return ok("param_bind", name, sql, clientType, bound, "empty", "", "无行");
                Object v = rs.getObject(1);
                ResultSetMetaData md = rs.getMetaData();
                String seen = md.getColumnTypeName(1) + "/" + (v == null ? "null" : v.getClass().getName());
                String ret = fmt(v);
                logf(log, name + " ok ret=" + ret + " seen=" + seen);
                return ok("param_bind", name, sql, clientType, bound, ret, seen, "SELECT ? 成功");
            }
        } catch (SQLException e) {
            CaseResult r = err("param_bind", name, sql, clientType, bound, e);
            logf(log, name + " err " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            return r;
        }
    }

    private static CaseResult resultDecode(String name, String sql, boolean withId, StringBuilder log) {
        try (Connection conn = connect()) {
            if (sql.contains("typed")) {
                try (Statement st = conn.createStatement()) { st.execute("USE m7_prep_type"); }
            }
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                if (withId) ps.setLong(1, 1L);
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData md = rs.getMetaData();
                    int n = md.getColumnCount();
                    List<String> typeNames = new ArrayList<>();
                    for (int i = 1; i <= n; i++) typeNames.add(md.getColumnTypeName(i));
                    if (!rs.next()) {
                        return ok("result_decode", name, sql, "PreparedStatement", withId ? "1" : "",
                                "empty", String.join(",", typeNames), "无行");
                    }
                    List<String> vals = new ArrayList<>();
                    List<String> javaTypes = new ArrayList<>();
                    for (int i = 1; i <= n; i++) {
                        Object v = rs.getObject(i);
                        vals.add(fmt(v));
                        javaTypes.add(v == null ? "null" : v.getClass().getName());
                    }
                    String ret = String.join(" | ", vals);
                    String seen = "db=[" + String.join(",", typeNames) + "] java=[" + String.join(",", javaTypes) + "]";
                    logf(log, name + " ok ret=" + ret + " seen=" + seen);
                    return ok("result_decode", name, sql, "PreparedStatement", withId ? "1" : "",
                            ret, seen, "结果解码成功");
                }
            }
        } catch (SQLException e) {
            CaseResult r = err("result_decode", name, sql, "PreparedStatement", withId ? "1" : "", e);
            logf(log, name + " err " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            return r;
        }
    }

    private static CaseResult ok(String kind, String name, String sql, String clientType, String bound,
                                 String ret, String seen, String detail) {
        return new CaseResult(kind, name, sql, clientType, bound, false, 0, "", "", ret, seen,
                "useServerPrepStmts=true 期望 COM_STMT_*", detail);
    }

    private static CaseResult err(String kind, String name, String sql, String clientType, String bound, SQLException e) {
        return new CaseResult(kind, name, sql, clientType, bound, true, e.getErrorCode(),
                e.getSQLState() == null ? "" : e.getSQLState(), e.getMessage(), "", "",
                "useServerPrepStmts=true", "失败（按实际错误记录）");
    }

    private static String fmt(Object v) {
        if (v == null) return "NULL";
        if (v instanceof byte[] b) {
            StringBuilder sb = new StringBuilder("bytes:");
            for (byte x : b) sb.append(String.format("%02X", x));
            sb.append("/str:").append(new String(b, java.nio.charset.StandardCharsets.ISO_8859_1));
            return sb.toString();
        }
        return String.valueOf(v);
    }

    private static String env(String k, String def) {
        String v = System.getenv(k);
        return (v == null || v.isBlank()) ? def : v;
    }

    private static void logf(StringBuilder log, String line) {
        log.append(line).append('\n');
        System.out.println(line);
    }

    private static String toJson(Object o) {
        if (o == null) return "null";
        if (o instanceof String s) return "\"" + escape(s) + "\"";
        if (o instanceof Boolean || o instanceof Number) return o.toString();
        if (o instanceof Map<?, ?> m) {
            StringBuilder sb = new StringBuilder();
            sb.append("{\n");
            boolean first = true;
            for (var e : m.entrySet()) {
                if (!first) sb.append(",\n");
                first = false;
                sb.append("  ").append(toJson(String.valueOf(e.getKey()))).append(": ");
                sb.append(toJson(e.getValue()).replace("\n", "\n  "));
            }
            sb.append("\n}");
            return sb.toString();
        }
        if (o instanceof List<?> list) {
            StringBuilder sb = new StringBuilder();
            sb.append("[\n");
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) sb.append(",\n");
                sb.append("  ").append(toJson(list.get(i)).replace("\n", "\n  "));
            }
            sb.append("\n]");
            return sb.toString();
        }
        return toJson(String.valueOf(o));
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }
}
