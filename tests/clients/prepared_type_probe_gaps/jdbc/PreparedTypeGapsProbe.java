import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 本地补测 TINYINT/SMALLINT/INT/FLOAT/CHAR/STRING。useServerPrepStmts=true。不是客户端验收。 */
public class PreparedTypeGapsProbe {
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
        logf(log, "NOTE=本地补测 TINYINT/SMALLINT/INT/FLOAT/CHAR/STRING；不是客户端验收；不把 M7-03/M7 写成通过");

        DriverManager.setLoginTimeout(10);
        try (Connection setup = connect()) {
            logf(log, "connect_ok setup");
            setupDb(setup, log);
        }

        List<CaseResult> results = new ArrayList<>();
        results.add(paramBind("param_TINYINT_setByte", "SELECT id FROM typed_gaps WHERE t = ?", "setByte", "7",
                ps -> ps.setByte(1, (byte) 7), log));
        results.add(paramBind("param_TINYINT_setInt", "SELECT id FROM typed_gaps WHERE t = ?", "setInt", "7",
                ps -> ps.setInt(1, 7), log));
        results.add(paramBind("param_SMALLINT_setShort", "SELECT id FROM typed_gaps WHERE s = ?", "setShort", "300",
                ps -> ps.setShort(1, (short) 300), log));
        results.add(paramBind("param_SMALLINT_setInt", "SELECT id FROM typed_gaps WHERE s = ?", "setInt", "300",
                ps -> ps.setInt(1, 300), log));
        results.add(paramBind("param_INT_setInt", "SELECT id FROM typed_gaps WHERE i = ?", "setInt", "100000",
                ps -> ps.setInt(1, 100000), log));
        results.add(paramBind("param_INT_setLong", "SELECT id FROM typed_gaps WHERE i = ?", "setLong", "100000",
                ps -> ps.setLong(1, 100000L), log));
        results.add(paramBind("param_FLOAT_setFloat", "SELECT id FROM typed_gaps WHERE f = ?", "setFloat", "1.5",
                ps -> ps.setFloat(1, 1.5f), log));
        results.add(paramBind("param_FLOAT_setDouble", "SELECT id FROM typed_gaps WHERE f = ?", "setDouble", "1.5",
                ps -> ps.setDouble(1, 1.5d), log));
        results.add(paramBind("param_CHAR_setString", "SELECT id FROM typed_gaps WHERE c = ?", "setString", "abcdefgh",
                ps -> ps.setString(1, "abcdefgh"), log));
        results.add(paramBind("param_STRING_setString", "SELECT id FROM typed_gaps WHERE str = ?", "setString", "string-val",
                ps -> ps.setString(1, "string-val"), log));

        results.add(resultDecode("result_TINYINT", "SELECT t FROM typed_gaps WHERE id = ?", true, log));
        results.add(resultDecode("result_SMALLINT", "SELECT s FROM typed_gaps WHERE id = ?", true, log));
        results.add(resultDecode("result_INT", "SELECT i FROM typed_gaps WHERE id = ?", true, log));
        results.add(resultDecode("result_FLOAT", "SELECT f FROM typed_gaps WHERE id = ?", true, log));
        results.add(resultDecode("result_CHAR", "SELECT c FROM typed_gaps WHERE id = ?", true, log));
        results.add(resultDecode("result_STRING", "SELECT str FROM typed_gaps WHERE id = ?", true, log));
        results.add(resultDecode("result_multi_gaps",
                "SELECT t, s, i, f, c, str FROM typed_gaps WHERE id = ?", true, log));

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
        payload.put("note", "本地补测，不是客户端验收；不把 M7-03/M7 写成通过");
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
            exec(st, log, "CREATE DATABASE IF NOT EXISTS m7_prep_type_gaps");
            exec(st, log, "USE m7_prep_type_gaps");
            exec(st, log, "DROP TABLE IF EXISTS typed_gaps");
            exec(st, log, "CREATE TABLE typed_gaps (id INT, t TINYINT, s SMALLINT, i INT, f FLOAT, c CHAR(8), str STRING) DUPLICATE KEY (id)");
            exec(st, log, "INSERT INTO typed_gaps VALUES (1, 7, 300, 100000, 1.5, 'abcdefgh', 'string-val')");
        }
    }

    private static void exec(Statement st, StringBuilder log, String sql) throws SQLException {
        st.execute(sql);
        logf(log, "setup_ok " + sql);
    }

    private static CaseResult paramBind(String name, String sql, String clientType, String bound,
                                        Binder binder, StringBuilder log) {
        try (Connection conn = connect()) {
            try (Statement st = conn.createStatement()) { st.execute("USE m7_prep_type_gaps"); }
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
                    return ok("param_bind", name, sql, clientType, bound, ret, "", "参数绑定成功（实际协议类型以抓包为准）");
                }
            }
        } catch (SQLException e) {
            CaseResult r = err("param_bind", name, sql, clientType, bound, e);
            logf(log, name + " err " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            return r;
        }
    }

    private static CaseResult resultDecode(String name, String sql, boolean withId, StringBuilder log) {
        try (Connection conn = connect()) {
            if (sql.contains("typed_gaps")) {
                try (Statement st = conn.createStatement()) { st.execute("USE m7_prep_type_gaps"); }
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
