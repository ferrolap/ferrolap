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

/** M7 Connector/J useServerPrepStmts=true 探测。单文件启动。 */
public class PreparedProbe {
    record CaseResult(String name, boolean pass, String detail, String observe) {}

    public static void main(String[] args) throws Exception {
        String host = env("PROBE_HOST", "127.0.0.1");
        String port = env("PROBE_PORT", "19040");
        String user = env("PROBE_USER", "root");
        String password = env("MYSQL_PWD", "");
        String driverVer = env("PROBE_DRIVER_VERSION", "unknown");
        String outPath = env("PROBE_OUT", "probe-results.json");
        String logPath = env("PROBE_LOG", "probe.log");

        String url = "jdbc:mysql://" + host + ":" + port
                + "/?sslMode=DISABLED"
                + "&useServerPrepStmts=true"
                + "&readOnlyPropagatesToServer=false"
                + "&connectTimeout=10000"
                + "&socketTimeout=30000";

        StringBuilder log = new StringBuilder();
        logf(log, "driver=mysql-connector-j-" + driverVer);
        logf(log, "url=" + redact(url));
        logf(log, "useServerPrepStmts=true sslMode=DISABLED");

        DriverManager.setLoginTimeout(10);
        List<CaseResult> results = new ArrayList<>();

        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            logf(log, "connect_ok");
            setup(conn, log);
            results.add(caseSelectNoParams(conn, log));
            results.add(caseSelectWithParams(conn, log));
            results.add(casePrepareColumns(conn, log));
            results.add(caseExecuteAfterClose(conn, log));
        } catch (SQLException e) {
            logf(log, "FATAL " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
            throw e;
        }

        int pass = 0, fail = 0;
        for (CaseResult r : results) {
            if (r.pass()) { pass++; logf(log, "CASE_PASS " + r.name() + " | " + r.observe()); }
            else { fail++; logf(log, "CASE_FAIL " + r.name() + " | " + r.detail() + " | " + r.observe()); }
        }
        logf(log, "SUMMARY pass=" + pass + " fail=" + fail + " total=" + results.size());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("driver", "mysql-connector-j-" + driverVer);
        payload.put("useServerPrepStmts", true);
        payload.put("sslMode", "DISABLED");
        payload.put("url", redact(url));
        payload.put("pass", pass);
        payload.put("fail", fail);
        List<Map<String, Object>> cases = new ArrayList<>();
        for (CaseResult r : results) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("name", r.name()); m.put("pass", r.pass());
            m.put("detail", r.detail()); m.put("observe", r.observe());
            cases.add(m);
        }
        payload.put("cases", cases);
        java.nio.file.Files.writeString(java.nio.file.Path.of(outPath), toJson(payload));
        logf(log, "wrote " + outPath);
        java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
        System.out.print(log);
        if (fail > 0) System.exit(1);
    }

    private static void setup(Connection conn, StringBuilder log) throws SQLException {
        try (Statement st = conn.createStatement()) {
            exec(st, log, "CREATE DATABASE IF NOT EXISTS m7_jdbc_probe");
            exec(st, log, "USE m7_jdbc_probe");
            exec(st, log, "DROP TABLE IF EXISTS t");
            exec(st, log, "CREATE TABLE t (id INT, name VARCHAR(32)) DUPLICATE KEY (id)");
            exec(st, log, "INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')");
        }
    }

    private static void exec(Statement st, StringBuilder log, String sql) throws SQLException {
        st.execute(sql);
        logf(log, "setup_ok " + sql);
    }

    private static CaseResult caseSelectNoParams(Connection conn, StringBuilder log) {
        String name = "SELECT无参数_Prepare_Execute_Close";
        try (PreparedStatement ps = conn.prepareStatement("SELECT id, name FROM t ORDER BY id")) {
            try (ResultSet rs = ps.executeQuery()) {
                List<String> got = new ArrayList<>();
                while (rs.next()) got.add(rs.getInt(1) + ":" + rs.getString(2));
                String obs = "rows=[" + String.join(",", got) + "]";
                if (!"1:alice,2:bob,3:carol".equals(String.join(",", got))) return fail(name, "结果不符", obs);
                logf(log, name + " ok " + obs);
                return pass(name, obs);
            }
        } catch (SQLException e) { return fail(name, "异常", e.getMessage()); }
    }

    private static CaseResult caseSelectWithParams(Connection conn, StringBuilder log) {
        String name = "SELECT带参数_Prepare_Execute_Close";
        try (PreparedStatement ps = conn.prepareStatement("SELECT id, name FROM t WHERE id = ?")) {
            ps.setInt(1, 2);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return fail(name, "无行返回", "empty");
                int id = rs.getInt(1); String n = rs.getString(2);
                if (rs.next()) return fail(name, "多行返回", "extra");
                String obs = "id=" + id + " name=" + n;
                if (id != 2 || !"bob".equals(n)) return fail(name, "值不符", obs);
                logf(log, name + " ok " + obs);
                return pass(name, obs);
            }
        } catch (SQLException e) { return fail(name, "异常", e.getMessage()); }
    }

    private static CaseResult casePrepareColumns(Connection conn, StringBuilder log) {
        String name = "PREPARE结果列可见";
        try (PreparedStatement ps = conn.prepareStatement("SELECT id, name FROM t WHERE id = ?")) {
            ps.setInt(1, 1);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData meta = rs.getMetaData();
                int count = meta.getColumnCount();
                List<String> cols = new ArrayList<>();
                for (int i = 1; i <= count; i++) {
                    cols.add(meta.getColumnLabel(i) + "/" + meta.getColumnTypeName(i)
                            + "/nullable=" + (meta.isNullable(i) != ResultSetMetaData.columnNoNulls));
                }
                while (rs.next()) {}
                String obs = "columns=[" + String.join("; ", cols) + "] count=" + count;
                if (count != 2 || !"id".equals(meta.getColumnLabel(1)) || !"name".equals(meta.getColumnLabel(2)))
                    return fail(name, "列名/列数不符", obs);
                logf(log, name + " ok " + obs);
                return pass(name, obs);
            }
        } catch (SQLException e) { return fail(name, "异常", e.getMessage()); }
    }

    private static CaseResult caseExecuteAfterClose(Connection conn, StringBuilder log) {
        String name = "关闭后再执行报错";
        try {
            PreparedStatement ps = conn.prepareStatement("SELECT id FROM t WHERE id = ?");
            ps.close();
            try {
                ps.setInt(1, 1);
                ps.executeQuery();
                return fail(name, "关闭后执行未报错", "unexpected success");
            } catch (SQLException e) {
                String obs = "err=" + e.getMessage();
                logf(log, name + " ok " + obs);
                return pass(name, obs);
            }
        } catch (SQLException e) { return fail(name, "Prepare/Close 异常", e.getMessage()); }
    }

    private static CaseResult pass(String name, String obs) { return new CaseResult(name, true, "", obs); }
    private static CaseResult fail(String name, String detail, String obs) { return new CaseResult(name, false, detail, obs); }
    private static String env(String k, String def) { String v = System.getenv(k); return (v == null || v.isBlank()) ? def : v; }
    private static void logf(StringBuilder log, String line) { log.append(line).append('\n'); System.out.println(line); }
    private static String redact(String url) { return url; }

    private static String toJson(Object o) {
        if (o == null) return "null";
        if (o instanceof String s) return "\"" + escape(s) + "\"";
        if (o instanceof Boolean || o instanceof Number) return o.toString();
        if (o instanceof Map<?, ?> m) {
            StringBuilder sb = new StringBuilder(); sb.append("{\n"); boolean first = true;
            for (var e : m.entrySet()) {
                if (!first) sb.append(",\n"); first = false;
                sb.append("  ").append(toJson(String.valueOf(e.getKey()))).append(": ");
                sb.append(toJson(e.getValue()).replace("\n", "\n  "));
            }
            sb.append("\n}"); return sb.toString();
        }
        if (o instanceof List<?> list) {
            StringBuilder sb = new StringBuilder(); sb.append("[\n");
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) sb.append(",\n");
                sb.append("  ").append(toJson(list.get(i)).replace("\n", "\n  "));
            }
            sb.append("\n]"); return sb.toString();
        }
        return toJson(String.valueOf(o));
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }
}