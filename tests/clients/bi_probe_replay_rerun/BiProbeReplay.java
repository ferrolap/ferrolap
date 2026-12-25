import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * M7 PQ-M7-01：经 Connector/J 回放 DBeaver / BI 探测语句（不驱动 GUI，不是 DBeaver 本身）。
 * useServerPrepStmts 保持驱动默认，连接串不写该属性。
 */
public class BiProbeReplay {
    static final String DB = "m7_bi_replay";

    record Probe(String id, String sql, boolean ok, String error, List<String> columns,
                 List<String> columnTypes, List<List<String>> rows, String extra) {}

    static final List<Probe> probes = new ArrayList<>();
    static final StringBuilder log = new StringBuilder();

    public static void main(String[] args) throws Exception {
        String host = env("PROBE_HOST", "127.0.0.1");
        String port = env("PROBE_PORT", "19041");
        String user = env("PROBE_USER", "root");
        String password = env("MYSQL_PWD", "");
        String driverVer = env("PROBE_DRIVER_VERSION", "unknown");
        String outPath = env("PROBE_OUT", "replay-results.json");
        String logPath = env("PROBE_LOG", "replay.log");

        // 不设置 useServerPrepStmts，保持驱动默认。
        String url = "jdbc:mysql://" + host + ":" + port + "/?sslMode=DISABLED"
                + "&connectTimeout=10000&socketTimeout=30000";

        Driver drv = DriverManager.getDriver(url);
        String defaultUseServerPrep = "<未找到>";
        for (DriverPropertyInfo p : drv.getPropertyInfo(url, new Properties())) {
            if (p.name.equalsIgnoreCase("useServerPrepStmts")) defaultUseServerPrep = p.value;
        }
        logf("driver=mysql-connector-j-" + driverVer + " class=" + drv.getClass().getName()
                + " version=" + drv.getMajorVersion() + "." + drv.getMinorVersion());
        logf("url=" + url);
        logf("useServerPrepStmts: 连接串未设置；驱动报告的默认值=" + defaultUseServerPrep);
        logf("sslMode=DISABLED（显式）");

        String effectiveUseServerPrep;
        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            logf("connect_ok");
            logf("connection_class=" + conn.getClass().getName());
            effectiveUseServerPrep = readEffective(conn);
            logf("effective_useServerPrepStmts=" + effectiveUseServerPrep);
            setup(conn);

            try (Statement st = conn.createStatement()) {
                run(st, "show_variables_like_autocommit", "SHOW VARIABLES LIKE 'autocommit'");
                run(st, "show_variables_like_percent", "SHOW VARIABLES LIKE '%'");
                run(st, "show_full_columns_user_table", "SHOW FULL COLUMNS FROM " + DB + ".orders");
                run(st, "show_full_columns_information_schema_columns",
                        "SHOW FULL COLUMNS FROM information_schema.columns");

                String setExtra;
                try {
                    boolean hasRs = st.execute("SET unknown_setting = 7");
                    SQLWarning w = st.getWarnings();
                    setExtra = "unknown_set_ok hasResultSet=" + hasRs + " updateCount=" + st.getUpdateCount()
                            + " jdbcWarnings=" + countWarnings(w) + " " + warningText(w);
                } catch (SQLException e) {
                    setExtra = "unknown_set_error " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage();
                }
                logf("SET unknown_setting = 7 -> " + setExtra);
                run(st, "show_warnings_after_unknown_set", "SHOW WARNINGS", setExtra);

                run(st, "select_connection_id", "SELECT CONNECTION_ID()");
                run(st, "information_schema_schemata",
                        "SELECT * FROM information_schema.schemata ORDER BY SCHEMA_NAME");
                run(st, "information_schema_tables",
                        "SELECT * FROM information_schema.tables WHERE TABLE_SCHEMA = '" + DB + "'");
                run(st, "information_schema_columns",
                        "SELECT * FROM information_schema.columns WHERE TABLE_SCHEMA = '" + DB
                                + "' AND TABLE_NAME = 'orders' ORDER BY ORDINAL_POSITION");
            }
        } catch (SQLException e) {
            logf("FATAL " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
            throw e;
        }

        int ok = 0, bad = 0;
        for (Probe p : probes) { if (p.ok()) ok++; else bad++; logf((p.ok() ? "PROBE_OK " : "PROBE_ERR ") + p.id()); }
        logf("SUMMARY ok=" + ok + " error=" + bad + " total=" + probes.size());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("driver", "mysql-connector-j-" + driverVer);
        payload.put("url", url);
        payload.put("useServerPrepStmts_in_url", "未设置");
        payload.put("useServerPrepStmts_driver_default", defaultUseServerPrep);
        payload.put("useServerPrepStmts_effective", effectiveUseServerPrep);
        payload.put("sslMode", "DISABLED");
        payload.put("ok", ok);
        payload.put("error", bad);
        List<Map<String, Object>> list = new ArrayList<>();
        for (Probe p : probes) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", p.id()); m.put("sql", p.sql()); m.put("ok", p.ok()); m.put("error", p.error());
            m.put("columns", p.columns()); m.put("columnTypes", p.columnTypes());
            m.put("rowCount", p.rows().size()); m.put("rows", p.rows()); m.put("extra", p.extra());
            list.add(m);
        }
        payload.put("probes", list);
        java.nio.file.Files.writeString(java.nio.file.Path.of(outPath), toJson(payload));
        java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
        if (bad > 0) System.exit(1);
    }

    static String readEffective(Connection conn) {
        try {
            Object props = conn.getClass().getMethod("getPropertySet").invoke(conn);
            Object bp = props.getClass().getMethod("getBooleanProperty", String.class)
                    .invoke(props, "useServerPrepStmts");
            return String.valueOf(bp.getClass().getMethod("getValue").invoke(bp));
        } catch (Throwable t) {
            return "<读取失败: " + t + ">";
        }
    }

    static void setup(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            for (String sql : new String[] {
                    "CREATE DATABASE IF NOT EXISTS " + DB,
                    "DROP TABLE IF EXISTS " + DB + ".orders",
                    "CREATE TABLE " + DB + ".orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)",
                    "INSERT INTO " + DB + ".orders VALUES (1, 'a', 1.50), (2, 'b', 2.25)",
                    "USE " + DB }) {
                st.execute(sql);
                logf("setup_ok " + sql);
            }
        }
    }

    static void run(Statement st, String id, String sql) { run(st, id, sql, ""); }

    static void run(Statement st, String id, String sql, String extra) {
        logf("---- " + id + ": " + sql);
        try (ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            int n = md.getColumnCount();
            List<String> cols = new ArrayList<>(), types = new ArrayList<>();
            for (int i = 1; i <= n; i++) {
                cols.add(md.getColumnLabel(i));
                types.add(md.getColumnTypeName(i) + "(" + md.getColumnType(i) + ")");
            }
            List<List<String>> rows = new ArrayList<>();
            while (rs.next()) {
                List<String> row = new ArrayList<>();
                for (int i = 1; i <= n; i++) {
                    String v = rs.getString(i);
                    row.add(v == null && rs.wasNull() ? null : v);
                }
                rows.add(row);
            }
            logf("columns(" + n + ")=" + cols);
            logf("columnTypes=" + types);
            logf("rowCount=" + rows.size());
            boolean dumpAll = !id.equals("show_variables_like_percent");
            for (int r = 0; r < rows.size(); r++) {
                if (!dumpAll && !interesting(rows.get(r))) continue;
                logf("row[" + r + "]=" + fmt(rows.get(r)));
            }
            probes.add(new Probe(id, sql, true, "", cols, types, rows, extra));
        } catch (SQLException e) {
            String err = e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage();
            logf("ERROR " + err);
            probes.add(new Probe(id, sql, false, err, List.of(), List.of(), List.of(), extra));
        }
    }

    static boolean interesting(List<String> row) {
        if (row.isEmpty() || row.get(0) == null) return false;
        String n = row.get(0).toLowerCase();
        return n.equals("autocommit") || n.equals("version") || n.equals("version_comment")
                || n.startsWith("character_set_server") || n.equals("sql_mode") || n.startsWith("lower_case");
    }

    static String fmt(List<String> row) {
        List<String> out = new ArrayList<>();
        for (String v : row) out.add(v == null ? "NULL" : v);
        return "[" + String.join(" | ", out) + "]";
    }

    static int countWarnings(SQLWarning w) { int c = 0; while (w != null) { c++; w = w.getNextWarning(); } return c; }
    static String warningText(SQLWarning w) {
        StringBuilder sb = new StringBuilder();
        while (w != null) { sb.append("{").append(w.getErrorCode()).append("/").append(w.getSQLState()).append(" ").append(w.getMessage()).append("}"); w = w.getNextWarning(); }
        return sb.toString();
    }

    static String env(String k, String def) { String v = System.getenv(k); return (v == null || v.isBlank()) ? def : v; }
    static void logf(String line) { log.append(line).append('\n'); System.out.println(line); }

    static String toJson(Object o) {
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

    static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }
}
