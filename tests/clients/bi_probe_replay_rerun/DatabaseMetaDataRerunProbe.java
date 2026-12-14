import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * M7-01 BI 探测语句回放的本地重跑：单独调用 JDBC DatabaseMetaData（不是 DBeaver，不驱动 GUI）。
 * 测试数据沿用 BI 回放：库 m7_bi_replay，表 orders（由回放程序建好）。
 * useServerPrepStmts 保持驱动默认，连接串不写该属性。
 * 每次调用前后插入标记查询，便于抓包对应。
 */
public class DatabaseMetaDataRerunProbe {
    static final String DB = "m7_bi_replay";
    static final String TABLE = "orders";

    record Call(String id, String api, Map<String, String> params, boolean ok, String error,
                int errorCode, String sqlState, String message,
                List<String> columns, List<String> columnTypes, List<List<String>> rows, String note) {}

    static final List<Call> calls = new ArrayList<>();
    static final StringBuilder log = new StringBuilder();

    public static void main(String[] args) throws Exception {
        String host = env("PROBE_HOST", "127.0.0.1");
        String port = env("PROBE_PORT", "19061");
        String user = env("PROBE_USER", "root");
        String password = env("MYSQL_PWD", "");
        String driverVer = env("PROBE_DRIVER_VERSION", "unknown");
        String outPath = env("PROBE_OUT", "metadata-results.json");
        String logPath = env("PROBE_LOG", "metadata.log");

        String url = "jdbc:mysql://" + host + ":" + port + "/?sslMode=DISABLED"
                + "&connectTimeout=10000&socketTimeout=30000";

        Driver drv = DriverManager.getDriver(url);
        String defaultUseServerPrep = "<未找到>";
        for (DriverPropertyInfo p : drv.getPropertyInfo(url, new Properties())) {
            if (p.name.equalsIgnoreCase("useServerPrepStmts")) defaultUseServerPrep = p.value;
        }
        logf("driver=mysql-connector-j-" + driverVer + " class=" + drv.getClass().getName());
        logf("url=" + url);
        logf("useServerPrepStmts: 连接串未设置；驱动报告的默认值=" + defaultUseServerPrep);
        logf("NOTE: 本地重跑中的 DatabaseMetaData 调用记录，不是 DBeaver；不把 DBeaver 记为通过。");

        String effective = "";
        String product = "";
        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            logf("connect_ok");
            effective = readEffective(conn);
            logf("effective_useServerPrepStmts=" + effective);
            try (Statement st = conn.createStatement()) {
                st.execute("USE " + DB);
                logf("setup_ok USE " + DB);
            }
            DatabaseMetaData md = conn.getMetaData();
            logf("DatabaseMetaData_class=" + md.getClass().getName());
            product = md.getDatabaseProductName() + " / " + md.getDatabaseProductVersion();
            logf("databaseProduct=" + product);

            marker(conn, "BEFORE:getSchemas");
            call(md, "getSchemas", "getSchemas()", params(), () -> md.getSchemas());
            marker(conn, "AFTER:getSchemas");

            marker(conn, "BEFORE:getCatalogs");
            call(md, "getCatalogs", "getCatalogs()", params(), () -> md.getCatalogs());
            marker(conn, "AFTER:getCatalogs");

            marker(conn, "BEFORE:getTables_user");
            call(md, "getTables_user", "getTables(catalog, null, \"%\", [\"TABLE\"])",
                    params("catalog", DB, "schemaPattern", null, "tableNamePattern", "%", "types", "TABLE"),
                    () -> md.getTables(DB, null, "%", new String[]{"TABLE"}));
            marker(conn, "AFTER:getTables_user");

            marker(conn, "BEFORE:getTables_user_all_types");
            call(md, "getTables_user_all_types", "getTables(catalog, null, \"%\", null)",
                    params("catalog", DB, "schemaPattern", null, "tableNamePattern", "%", "types", null),
                    () -> md.getTables(DB, null, "%", null));
            marker(conn, "AFTER:getTables_user_all_types");

            marker(conn, "BEFORE:getTables_information_schema");
            call(md, "getTables_information_schema",
                    "getTables(\"information_schema\", null, \"%\", [\"VIEW\",\"SYSTEM TABLE\",\"TABLE\"])",
                    params("catalog", "information_schema", "schemaPattern", null, "tableNamePattern", "%",
                            "types", "VIEW,SYSTEM TABLE,TABLE"),
                    () -> md.getTables("information_schema", null, "%",
                            new String[]{"VIEW", "SYSTEM TABLE", "TABLE"}));
            marker(conn, "AFTER:getTables_information_schema");

            marker(conn, "BEFORE:getColumns_user");
            call(md, "getColumns_user", "getColumns(catalog, null, \"orders\", \"%\")",
                    params("catalog", DB, "schemaPattern", null, "tableNamePattern", TABLE, "columnNamePattern", "%"),
                    () -> md.getColumns(DB, null, TABLE, "%"));
            marker(conn, "AFTER:getColumns_user");

            marker(conn, "BEFORE:getColumns_information_schema");
            call(md, "getColumns_information_schema",
                    "getColumns(\"information_schema\", null, \"columns\", \"%\")",
                    params("catalog", "information_schema", "schemaPattern", null, "tableNamePattern", "columns",
                            "columnNamePattern", "%"),
                    () -> md.getColumns("information_schema", null, "columns", "%"));
            marker(conn, "AFTER:getColumns_information_schema");
        } catch (SQLException e) {
            logf("FATAL " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
            java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
            throw e;
        }

        int ok = 0, bad = 0;
        for (Call c : calls) {
            if (c.ok()) ok++; else bad++;
            logf((c.ok() ? "CALL_OK " : "CALL_ERR ") + c.id() + " rows=" + c.rows().size()
                    + (c.ok() ? "" : " err=" + c.error()));
        }
        logf("SUMMARY ok=" + ok + " error=" + bad + " total=" + calls.size());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("driver", "mysql-connector-j-" + driverVer);
        payload.put("url", url);
        payload.put("useServerPrepStmts_in_url", "未设置");
        payload.put("useServerPrepStmts_driver_default", defaultUseServerPrep);
        payload.put("useServerPrepStmts_effective", effective);
        payload.put("databaseProduct", product);
        payload.put("sslMode", "DISABLED");
        payload.put("note", "本地重跑中的 DatabaseMetaData 调用记录，不是 DBeaver；成功仅表示未抛 SQLException");
        payload.put("ok", ok);
        payload.put("error", bad);
        List<Map<String, Object>> list = new ArrayList<>();
        for (Call c : calls) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", c.id());
            m.put("api", c.api());
            m.put("params", c.params());
            m.put("ok", c.ok());
            m.put("error", c.error());
            m.put("errorCode", c.ok() ? null : c.errorCode());
            m.put("sqlState", c.ok() ? null : c.sqlState());
            m.put("message", c.ok() ? null : c.message());
            m.put("columns", c.columns());
            m.put("columnTypes", c.columnTypes());
            m.put("rowCount", c.rows().size());
            m.put("rows", c.rows());
            m.put("note", c.note());
            list.add(m);
        }
        payload.put("calls", list);
        java.nio.file.Files.writeString(java.nio.file.Path.of(outPath), toJson(payload));
        java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
    }

    interface RsCall { ResultSet get() throws SQLException; }

    static void call(DatabaseMetaData md, String id, String api, Map<String, String> p, RsCall f) {
        logf("---- " + id + " " + api + " params=" + p);
        try (ResultSet rs = f.get()) {
            ResultSetMetaData rmd = rs.getMetaData();
            int n = rmd.getColumnCount();
            List<String> cols = new ArrayList<>(), types = new ArrayList<>();
            for (int i = 1; i <= n; i++) {
                cols.add(rmd.getColumnLabel(i));
                types.add(rmd.getColumnTypeName(i) + "(" + rmd.getColumnType(i) + ")");
            }
            List<List<String>> rows = new ArrayList<>();
            while (rs.next()) {
                List<String> row = new ArrayList<>();
                for (int i = 1; i <= n; i++) {
                    Object v = rs.getObject(i);
                    row.add(v == null ? null : String.valueOf(v));
                }
                rows.add(row);
            }
            logf("columns(" + n + ")=" + cols);
            logf("columnTypes=" + types);
            logf("rowCount=" + rows.size());
            for (int r = 0; r < rows.size(); r++) logf("row[" + r + "]=" + fmt(rows.get(r)));
            calls.add(new Call(id, api, p, true, "", 0, null, null, cols, types, rows,
                    "成功仅表示未抛错，未做语义断言"));
        } catch (SQLException e) {
            String err = e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage();
            logf("ERROR " + err);
            calls.add(new Call(id, api, p, false, err, e.getErrorCode(), e.getSQLState(), e.getMessage(),
                    List.of(), List.of(), List.of(), "抛出 SQLException"));
        }
    }

    static void marker(Connection conn, String tag) {
        try (Statement st = conn.createStatement()) {
            st.executeQuery("SELECT '" + tag + "' AS m7_bi_rerun_md_marker");
            logf("marker " + tag);
        } catch (SQLException e) {
            logf("marker_fail " + tag + " " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
        }
    }

    static Map<String, String> params(String... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i + 1 < kv.length; i += 2) m.put(kv[i], kv[i + 1]);
        return m;
    }

    static String fmt(List<String> row) {
        List<String> out = new ArrayList<>();
        for (String v : row) out.add(v == null ? "NULL" : v);
        return "[" + String.join(" | ", out) + "]";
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

    static String env(String k, String def) {
        String v = System.getenv(k);
        return (v == null || v.isBlank()) ? def : v;
    }

    static void logf(String line) {
        log.append(line).append('\n');
        System.out.println(line);
    }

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
