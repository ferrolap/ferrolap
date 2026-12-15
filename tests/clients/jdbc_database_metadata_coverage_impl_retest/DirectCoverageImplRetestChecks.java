import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * M7：直连对照 information_schema.columns / SHOW FULL COLUMNS / DESC。
 * 同一服务、同一建表定义，供与 DatabaseMetaData.getColumns 逐列比对。
 * 不是 DBeaver。
 */
public class DirectCoverageImplRetestChecks {
    static final String DB = "m7_jdbc_metadata";
    static final String TABLE = "orders";
    static final StringBuilder log = new StringBuilder();

    public static void main(String[] args) throws Exception {
        String host = env("PROBE_HOST", "127.0.0.1");
        String port = env("PROBE_PORT", "19042");
        String user = env("PROBE_USER", "root");
        String password = env("MYSQL_PWD", "");
        String outPath = env("PROBE_OUT", "direct-compare.json");
        String logPath = env("PROBE_LOG", "direct-compare.log");

        String url = "jdbc:mysql://" + host + ":" + port + "/?sslMode=DISABLED"
                + "&connectTimeout=10000&socketTimeout=30000";

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("url", url);
        payload.put("sslMode", "DISABLED");
        payload.put("note", "直连核对 COLUMN_KEY/NUMERIC_SCALE/tables 虚拟视图，不是 DatabaseMetaData；不是 DBeaver；非验收通过");

        log.append("url=").append(url).append('\n');

        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE IF NOT EXISTS " + DB);
            st.execute("CREATE TABLE IF NOT EXISTS " + DB + "." + TABLE
                    + " (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2))"
                    + " DUPLICATE KEY (id)");

            List<Map<String, Object>> queries = new ArrayList<>();
            queries.add(run(st, "is_tables_views",
                    "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables "
                            + "WHERE table_schema = 'information_schema' ORDER BY TABLE_NAME"));
            queries.add(run(st, "is_columns_orders_key_scale",
                    "SELECT COLUMN_NAME, COLUMN_KEY, NUMERIC_SCALE, DATA_TYPE, NUMERIC_PRECISION "
                            + "FROM information_schema.columns WHERE table_schema = '" + DB
                            + "' AND table_name = '" + TABLE + "' ORDER BY ordinal_position"));
            queries.add(run(st, "show_full_columns_orders",
                    "SHOW FULL COLUMNS FROM " + DB + "." + TABLE));
            queries.add(run(st, "desc_orders", "DESC " + DB + "." + TABLE));
            queries.add(run(st, "is_columns_integer_scale",
                    "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NUMERIC_SCALE "
                            + "FROM information_schema.columns WHERE table_schema = 'information_schema' "
                            + "AND table_name = 'columns' AND lower(DATA_TYPE) IN ('bigint','int','tinyint','smallint') "
                            + "ORDER BY ordinal_position"));
            queries.add(run(st, "is_columns_orders_full",
                    "SELECT * FROM information_schema.columns WHERE table_schema = '" + DB
                            + "' AND table_name = '" + TABLE + "' ORDER BY ordinal_position"));
            payload.put("queries", queries);
        }

        String json = toJson(payload);
        java.nio.file.Files.writeString(java.nio.file.Path.of(outPath), json);
        java.nio.file.Files.writeString(java.nio.file.Path.of(logPath), log.toString());
        System.out.println("wrote " + outPath);
    }

    static Map<String, Object> run(Statement st, String id, String sql) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("sql", sql);
        try (ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            int n = md.getColumnCount();
            List<String> cols = new ArrayList<>();
            for (int i = 1; i <= n; i++) cols.add(md.getColumnLabel(i));
            List<List<String>> rows = new ArrayList<>();
            while (rs.next()) {
                List<String> row = new ArrayList<>();
                for (int i = 1; i <= n; i++) {
                    Object v = rs.getObject(i);
                    row.add(v == null ? null : String.valueOf(v));
                }
                rows.add(row);
            }
            m.put("ok", true);
            m.put("error", "");
            m.put("columns", cols);
            m.put("rowCount", rows.size());
            m.put("rows", rows);
            System.out.println(id + " rows=" + rows.size() + " cols=" + cols.size());
        } catch (Exception e) {
            m.put("ok", false);
            m.put("error", e.toString());
            m.put("columns", List.of());
            m.put("rowCount", 0);
            m.put("rows", List.of());
            System.out.println(id + " ERROR " + e);
        }
        return m;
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

    static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }
}
