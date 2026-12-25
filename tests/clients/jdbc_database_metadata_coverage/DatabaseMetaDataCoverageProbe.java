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
 * M7：Connector/J DatabaseMetaData 覆盖补充探测（不是 DBeaver，不驱动 GUI）。
 * 补通配符 tableNamePattern、types=null、schemata/tables 虚拟视图、
 * getPrimaryKeys/getIndexInfo/getImportedKeys。
 * useServerPrepStmts 保持驱动默认，连接串不写该属性。
 */
public class DatabaseMetaDataCoverageProbe {
    static final String DB = "m7_jdbc_metadata";
    static final String TABLE = "orders";

    record Call(String id, String api, Map<String, String> params, boolean ok, String error,
                List<String> columns, List<String> columnTypes, List<List<String>> rows,
                String note) {}

    static final List<Call> calls = new ArrayList<>();
    static final StringBuilder log = new StringBuilder();

    public static void main(String[] args) throws Exception {
        String host = env("PROBE_HOST", "127.0.0.1");
        String port = env("PROBE_PORT", "19042");
        String user = env("PROBE_USER", "root");
        String password = env("MYSQL_PWD", "");
        String driverVer = env("PROBE_DRIVER_VERSION", "unknown");
        String outPath = env("PROBE_OUT", "coverage-results.json");
        String logPath = env("PROBE_LOG", "coverage.log");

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
        logf("NOTE: 本程序是 Connector/J DatabaseMetaData 覆盖补充探测，不是 DBeaver；不把 DBeaver 记为通过。");
        logf("NOTE: 成功仅表示未抛 SQLException，未另做语义断言。");

        String effectiveUseServerPrep;
        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            logf("connect_ok");
            logf("connection_class=" + conn.getClass().getName());
            effectiveUseServerPrep = readEffective(conn);
            logf("effective_useServerPrepStmts=" + effectiveUseServerPrep);
            setup(conn);

            DatabaseMetaData md = conn.getMetaData();
            logf("DatabaseMetaData_class=" + md.getClass().getName());

            runGetTables(conn, md, "getTables_is_col_percent",
                    "information_schema", null, "col%",
                    new String[]{"VIEW", "SYSTEM TABLE", "TABLE"});
            runGetTables(conn, md, "getTables_is_percent",
                    "information_schema", null, "%",
                    new String[]{"VIEW", "SYSTEM TABLE", "TABLE"});
            runGetTables(conn, md, "getTables_user_percent",
                    DB, null, "%",
                    new String[]{"TABLE"});
            runGetTables(conn, md, "getTables_user_types_null",
                    DB, null, "%", null);
            runGetTables(conn, md, "getTables_is_types_null",
                    "information_schema", null, "%", null);
            runGetTables(conn, md, "getTables_is_schemata",
                    "information_schema", null, "schemata",
                    new String[]{"VIEW", "SYSTEM TABLE", "TABLE"});
            runGetTables(conn, md, "getTables_is_tables",
                    "information_schema", null, "tables",
                    new String[]{"VIEW", "SYSTEM TABLE", "TABLE"});

            runGetColumns(conn, md, "getColumns_is_col_percent",
                    "information_schema", null, "col%", "%");
            runGetColumns(conn, md, "getColumns_is_percent",
                    "information_schema", null, "%", "%");
            runGetColumns(conn, md, "getColumns_user_percent",
                    DB, null, "%", "%");

            runGetPrimaryKeys(conn, md, "getPrimaryKeys_user", DB, null, TABLE);
            runGetIndexInfo(conn, md, "getIndexInfo_user", DB, null, TABLE, false, true);
            runGetImportedKeys(conn, md, "getImportedKeys_user", DB, null, TABLE);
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
        logf("SUMMARY ok=" + ok + " error=" + bad + " total=" + calls.size()
                + " (成功仅表示未抛错，未做语义断言)");

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("driver", "mysql-connector-j-" + driverVer);
        payload.put("url", url);
        payload.put("useServerPrepStmts_in_url", "未设置");
        payload.put("useServerPrepStmts_driver_default", defaultUseServerPrep);
        payload.put("useServerPrepStmts_effective", effectiveUseServerPrep);
        payload.put("sslMode", "DISABLED");
        payload.put("note", "Connector/J DatabaseMetaData 覆盖补充探测，不是 DBeaver；成功仅表示未抛 SQLException");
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
        System.exit(0);
    }

    static void runGetTables(Connection conn, DatabaseMetaData md, String id,
                             String catalog, String schemaPattern, String tableNamePattern,
                             String[] types) {
        String typesStr = types == null ? "null" : String.join(",", types);
        Map<String, String> p = params(
                "catalog", catalog,
                "schemaPattern", schemaPattern,
                "tableNamePattern", tableNamePattern,
                "types", typesStr);
        marker(conn, "BEFORE:" + id);
        logf("---- " + id + " catalog=" + catalog + " schemaPattern=" + schemaPattern
                + " tableNamePattern=" + tableNamePattern + " types=" + typesStr);
        try (ResultSet rs = md.getTables(catalog, schemaPattern, tableNamePattern, types)) {
            absorb(id, "DatabaseMetaData.getTables(...)", p, rs,
                    "catalog=" + catalog + " schemaPattern=" + schemaPattern
                            + " tableNamePattern=" + tableNamePattern + " types=" + typesStr);
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getTables(...)", p, e);
        }
        marker(conn, "AFTER:" + id);
    }

    static void runGetColumns(Connection conn, DatabaseMetaData md, String id,
                              String catalog, String schemaPattern, String tableNamePattern,
                              String columnNamePattern) {
        Map<String, String> p = params(
                "catalog", catalog,
                "schemaPattern", schemaPattern,
                "tableNamePattern", tableNamePattern,
                "columnNamePattern", columnNamePattern);
        marker(conn, "BEFORE:" + id);
        logf("---- " + id + " catalog=" + catalog + " schemaPattern=" + schemaPattern
                + " tableNamePattern=" + tableNamePattern + " columnNamePattern=" + columnNamePattern);
        try (ResultSet rs = md.getColumns(catalog, schemaPattern, tableNamePattern, columnNamePattern)) {
            absorb(id, "DatabaseMetaData.getColumns(...)", p, rs,
                    "catalog=" + catalog + " schemaPattern=" + schemaPattern
                            + " tableNamePattern=" + tableNamePattern
                            + " columnNamePattern=" + columnNamePattern);
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getColumns(...)", p, e);
        }
        marker(conn, "AFTER:" + id);
    }

    static void runGetPrimaryKeys(Connection conn, DatabaseMetaData md, String id,
                                  String catalog, String schema, String table) {
        Map<String, String> p = params("catalog", catalog, "schema", schema, "table", table);
        marker(conn, "BEFORE:" + id);
        logf("---- " + id + " catalog=" + catalog + " schema=" + schema + " table=" + table);
        try (ResultSet rs = md.getPrimaryKeys(catalog, schema, table)) {
            absorb(id, "DatabaseMetaData.getPrimaryKeys(...)", p, rs,
                    "catalog=" + catalog + " schema=" + schema + " table=" + table);
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getPrimaryKeys(...)", p, e);
        }
        marker(conn, "AFTER:" + id);
    }

    static void runGetIndexInfo(Connection conn, DatabaseMetaData md, String id,
                                String catalog, String schema, String table,
                                boolean unique, boolean approximate) {
        Map<String, String> p = params(
                "catalog", catalog, "schema", schema, "table", table,
                "unique", String.valueOf(unique),
                "approximate", String.valueOf(approximate));
        marker(conn, "BEFORE:" + id);
        logf("---- " + id + " catalog=" + catalog + " schema=" + schema + " table=" + table
                + " unique=" + unique + " approximate=" + approximate);
        try (ResultSet rs = md.getIndexInfo(catalog, schema, table, unique, approximate)) {
            absorb(id, "DatabaseMetaData.getIndexInfo(...)", p, rs,
                    "catalog=" + catalog + " schema=" + schema + " table=" + table
                            + " unique=" + unique + " approximate=" + approximate);
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getIndexInfo(...)", p, e);
        }
        marker(conn, "AFTER:" + id);
    }

    static void runGetImportedKeys(Connection conn, DatabaseMetaData md, String id,
                                   String catalog, String schema, String table) {
        Map<String, String> p = params("catalog", catalog, "schema", schema, "table", table);
        marker(conn, "BEFORE:" + id);
        logf("---- " + id + " catalog=" + catalog + " schema=" + schema + " table=" + table);
        try (ResultSet rs = md.getImportedKeys(catalog, schema, table)) {
            absorb(id, "DatabaseMetaData.getImportedKeys(...)", p, rs,
                    "catalog=" + catalog + " schema=" + schema + " table=" + table);
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getImportedKeys(...)", p, e);
        }
        marker(conn, "AFTER:" + id);
    }

    static void setup(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            for (String sql : new String[] {
                    "CREATE DATABASE IF NOT EXISTS " + DB,
                    "DROP TABLE IF EXISTS " + DB + "." + TABLE,
                    "CREATE TABLE " + DB + "." + TABLE
                            + " (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2))"
                            + " DUPLICATE KEY (id)",
                    "INSERT INTO " + DB + "." + TABLE + " VALUES (1, 'a', 1.50), (2, 'b', 2.25)",
                    "USE " + DB }) {
                st.execute(sql);
                logf("setup_ok " + sql);
            }
        }
    }

    static void marker(Connection conn, String tag) {
        try (Statement st = conn.createStatement()) {
            st.executeQuery("SELECT '" + tag + "' AS m7_jdbc_metadata_marker");
            logf("marker " + tag);
        } catch (SQLException e) {
            logf("marker_fail " + tag + " " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
        }
    }

    static void callGetSchemas(DatabaseMetaData md) {
        String id = "getSchemas";
        logf("---- " + id + "()");
        Map<String, String> p = params();
        try (ResultSet rs = md.getSchemas()) {
            absorb(id, "DatabaseMetaData.getSchemas()", p, rs, "无参 getSchemas()");
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getSchemas()", p, e);
        }
    }

    static void callGetCatalogs(DatabaseMetaData md) {
        String id = "getCatalogs";
        logf("---- " + id + "()");
        Map<String, String> p = params();
        try (ResultSet rs = md.getCatalogs()) {
            absorb(id, "DatabaseMetaData.getCatalogs()", p, rs, "无参 getCatalogs()");
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getCatalogs()", p, e);
        }
    }

    static void callGetTables(DatabaseMetaData md, String id, Map<String, String> p,
                              String catalog, String schemaPattern, String tableNamePattern, String[] types) {
        logf("---- " + id + " catalog=" + catalog + " schemaPattern=" + schemaPattern
                + " tableNamePattern=" + tableNamePattern + " types=" + String.join(",", types));
        try (ResultSet rs = md.getTables(catalog, schemaPattern, tableNamePattern, types)) {
            absorb(id, "DatabaseMetaData.getTables(...)", p, rs,
                    "catalog=" + catalog + " schemaPattern=" + schemaPattern
                            + " tableNamePattern=" + tableNamePattern
                            + " types=[" + String.join(",", types) + "]");
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getTables(...)", p, e);
        }
    }

    static void callGetColumns(DatabaseMetaData md, String id, Map<String, String> p,
                               String catalog, String schemaPattern, String tableNamePattern,
                               String columnNamePattern) {
        logf("---- " + id + " catalog=" + catalog + " schemaPattern=" + schemaPattern
                + " tableNamePattern=" + tableNamePattern + " columnNamePattern=" + columnNamePattern);
        try (ResultSet rs = md.getColumns(catalog, schemaPattern, tableNamePattern, columnNamePattern)) {
            absorb(id, "DatabaseMetaData.getColumns(...)", p, rs,
                    "catalog=" + catalog + " schemaPattern=" + schemaPattern
                            + " tableNamePattern=" + tableNamePattern
                            + " columnNamePattern=" + columnNamePattern);
        } catch (SQLException e) {
            fail(id, "DatabaseMetaData.getColumns(...)", p, e);
        }
    }

    static void absorb(String id, String api, Map<String, String> p, ResultSet rs, String note)
            throws SQLException {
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
                Object v = rs.getObject(i);
                row.add(v == null ? null : String.valueOf(v));
            }
            rows.add(row);
        }
        logf("columns=" + cols);
        logf("columnTypes=" + types);
        logf("rowCount=" + rows.size());
        int limit = Math.min(rows.size(), 128);
        for (int r = 0; r < limit; r++) logf("row[" + r + "]=" + fmt(rows.get(r)));
        if (rows.size() > limit) logf("... truncated, total rows=" + rows.size());
        calls.add(new Call(id, api, p, true, "", cols, types, rows,
                note + "；成功仅表示未抛错，未做语义断言"));
    }

    static void fail(String id, String api, Map<String, String> p, SQLException e) {
        String err = e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage();
        logf("ERROR " + err);
        calls.add(new Call(id, api, p, false, err, List.of(), List.of(), List.of(),
                "复现：同一连接串调用 " + api + "；期望：不抛错并返回元数据结果集；实际：" + err));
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
