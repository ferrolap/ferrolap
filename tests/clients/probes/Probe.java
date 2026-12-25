import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

// 单文件启动。保留驱动默认初始化路径，并使用文本协议的 Statement。
class Probe {
    public static void main(String[] args) throws Exception {
        var db = System.getenv("PROBE_DB");
        var plugin = System.getenv("PROBE_AUTH_PLUGIN");
        // 回放从不切换只读状态，避免 DDL/DML 前查询 transaction_read_only。
        var url = "jdbc:mysql://127.0.0.1:" + System.getenv("PROBE_PORT")
                + "/" + (db == null ? "" : db) + "?sslMode=DISABLED&readOnlyPropagatesToServer=false";
        if (plugin != null && !plugin.isBlank()) {
            url += "&defaultAuthenticationPlugin=" + plugin;
        }
        DriverManager.setLoginTimeout(5);
        int statements = 0, ok = 0, err = 0, failed = 0;
        try (var connection = DriverManager.getConnection(
                url, System.getenv("PROBE_USER"), System.getenv("MYSQL_PWD"));
             var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            boolean inComment = false;
            for (String sql; (sql = input.readLine()) != null;) {
                // 一行一条回放指令，跳过空行和普通注释，保留 MySQL 可执行注释。
                String original = sql;
                boolean continuedComment = inComment;
                sql = sql.stripLeading();
                while (inComment || (sql.startsWith("/*") && !sql.startsWith("/*!"))) {
                    int end = sql.indexOf("*/", inComment ? 0 : 2);
                    inComment = end < 0;
                    if (inComment) {
                        break;
                    }
                    sql = sql.substring(end + 2).stripLeading();
                }
                if (inComment || sql.isBlank() || sql.startsWith("#")
                        || sql.equals("--") || (sql.startsWith("--")
                        && Character.isWhitespace(sql.charAt(2)))) {
                    continue;
                }
                System.out.println("> " + sql);
                statements++;
                try {
                    if (sql.equals(":ping")) {
                        if (!connection.isValid(5)) {
                            throw new SQLException("连接探活失败", "08000", 0);
                        }
                    } else if (sql.startsWith(":db ")) {
                        connection.setCatalog(sql.substring(4));
                    } else {
                        // Connector/J 的 Statement 绑定创建时的 catalog。
                        try (var statement = connection.createStatement()) {
                            query(statement, continuedComment ? sql : original);
                        }
                    }
                    System.out.println("PROBE_STMT\tok");
                    ok++;
                } catch (SQLException error) {
                    System.err.printf("%d / %s%n", error.getErrorCode(), error.getSQLState());
                    error.printStackTrace();
                    if (serverError(error)) {
                        System.out.printf("PROBE_STMT\terr\t%d\t%s%n",
                                error.getErrorCode(), error.getSQLState());
                        err++;
                    } else {
                        System.out.printf("PROBE_STMT\tfailed\t%d\t%s%n",
                                error.getErrorCode(), error.getSQLState());
                        failed++;
                    }
                }
            }
        } catch (SQLException error) {
            System.err.printf("%d / %s%n", error.getErrorCode(), error.getSQLState());
            throw error;
        } finally {
            System.out.printf("PROBE_REPLAY\tdone\tstatements=%d\tok=%d\terr=%d\tfailed=%d%n",
                    statements, ok, err, failed);
        }
        if (failed > 0) {
            System.exit(1);
        }
    }

    private static boolean serverError(SQLException error) {
        int code = error.getErrorCode();
        return code > 0 && code < 2000;
    }

    private static void query(Statement statement, String sql) throws SQLException {
        boolean hasResult = statement.execute(sql);
        while (true) {
            if (hasResult) {
                try (ResultSet result = statement.getResultSet()) {
                    var meta = result.getMetaData();
                    for (int i = 1; i <= meta.getColumnCount(); i++) {
                        System.out.printf("%s %s %d%n", meta.getColumnLabel(i), meta.getColumnTypeName(i),
                                meta.getScale(i));
                    }
                    while (result.next()) {
                        for (int i = 1; i <= meta.getColumnCount(); i++) {
                            System.out.print((i == 1 ? "" : "\t") + result.getString(i));
                        }
                        System.out.println();
                    }
                }
            }
            hasResult = statement.getMoreResults();
            if (!hasResult && statement.getUpdateCount() == -1) {
                break;
            }
        }
    }
}
