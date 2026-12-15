import java.sql.*;
public class NullOnly {
  public static void main(String[] a) throws Exception {
    String port = System.getenv().getOrDefault("PROBE_PORT", "57995");
    String url = "jdbc:mysql://127.0.0.1:" + port
      + "/?sslMode=DISABLED&useServerPrepStmts=true&readOnlyPropagatesToServer=false&connectTimeout=10000&socketTimeout=30000";
    String ver = System.getenv().getOrDefault("PROBE_DRIVER_VERSION", "?");
    System.out.println("driver=mysql-connector-j-" + ver);
    System.out.println("url=" + url);
    System.out.println("null_only_start");
    try (Connection c = DriverManager.getConnection(url, "root", "")) {
      System.out.println("connect_ok");
      try (Statement st = c.createStatement()) {
        st.execute("CREATE DATABASE IF NOT EXISTS m7_prep_type");
        st.execute("USE m7_prep_type");
        st.execute("CREATE TABLE IF NOT EXISTS typed (id INT, b BOOLEAN, i BIGINT, f DOUBLE, d DECIMAL(10,2), dt DATE, ts DATETIME, s VARCHAR(64), vb VARBINARY, j JSON) DUPLICATE KEY (id)");
      }
      System.out.println("setup_ok");
      try (PreparedStatement ps = c.prepareStatement("SELECT id FROM typed WHERE id = ?")) {
        ps.setNull(1, Types.INTEGER);
        System.out.println("bound setNull(INTEGER)");
        try (ResultSet rs = ps.executeQuery()) {
          int n = 0;
          while (rs.next()) n++;
          System.out.println("NULL_OK rows=" + n);
        }
      }
      try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
        if (rs.next()) System.out.println("CONN_ALIVE after_null select1=" + rs.getInt(1));
        else System.out.println("CONN_ALIVE after_null select1=empty");
      }
    } catch (SQLException e) {
      System.out.println("NULL_ERR " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
      e.printStackTrace(System.out);
    }
    System.out.println("null_only_end");
  }
}
