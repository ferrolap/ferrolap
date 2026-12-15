
import java.sql.*;
public class NullOnly {
  public static void main(String[] a) throws Exception {
    String url = "jdbc:mysql://127.0.0.1:" + System.getenv().getOrDefault("PROBE_PORT","19050")
      + "/?sslMode=DISABLED&useServerPrepStmts=true&readOnlyPropagatesToServer=false&connectTimeout=10000&socketTimeout=30000";
    String ver = System.getenv().getOrDefault("PROBE_DRIVER_VERSION","?");
    System.out.println("driver=mysql-connector-j-" + ver);
    System.out.println("url=" + url);
    try (Connection c = DriverManager.getConnection(url, "root", "")) {
      try (Statement st = c.createStatement()) {
        st.execute("CREATE DATABASE IF NOT EXISTS m7_prep_type");
        st.execute("USE m7_prep_type");
        st.execute("CREATE TABLE IF NOT EXISTS typed (id INT, b BOOLEAN, i BIGINT, f DOUBLE, d DECIMAL(10,2), dt DATE, ts DATETIME, s VARCHAR(64), vb VARBINARY) DUPLICATE KEY (id)");
      }
      try (PreparedStatement ps = c.prepareStatement("SELECT id FROM typed WHERE id = ?")) {
        ps.setNull(1, Types.INTEGER);
        System.out.println("bound setNull(INTEGER)");
        try (ResultSet rs = ps.executeQuery()) {
          int n=0; while(rs.next()) n++;
          System.out.println("NULL_OK rows="+n);
        }
      }
    } catch (SQLException e) {
      System.out.println("NULL_ERR " + e.getErrorCode() + "/" + e.getSQLState() + " " + e.getMessage());
    }
  }
}
