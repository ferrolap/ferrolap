import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.util.Map;
import java.util.Properties;

/**
 * 记录 useServerPrepStmts：连接串是否写入、驱动默认值、连接后的实际值。不执行用例。
 * 注意：Driver.getPropertyInfo 对已写入连接串的属性返回连接串中的值，因此默认值从不含该属性的
 * 连接串的 getPropertyInfo，以及驱动 PropertyDefinitions 中登记的默认值两处读取。
 */
public class PrepPropCheck {
    public static void main(String[] args) throws Exception {
        String host = System.getenv().getOrDefault("PROBE_HOST", "127.0.0.1");
        String port = System.getenv().getOrDefault("PROBE_PORT", "19073");
        String driverVer = System.getenv().getOrDefault("PROBE_DRIVER_VERSION", "unknown");
        String out = System.getenv().getOrDefault("PROBE_OUT", "prop.json");
        String url = "jdbc:mysql://" + host + ":" + port
                + "/?sslMode=DISABLED"
                + "&useServerPrepStmts=true"
                + "&readOnlyPropagatesToServer=false"
                + "&connectTimeout=10000"
                + "&socketTimeout=30000";
        String urlNoProp = "jdbc:mysql://" + host + ":" + port + "/?sslMode=DISABLED";
        Driver drv = DriverManager.getDriver(url);
        String inUrlInfo = propInfo(drv, url);
        String defNoProp = propInfo(drv, urlNoProp);
        String defRegistered = registeredDefault();
        String eff;
        try (Connection conn = DriverManager.getConnection(url, "root", "")) {
            try {
                Object props = conn.getClass().getMethod("getPropertySet").invoke(conn);
                Object bp = props.getClass().getMethod("getBooleanProperty", String.class)
                        .invoke(props, "useServerPrepStmts");
                eff = String.valueOf(bp.getClass().getMethod("getValue").invoke(bp));
            } catch (Throwable t) {
                eff = "<读取失败: " + t + ">";
            }
        }
        String json = "{\n  \"driver\": \"mysql-connector-j-" + driverVer + "\",\n"
                + "  \"url\": \"" + url + "\",\n"
                + "  \"useServerPrepStmts_in_url\": " + url.contains("useServerPrepStmts=true") + ",\n"
                + "  \"useServerPrepStmts_getPropertyInfo_with_url\": \"" + inUrlInfo + "\",\n"
                + "  \"useServerPrepStmts_driver_default_getPropertyInfo_without_prop\": \"" + defNoProp + "\",\n"
                + "  \"useServerPrepStmts_driver_default_PropertyDefinitions\": \"" + defRegistered + "\",\n"
                + "  \"useServerPrepStmts_effective\": \"" + eff + "\"\n}\n";
        java.nio.file.Files.writeString(java.nio.file.Path.of(out), json);
        System.out.print(json);
    }

    static String propInfo(Driver drv, String url) throws Exception {
        for (DriverPropertyInfo p : drv.getPropertyInfo(url, new Properties())) {
            if (p.name.equalsIgnoreCase("useServerPrepStmts")) return p.value;
        }
        return "<未找到>";
    }

    static String registeredDefault() {
        try {
            Class<?> pd = Class.forName("com.mysql.cj.conf.PropertyDefinitions");
            Map<?, ?> m = (Map<?, ?>) pd.getField("PROPERTY_KEY_TO_PROPERTY_DEFINITION").get(null);
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (e.getKey().toString().equalsIgnoreCase("useServerPrepStmts")) {
                    return String.valueOf(e.getValue().getClass().getMethod("getDefaultValue").invoke(e.getValue()));
                }
            }
            return "<未找到>";
        } catch (Throwable t) {
            return "<读取失败: " + t + ">";
        }
    }
}
