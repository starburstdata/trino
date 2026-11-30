import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

// trinodb/trino#28146: numeric getters on out-of-range values.
// Run: java -cp trino-jdbc-484.jar Repro28146.java
public class Repro28146
{
    interface Getter
    {
        Object get(ResultSet rs)
                throws SQLException;
    }

    public static void main(String[] args)
            throws Exception
    {
        try (Connection connection = DriverManager.getConnection(System.getProperty("trino.url", "jdbc:trino://localhost:18080"), "a9", null);
                Statement statement = connection.createStatement()) {
            String[] values = {
                    "BIGINT '2147483648'",
                    "BIGINT '-2147483649'",
                    "BIGINT '9223372036854775807'",
                    "INTEGER '300'",
                    "INTEGER '40000'",
                    "DECIMAL '12345678901234567890'",
                    "DECIMAL '99999999999999999999999999999999999999'",
                    "DECIMAL '12.9'",
                    "DOUBLE '3e9'",
                    "DOUBLE '1e300'",
                    "DOUBLE 'NaN'",
                    "REAL '3e9'",
                    "'2147483648'",
            };
            String[] names = {"getByte", "getShort", "getInt", "getLong", "getFloat", "getDouble", "getBigDecimal", "getObject"};
            Getter[] getters = {
                    rs -> rs.getByte(1),
                    rs -> rs.getShort(1),
                    rs -> rs.getInt(1),
                    rs -> rs.getLong(1),
                    rs -> rs.getFloat(1),
                    rs -> rs.getDouble(1),
                    rs -> rs.getBigDecimal(1),
                    rs -> rs.getObject(1),
            };
            for (String value : values) {
                StringBuilder line = new StringBuilder(String.format("%-50s", value));
                for (int i = 0; i < getters.length; i++) {
                    try (ResultSet rs = statement.executeQuery("SELECT " + value)) {
                        rs.next();
                        Object result;
                        try {
                            result = getters[i].get(rs);
                        }
                        catch (SQLException e) {
                            result = "SQLException(" + e.getMessage() + ")";
                        }
                        catch (RuntimeException e) {
                            result = e.getClass().getSimpleName() + "(" + e.getMessage() + ")";
                        }
                        line.append(" | ").append(names[i]).append("=").append(result);
                    }
                }
                System.out.println(line);
            }
        }
    }
}
