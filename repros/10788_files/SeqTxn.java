import java.sql.*;

// Control for #10788: one thread, autoCommit=false, three sequential INSERTs into the same Hive table, then commit.
public class SeqTxn
{
    public static void main(String[] args)
            throws Exception
    {
        String t = System.getProperty("catalog", "a9_hive") + ".a9_s.a9_seq";
        try (Connection c = DriverManager.getConnection(System.getProperty("trino.url", "jdbc:trino://localhost:18080"), "a9", null); Statement s = c.createStatement()) {
            s.execute("DROP TABLE IF EXISTS " + t);
            s.execute("CREATE TABLE " + t + " (id integer)");
            c.setAutoCommit(false);
            for (int i = 0; i < 3; i++) {
                System.out.println("insert " + i + " -> " + s.executeUpdate("INSERT INTO " + t + " VALUES (" + i + ")"));
            }
            c.commit();
            c.setAutoCommit(true);
            try (ResultSet rs = s.executeQuery("SELECT count(*) FROM " + t)) {
                rs.next();
                System.out.println("rows after commit (expected 3): " + rs.getLong(1));
            }
        }
    }
}
