import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

// #10788 silent variant: autoCommit=false, N threads share one Connection and each run one INSERT, then commit().
// Every INSERT returns update count 1 and commit() succeeds, yet rows are missing: each thread saw no transaction,
// ran its own START TRANSACTION, and the connection kept only the last transaction id, so commit() commits only that one.
public class LostWrites10788
{
    public static void main(String[] args)
            throws Exception
    {
        String url = System.getProperty("trino.url", "jdbc:trino://localhost:18080");
        String t = System.getProperty("catalog", "a9_hive2") + ".a9_s.a9_lost";
        int threads = 8;
        try (Connection c = DriverManager.getConnection(url, "a9", null); Statement s = c.createStatement()) {
            s.execute("DROP TABLE IF EXISTS " + t);
            s.execute("CREATE TABLE " + t + " (round integer, thread integer)");
        }
        for (int round = 0; round < 5; round++) {
            int r = round;
            long ok = 0;
            long openTxnsBeforeCommit;
            String commitResult;
            java.sql.Timestamp roundStart;
            try (Connection other = DriverManager.getConnection(url, "a9", null); Statement s = other.createStatement();
                    ResultSet rs = s.executeQuery("SELECT current_timestamp")) {
                rs.next();
                roundStart = rs.getTimestamp(1);
            }
            try (Connection c = DriverManager.getConnection(url, "a9", null)) {
                c.setAutoCommit(false);
                CyclicBarrier barrier = new CyclicBarrier(threads);
                ExecutorService pool = Executors.newFixedThreadPool(threads);
                List<Future<Integer>> futures = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    int thread = i;
                    futures.add(pool.submit(() -> {
                        barrier.await();
                        try (Statement s = c.createStatement()) {
                            return s.executeUpdate("INSERT INTO " + t + " VALUES (" + r + ", " + thread + ")");
                        }
                        catch (SQLException e) {
                            return -1;
                        }
                    }));
                }
                for (Future<Integer> f : futures) {
                    ok += f.get() == 1 ? 1 : 0;
                }
                pool.shutdown();
                try (Connection other = DriverManager.getConnection(url, "a9", null); Statement s = other.createStatement();
                        ResultSet rs = s.executeQuery("SELECT count(*) FROM system.runtime.transactions WHERE NOT auto_commit_context AND create_time >= TIMESTAMP '" + roundStart + "'")) {
                    rs.next();
                    openTxnsBeforeCommit = rs.getLong(1);
                }
                try {
                    c.commit();
                    commitResult = "commit() ok";
                }
                catch (SQLException e) {
                    commitResult = "commit() failed: " + e.getMessage().replaceAll(".*\\): ", "");
                }
            }
            try (Connection c = DriverManager.getConnection(url, "a9", null); Statement s = c.createStatement();
                    ResultSet rs = s.executeQuery("SELECT count(*) FROM " + t + " WHERE round = " + r)) {
                rs.next();
                System.out.printf("round %d: INSERTs returning 1 = %d, explicit transactions started in this round and still open before commit = %d, %s, rows visible after commit = %d%n",
                        r, ok, openTxnsBeforeCommit, commitResult, rs.getLong(1));
            }
        }
    }
}
