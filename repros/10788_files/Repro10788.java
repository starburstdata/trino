import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

// trinodb/trino#10788: multiple Statements on one Connection, concurrently or inside an explicit transaction.
// Needs catalog a9_hive (created by 10788.sh). Run: java -cp trino-jdbc-484.jar Repro10788.java
public class Repro10788
{
    static final String URL = System.getProperty("trino.url", "jdbc:trino://localhost:18080");
    static final String CAT = System.getProperty("catalog", "a9_hive");
    static final String T = CAT + ".a9_s.a9_t";

    public static void main(String[] args)
            throws Exception
    {
        try (Connection c = DriverManager.getConnection(URL, "a9", null); Statement s = c.createStatement()) {
            s.execute("CREATE SCHEMA IF NOT EXISTS " + CAT + ".a9_s");
            s.execute("DROP TABLE IF EXISTS " + T);
            s.execute("CREATE TABLE " + T + " (id integer, thread integer)");
            s.execute("INSERT INTO " + T + " SELECT x, -1 FROM UNNEST(sequence(1, 5000)) t(x)");
        }

        // A: autocommit, 8 threads share one Connection, each with its own Statement, running INSERT and SELECT
        try (Connection c = DriverManager.getConnection(URL, "a9", null)) {
            ExecutorService pool = Executors.newFixedThreadPool(8);
            List<Future<String>> futures = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                int thread = t;
                futures.add(pool.submit(() -> {
                    int errors = 0;
                    String firstError = "";
                    for (int i = 0; i < 5; i++) {
                        try (Statement s = c.createStatement()) {
                            s.executeUpdate("INSERT INTO " + T + " VALUES (" + i + ", " + thread + ")");
                            try (ResultSet rs = s.executeQuery("SELECT count(*) FROM " + T + " WHERE thread = -1")) {
                                rs.next();
                                if (rs.getLong(1) != 5000) {
                                    return "WRONG count " + rs.getLong(1);
                                }
                            }
                        }
                        catch (SQLException e) {
                            errors++;
                            firstError = e.getMessage();
                        }
                    }
                    return "errors=" + errors + (errors > 0 ? " first=" + firstError : "");
                }));
            }
            for (Future<String> f : futures) {
                System.out.println("A autocommit thread: " + f.get());
            }
            pool.shutdown();
        }
        try (Connection c = DriverManager.getConnection(URL, "a9", null); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT count(*) FROM " + T + " WHERE thread >= 0")) {
            rs.next();
            System.out.println("A rows inserted by threads (expected 40): " + rs.getLong(1));
        }

        // B: reporter's sequence (comment 1311544594): autoCommit=false, metadata ResultSet left open, then another query
        try (Connection c = DriverManager.getConnection(URL, "a9", null)) {
            c.setAutoCommit(false);
            ResultSet schemas = c.getMetaData().getSchemas(CAT, null);
            try (ResultSet rs = c.prepareStatement("SELECT count(*) FROM " + T).executeQuery()) {
                rs.next();
                System.out.println("B result: " + rs.getLong(1));
            }
            catch (SQLException e) {
                System.out.println("B error: " + e.getMessage());
            }
            schemas.close();
        }

        // C: autoCommit=false, two Statements interleaved on one thread: stmt1 ResultSet (25M rows, larger than the driver's 50k prefetch queue) not fully consumed
        try (Connection c = DriverManager.getConnection(URL, "a9", null)) {
            c.setAutoCommit(false);
            Statement s1 = c.createStatement();
            Statement s2 = c.createStatement();
            ResultSet rs1 = s1.executeQuery("SELECT a.id FROM " + T + " a CROSS JOIN " + T + " b");
            rs1.next();
            try (ResultSet rs2 = s2.executeQuery("SELECT count(*) FROM " + T)) {
                rs2.next();
                System.out.println("C result: " + rs2.getLong(1));
            }
            catch (SQLException e) {
                System.out.println("C error: " + e.getMessage());
            }
            try {
                c.commit();
                System.out.println("C commit ok");
            }
            catch (SQLException e) {
                System.out.println("C commit error: " + e.getMessage());
            }
        }

        // D: autoCommit=false, 4 threads INSERT concurrently in the shared transaction, then commit
        try (Connection c = DriverManager.getConnection(URL, "a9", null)) {
            c.setAutoCommit(false);
            ExecutorService pool = Executors.newFixedThreadPool(4);
            List<Future<String>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                int thread = 100 + t;
                futures.add(pool.submit(() -> {
                    try (Statement s = c.createStatement()) {
                        s.executeUpdate("INSERT INTO " + T + " VALUES (0, " + thread + ")");
                        return "ok";
                    }
                    catch (SQLException e) {
                        return "error: " + e.getMessage();
                    }
                }));
            }
            int ok = 0;
            for (Future<String> f : futures) {
                String r = f.get();
                ok += r.equals("ok") ? 1 : 0;
                System.out.println("D txn thread: " + r);
            }
            pool.shutdown();
            try {
                c.commit();
                System.out.println("D commit ok, inserts reported ok=" + ok);
            }
            catch (SQLException e) {
                System.out.println("D commit error: " + e.getMessage() + " (inserts reported ok=" + ok + ")");
            }
        }
        try (Connection c = DriverManager.getConnection(URL, "a9", null); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT count(*) FROM " + T + " WHERE thread >= 100")) {
            rs.next();
            System.out.println("D rows persisted: " + rs.getLong(1));
        }

        // E: stress D (race between threads that each see no transaction and each run START TRANSACTION):
        // 30 connections, autoCommit=false, 8 threads each INSERT one row, then commit.
        // Expected per round: rows persisted == inserts reported ok if commit succeeded, 0 if commit failed.
        java.util.Map<Integer, String> outcome = new java.util.TreeMap<>();
        java.util.Map<Integer, Long> okByRound = new java.util.HashMap<>();
        java.util.Map<Integer, Boolean> committedByRound = new java.util.HashMap<>();
        java.util.Map<String, Integer> errorCounts = new java.util.TreeMap<>();
        for (int round = 0; round < 30; round++) {
            int thread = 1000 + round;
            try (Connection c = DriverManager.getConnection(URL, "a9", null)) {
                c.setAutoCommit(false);
                ExecutorService pool = Executors.newFixedThreadPool(8);
                List<Future<String>> futures = new ArrayList<>();
                for (int t = 0; t < 8; t++) {
                    futures.add(pool.submit(() -> {
                        try (Statement s = c.createStatement()) {
                            s.executeUpdate("INSERT INTO " + T + " VALUES (0, " + thread + ")");
                            return "ok";
                        }
                        catch (SQLException ex) {
                            return ex.getMessage().replaceAll("[0-9]{8}_[0-9]{6}_[0-9]{5}_[a-z0-9]{5}", "<qid>");
                        }
                    }));
                }
                long ok = 0;
                for (Future<String> f : futures) {
                    String r = f.get();
                    if (r.equals("ok")) {
                        ok++;
                    }
                    else {
                        errorCounts.merge(r, 1, Integer::sum);
                    }
                }
                pool.shutdown();
                okByRound.put(thread, ok);
                try {
                    c.commit();
                    committedByRound.put(thread, true);
                }
                catch (SQLException ex) {
                    committedByRound.put(thread, false);
                    errorCounts.merge("COMMIT: " + ex.getMessage().replaceAll("[0-9]{8}_[0-9]{6}_[0-9]{5}_[a-z0-9]{5}", "<qid>"), 1, Integer::sum);
                }
            }
        }
        java.util.Map<Integer, Long> persisted = new java.util.HashMap<>();
        try (Connection c = DriverManager.getConnection(URL, "a9", null); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT thread, count(*) FROM " + T + " WHERE thread >= 1000 GROUP BY thread")) {
            while (rs.next()) {
                persisted.put(rs.getInt(1), rs.getLong(2));
            }
        }
        int mismatches = 0;
        for (int thread : okByRound.keySet()) {
            long expected = committedByRound.get(thread) ? okByRound.get(thread) : 0;
            long actual = persisted.getOrDefault(thread, 0L);
            if (expected != actual) {
                mismatches++;
                System.out.println("E MISMATCH round " + thread + ": insertsOk=" + okByRound.get(thread) + " committed=" + committedByRound.get(thread) + " persisted=" + actual);
            }
        }
        System.out.println("E rounds=" + okByRound.size() + " mismatches=" + mismatches);
        errorCounts.forEach((k, v) -> System.out.println("E error x" + v + ": " + k));
    }
}
