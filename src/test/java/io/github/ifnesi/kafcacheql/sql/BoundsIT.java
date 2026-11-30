package io.github.ifnesi.kafcacheql.sql;

import static org.junit.jupiter.api.Assertions.*;

import io.github.ifnesi.kafcacheql.cache.StorageDdl;
import io.github.ifnesi.kafcacheql.config.DriverConfig;
import io.github.ifnesi.kafcacheql.sync.CacheContext;
import io.github.ifnesi.kafcacheql.sync.Execution;
import io.github.ifnesi.kafcacheql.testkit.TestStack;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.Function;

class BoundsIT {
    @TempDir Path dir;

    /** PLAN §8.3: "The driver may fetch more than needed, never less. SQLite applies the full WHERE".
     * Bounds outside the metadata's nonnegative long domain are empty, not overflowing fetch ranges;
     * literals, numeric text and JDBC parameters have the same cutoffs at both signed-long ends.
     */
    @Test void extremeBoundsUseEmptyRangesWithoutOverflow() throws Exception {
        TestStack.requireUp();
        record Sample(String operator, long value, long count) {}
        var samples = List.of(new Sample(">", Long.MAX_VALUE, 0), new Sample(">=", Long.MAX_VALUE, 0),
                new Sample("=", Long.MAX_VALUE, 0), new Sample("<", Long.MIN_VALUE, 0),
                new Sample("<=", Long.MIN_VALUE, 0), new Sample("=", Long.MIN_VALUE, 0),
                new Sample("<", 0, 0), new Sample("<=", Long.MAX_VALUE, 6),
                new Sample(">=", Long.MIN_VALUE, 6), new Sample(">", Long.MIN_VALUE, 6),
                new Sample("<", Long.MAX_VALUE, 6));
        var checks = new ArrayList<Executable>();
        for (String timestampType : List.of("CreateTime", "LogAppendTime")) {
            String topic = TestStack.uniqueTopic("extreme-bounds");
            TestStack.createTopic(topic, 2, Map.of("message.timestamp.type", timestampType));
            for (int p = 0; p < 2; p++) for (int i = 0; i < 3; i++) {
                TestStack.send(topic, p, System.currentTimeMillis(), null, TestStack.utf8("value"), null);
            }
            for (String column : List.of("_offset", "_timestamp", "_partition")) {
                for (var sample : samples) for (String form : List.of("literal", "text", "parameter")) {
                    checks.add(() -> {
                        String operand = switch (form) {
                            case "text" -> "'" + sample.value() + "'";
                            case "parameter" -> "?";
                            default -> Long.toString(sample.value());
                        };
                        String sql = "SELECT count(*) AS n FROM " + StorageDdl.quote(topic)
                                + " WHERE " + column + " " + sample.operator() + " " + operand;
                        var properties = new Properties();
                        properties.setProperty("cache.path", Files.createTempFile(dir, "extreme-", ".db").toString());
                        properties.setProperty("topics.include", topic);
                        properties.setProperty("append.default.window", "all");
                        try (var connection = DriverManager.getConnection("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties);
                             var statement = connection.prepareStatement(sql)) {
                            if (form.equals("parameter")) statement.setLong(1, sample.value());
                            try (var rows = statement.executeQuery()) {
                                assertTrue(rows.next(), sql);
                                assertEquals(sample.count(), rows.getLong("n"), timestampType + ": " + sql);
                                assertFalse(rows.next(), sql);
                            }
                            try (var inspection = connection.createStatement(); var rows = inspection.executeQuery("SHOW TABLES")) {
                                assertTrue(rows.next());
                                assertEquals(topic, rows.getString("table_name"));
                                assertEquals(sample.count(), rows.getLong("cached_rows"),
                                        timestampType + ": cold fetch for " + sql);
                                assertFalse(rows.next());
                            }
                        }
                    });
                }
            }
        }
        assertAll(checks);
    }

    /** PLAN §8.3: "The evaluated value replaces the operand in the SQL SQLite runs",
     * including every SQLite value type and text containing NUL, using SQLite's syntax. */
    @Test void evaluatedValuesRoundTripThroughSqliteLiterals() throws Exception {
        TestStack.requireUp();
        String topic = TestStack.uniqueTopic("literal-bounds");
        TestStack.createTopic(topic, 3, Map.of());
        for (int p = 0; p < 3; p++) for (int i = 0; i < 20; i++) {
            TestStack.send(topic, p, System.currentTimeMillis(), null, TestStack.utf8("value"), null);
        }
        var properties = new Properties();
        properties.setProperty("cache.path", dir.resolve("literals.db").toString());
        properties.setProperty("append.default.window", "all");
        record Sample(String operand, long count) {}
        try (var connection = DriverManager.getConnection("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties)) {
            assertAll(List.of(new Sample("char(120,0,121)", 60), new Sample("char(0)", 60),
                    new Sample("char(39,0,233)", 60), new Sample("'x''y'", 60),
                    new Sample("X'780079'", 60), new Sample("NULL", 0),
                    new Sample("5", 15), new Sample("2147483648", 60), new Sample("5.5", 18),
                    new Sample("1e999", 60), new Sample("-1e999", 0))
                    .stream().map(sample -> (Executable) () -> {
                        try (var statement = connection.createStatement(); var rows = statement.executeQuery(
                                "SELECT count(*) FROM " + StorageDdl.quote(topic) + " WHERE _offset < " + sample.operand())) {
                            assertTrue(rows.next());
                            assertEquals(sample.count(), rows.getLong(1), sample.operand());
                        }
                    }));
        }
    }

    /** PLAN §8.3: "the evaluated value replaces the operand", so SQLite filters with exactly
     * the value used to plan the fetch, including volatile numeric and text expressions. */
    @Test void volatileOperandsAreEvaluatedOnceThroughJdbc() throws Exception {
        TestStack.requireUp();
        String topic = TestStack.uniqueTopic("volatile-bounds");
        TestStack.createTopic(topic, 3, Map.of());
        for (int p = 0; p < 3; p++) for (int i = 0; i < 20; i++) {
            TestStack.send(topic, p, System.currentTimeMillis(), null, TestStack.utf8("value"), null);
        }
        var properties = new Properties();
        properties.setProperty("cache.path", dir.resolve("volatile.db").toString());
        properties.setProperty("append.default.window", "all");
        var config = DriverConfig.load("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties);
        var calls = new AtomicLong();
        try (var cache = CacheContext.acquire(config);
             var connection = DriverManager.getConnection("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties)) {
            cache.read(sqlite -> {
                Function.create(sqlite, "random", new Function() {
                    @Override protected void xFunc() throws SQLException { result(calls.getAndIncrement() == 0 ? -1L : 0L); }
                }, 0);
                return null;
            });
            record Sample(String operand, long count) {}
            assertAll(List.of(new Sample("CASE WHEN random()<0 THEN 'x''y' ELSE 0 END", 60),
                    new Sample("abs(random()) * 2", 6),
                    new Sample("abs(random()) * 2147483648", 60),
                    new Sample("abs(random()) * 2.5", 9),
                    new Sample("CAST(abs(random()) * 2 AS TEXT)", 6),
                    new Sample("NULLIF(random(), -1)", 0),
                    new Sample("CASE WHEN random()<0 THEN X'1234' ELSE 0 END", 60))
                    .stream().map(sample -> (Executable) () -> {
                        calls.set(0);
                        try (var statement = connection.createStatement(); var rows = statement.executeQuery(
                                "SELECT count(*) FROM " + StorageDdl.quote(topic) + " WHERE _offset < " + sample.operand())) {
                            assertTrue(rows.next());
                            assertEquals(sample.count(), rows.getLong(1), sample.operand());
                            assertEquals(1, calls.get(), "operand evaluated once: " + sample.operand());
                        }
                    }));
        }
    }

    /** PLAN §8.3: "The other side of the comparison must be a constant ... an expression without
     * column references", evaluated with "SELECT <expr>" on SQLite. It bounds the fetch, not just rows.
     */
    @Test void columnFreeExpressionsBoundTheColdFetch() throws Exception {
        TestStack.requireUp();
        String topic = TestStack.uniqueTopic("constant-bounds");
        TestStack.createTopic(topic, 2, Map.of("cleanup.policy", "delete"));
        long now = System.currentTimeMillis();
        long minute = Duration.ofMinutes(1).toMillis();
        for (int partition = 0; partition < 2; partition++) {
            for (int age : List.of(180, 120, 60, 10, 5, 1)) {
                TestStack.send(topic, partition, now - age * minute,
                        TestStack.utf8("key"), TestStack.utf8("value"), null);
            }
        }
        record Sample(String predicate, Object parameter, int cached) {
            Sample(String predicate) { this(predicate, null, 6); }
            Sample(String predicate, Object parameter) { this(predicate, parameter, 6); }
        }
        var samples = List.of(
                new Sample("_timestamp >= unixepoch('now', '-' || 15 || ' minutes') * 1000"),
                new Sample("_timestamp >= unixepoch('now', '-' || ? || ' minutes') * 1000", 15),
                new Sample("_timestamp >= CASE WHEN 15 > 0 THEN unixepoch('now', '-15 minutes') ELSE 0 END * 1000"),
                new Sample("_timestamp >= CAST(unixepoch('now', '-' || 15 || ' minutes') AS INTEGER) * 1000"),
                new Sample("_timestamp >= coalesce(abs(unixepoch('now', '-' || 15 || ' minutes')), 0) * 1000"),
                new Sample("_timestamp >= unixepoch('now', '-15 minutes') * 1000"),
                new Sample("_timestamp >= unixepoch('now') * 1000 - 15 * 60000"),
                new Sample("_offset >= CAST('' || 3 AS INTEGER)"),
                new Sample("_offset >= '' || ?", 3),
                new Sample("_offset >= length('a' || 'bc')"),
                new Sample("_offset >= ((1 << 1) | 1)"),
                new Sample("_offset >= CASE WHEN NOT (1 = 0) AND 2 > 1 THEN CAST('3' AS INTEGER) ELSE 4 END"),
                new Sample("_offset >= CAST(printf('%d', ?) AS INTEGER)", 3),
                new Sample("_offset >= CAST('3' AS INTEGER)"),
                new Sample("_offset >= CAST(trim('3 ', ?) AS INTEGER)", " "),
                new Sample("_offset >= '[3]' ->> ?", 0),
                new Sample("_offset >= CASE WHEN 'abc' LIKE 'abc' ESCAPE ? THEN 3 ELSE 4 END", "!"),
                new Sample("_offset >= CAST(trim('3', _value) AS INTEGER)", null, 12),
                new Sample("_offset >= '[3,3]' ->> _partition", null, 12),
                new Sample("_offset >= CASE WHEN _partition = 0 THEN 3 ELSE 3 END", null, 12),
                new Sample("_offset >= CAST(coalesce(_partition * 0 + 3, 3) AS INTEGER)", null, 12),
                new Sample("_offset >= CASE WHEN 'abc' LIKE 'abc' ESCAPE _partition THEN 3 ELSE 3 END", null, 12));
        assertAll(samples.stream().map(sample -> (Executable) () -> {
            var properties = new Properties();
            properties.setProperty("cache.path", Files.createTempFile(dir, "constant-", ".db").toString());
            properties.setProperty("topics.include", topic);
            properties.setProperty("append.default.window", "all");
            String sql = "SELECT _partition, _offset FROM " + StorageDdl.quote(topic)
                    + " WHERE " + sample.predicate() + " ORDER BY _partition, _offset";
            try (var connection = DriverManager.getConnection("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties);
                 var statement = connection.prepareStatement(sql)) {
                if (sample.parameter() != null) statement.setObject(1, sample.parameter());
                var actual = new ArrayList<String>();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) actual.add(rows.getInt(1) + ":" + rows.getLong(2));
                }
                assertEquals(List.of("0:3", "0:4", "0:5", "1:3", "1:4", "1:5"), actual, sql);
                try (var inspection = connection.createStatement(); var rows = inspection.executeQuery("SHOW TABLES")) {
                    assertTrue(rows.next()); assertEquals(topic, rows.getString("table_name"));
                    assertEquals(sample.cached(), rows.getLong("cached_rows"), sql);
                    assertFalse(rows.next());
                }
            }
        }));
    }

    /** PLAN §8.3: "The driver may fetch more than needed, never less. SQLite applies the full WHERE".
     * Original SQL over every generated row is the oracle for the complete pipeline, including folding.
     * Give random() one controlled value per execution, shared by the oracle and the pipeline.
     */
    @Test void randomisedWindowsContainEveryRowSQLiteCanReturn() throws Exception {
        TestStack.requireUp();
        Random random = new Random(0x0008b);
        AtomicLong sample = new AtomicLong();
        long base = System.currentTimeMillis() - 120_000;
        String orders = TestStack.uniqueTopic("bounds-orders"), payments = TestStack.uniqueTopic("bounds-payments");
        Properties properties = new Properties();
        properties.setProperty("cache.path", dir.resolve("cache.db").toString());
        properties.setProperty("append.default.window", "all");
        var config = DriverConfig.load("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties);
        int returned = 0;
        try (Connection sqlite = DriverManager.getConnection("jdbc:sqlite::memory:");
             var cache = CacheContext.acquire(config); var s = sqlite.createStatement()) {
            controlledRandom(sqlite, sample);
            // This serial flow uses one pooled reader for both planning and final execution.
            cache.read(c -> { controlledRandom(c, sample); return null; });
            for (String table : List.of("orders", "payments")) {
                String topic = table.equals("orders") ? orders : payments;
                TestStack.createTopic(topic, 4, Map.of());
                s.execute("CREATE TABLE " + table + " (_partition INTEGER, _offset INTEGER, _timestamp INTEGER, _value TEXT)");
                try (var insert = sqlite.prepareStatement("INSERT INTO " + table + " VALUES (?,?,?,?)")) {
                    for (int row = 0; row < 150; row++) {
                        int partition = random.nextInt(4);
                        long timestamp = base + random.nextInt(80) - 20;
                        String value = random.nextBoolean() ? "ok" : "bad";
                        var record = TestStack.send(topic, partition, timestamp, TestStack.utf8("k" + row), TestStack.utf8(value), null);
                        insert.setInt(1, partition);
                        insert.setLong(2, record.offset());
                        insert.setLong(3, timestamp);
                        insert.setString(4, "\"" + value + "\"");
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }
            }
            for (int step = 0; step < 600; step++) {
                String a = predicate(random, "o.", base), b = predicate(random, "p.", base);
                String sql = switch (step % 4) {
                    case 0 -> "SELECT o._partition,o._offset,o._timestamp FROM orders o WHERE " + a + " ORDER BY 1,2";
                    case 1 -> "SELECT o._partition,o._offset,o._timestamp,p._partition,p._offset,p._timestamp "
                            + "FROM orders o JOIN payments p ON o._offset=p._offset WHERE (" + a + ") AND (" + b + ") ORDER BY 1,2,4,5";
                    case 2 -> "WITH c AS (SELECT o.* FROM orders o WHERE " + a
                            + ") SELECT _partition,_offset,_timestamp,_value FROM c WHERE _offset>=?1 ORDER BY 1,2";
                    default -> "SELECT _partition,_offset,_timestamp,_value FROM (SELECT o.* FROM orders o WHERE " + a
                            + ") q WHERE _offset<?1 ORDER BY 1,2";
                };
                Map<Integer, ?> parameters = Collections.singletonMap(1, switch (step % 5) {
                    case 0 -> null;
                    case 1 -> "5";
                    case 2 -> "not numeric";
                    case 3 -> 7.5;
                    default -> 15L;
                });
                sample.set(random.nextLong());
                var expected = rows(sqlite, sql, parameters);
                String kafkaSql = sql.replace("orders", StorageDdl.quote(orders)).replace("payments", StorageDdl.quote(payments));
                try (var execution = new Execution(Duration.ofSeconds(30))) {
                    assertEquals(expected, QueryPipeline.execute(cache, kafkaSql, parameters, execution).rows(), sql);
                }
                returned += expected.size();
            }
        }
        assertTrue(returned > 1000, "The independent oracle must actually see rows");
    }

    private static List<List<Object>> rows(Connection sqlite, String sql, Map<Integer, ?> parameters) throws SQLException {
        try (var statement = sqlite.prepareStatement(sql)) {
            if (statement.getParameterMetaData().getParameterCount() > 0) statement.setObject(1, parameters.get(1));
            try (var rows = statement.executeQuery()) {
                var result = new ArrayList<List<Object>>();
                while (rows.next()) {
                    var row = new ArrayList<Object>();
                    for (int i = 1; i <= rows.getMetaData().getColumnCount(); i++) row.add(rows.getObject(i));
                    result.add(row);
                }
                return result;
            }
        }
    }

    private static void controlledRandom(Connection sqlite, AtomicLong sample) throws SQLException {
        Function.create(sqlite, "random", new Function() {
            @Override protected void xFunc() throws SQLException { result(sample.get()); }
        }, 0);
    }

    private static String predicate(Random random, String alias, long base) {
        long n = random.nextInt(70) - 10;
        String column = alias + List.of("_partition", "_offset", "_timestamp").get(random.nextInt(3));
        if (column.endsWith("_timestamp")) n += base;
        String atom = switch (random.nextInt(13)) {
            case 0 -> column + " BETWEEN " + n + " AND " + (n + random.nextInt(20));
            case 1 -> column + " IN (" + n + ", " + (n + 2) + ", ?1)";
            case 2 -> "abs(" + column + ") >= " + n;
            case 3 -> column + " >= ?1";
            case 4 -> n + " < " + column;
            case 5 -> column + " <= abs(" + n + ")+3";
            case 6 -> column + " >= " + n + ".5";
            case 7 -> column + " < (SELECT " + n + ")";
            case 8 -> column + " < abs(random() % 70)";
            case 9 -> column + " BETWEEN 1 AND 3 = TRUE";
            default -> column + " " + List.of("<", "<=", "=", ">", ">=").get(random.nextInt(5)) + " " + n;
        };
        return switch (random.nextInt(5)) {
            case 0 -> "NOT (" + atom + ")";
            case 1 -> "(" + atom + " OR " + alias + "_value='\"ok\"')";
            case 2 -> "(" + atom + ") AND " + alias + "_partition IN (0,2)";
            default -> "(" + atom + ")";
        };
    }
}
