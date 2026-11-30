package io.github.ifnesi.kafcacheql;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ifnesi.kafcacheql.testkit.TestStack;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** PLAN §14.1: the standalone shaded JAR is a JDBC client, exercised as a terminal/script user. */
class CliIT {
    @TempDir Path dir;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String USAGE = "Usage: java -jar kafcacheql-jdbc.jar [--mode table|line|json] <jdbc-url | settings-file> [statement ...]\n"
            + "       java -jar kafcacheql-jdbc.jar --version\n";
    @BeforeAll static void stack() { TestStack.requireUp(); }

    /** PLAN §14.1 Output modes: "one JSON object per row ... compact on a line of its own,
     * with no enclosing array"; no blank lines, and an empty result prints nothing. */
    private static List<com.fasterxml.jackson.databind.JsonNode> jsonRows(String output) throws Exception {
        var rows = new ArrayList<com.fasterxml.jackson.databind.JsonNode>();
        for (var lines = output.lines().iterator(); lines.hasNext();) {
            String line = lines.next();
            var row = JSON.readTree(line);
            assertNotNull(row, "no blank JSON lines");
            assertTrue(row.isObject(), line);
            assertEquals(JSON.writeValueAsString(row), line, "one compact object per line");
            rows.add(row);
        }
        return rows;
    }

    private static com.fasterxml.jackson.databind.JsonNode jsonRow(String output) throws Exception {
        var rows = jsonRows(output);
        assertEquals(1, rows.size(), output);
        return rows.getFirst();
    }

    /** PLAN §14.1 Output modes: "the same shape for 0, 1 or many rows"; "in json no blank lines:
     * every line is one row, and an empty result prints nothing", in arguments and standard input. */
    @Test void jsonRowsHaveOneCompactObjectPerLineInArgumentsAndStdin() throws Exception {
        String topic = topic(), url = url(topic);
        command("rows", "SELECT n FROM ${1:table};");
        var statements = List.of("SELECT n FROM \"" + topic + "\" WHERE 0",
                "SELECT n FROM \"" + topic + "\"",
                "SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3",
                "SELECT 4 AS n", "SELECT 5 AS n");
        var expected = List.of("", "{\"n\":7}\n", "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n",
                "{\"n\":4}\n{\"n\":5}\n", "{\"n\":7}\n");
        var runs = List.of(List.of(statements.get(0)), List.of(statements.get(1)), List.of(statements.get(2)),
                statements.subList(3, 5), List.of("/rows " + topic));
        var checks = new ArrayList<org.junit.jupiter.api.function.Executable>();
        for (boolean stdin : List.of(false, true)) for (int i = 0; i < runs.size(); i++) {
            var statementsToRun = runs.get(i);
            String wanted = expected.get(i);
            checks.add(() -> {
                var args = new ArrayList<>(List.of("--mode", "json", url));
                String input = "";
                if (stdin) input = String.join(";\n", statementsToRun) + ";\n";
                else args.addAll(statementsToRun);
                var output = userRun(input, args.toArray(String[]::new));
                assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
                assertEquals(wanted, output.out());
                jsonRows(output.out());
            });
        }
        assertAll(checks);
    }

    /** PLAN §14.1 Output modes: "one JSON object per row", for ordinary results and follow alike.
     * Check every row beyond both the writer's and Jackson's chunk boundaries, including duplicates. */
    @Test void jsonPrintsEveryRowAcrossChunkBoundaries() throws Exception {
        String url = url(topic());
        int count = 12_345;
        String sql = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<" + count
                + ") SELECT 0 AS _partition, n AS _offset, n FROM t ORDER BY n";
        var checks = new ArrayList<org.junit.jupiter.api.function.Executable>();
        for (boolean stdin : List.of(false, true)) checks.add(() -> {
            var result = stdin ? run(sql + ";\n", "--mode", "json", url) : run("", "--mode", "json", url, sql);
            assertEquals(0, result.status(), result.messages()); assertEquals("", result.messages());
            assertEveryJsonRow(jsonRows(result.out()), count);
        });
        checks.add(() -> {
            try (var follow = new Following("", "--mode", "json", url, "follow 0.1 " + sql)) {
                follow.awaitRuns(2);
                follow.finish(""); // Join the output reader before counting the completed batch.
                assertEveryJsonRow(jsonRows(follow.output()), count);
            }
        });
        assertAll(checks);
    }

    private static void assertEveryJsonRow(List<com.fasterxml.jackson.databind.JsonNode> rows, int count) {
        assertEquals(count, rows.size(), "exactly one object for every result row");
        for (int i = 0; i < count; i++) {
            var row = rows.get(i);
            assertEquals(0, row.get("_partition").intValue());
            assertEquals(i + 1, row.get("_offset").intValue());
            assertEquals(i + 1, row.get("n").intValue());
        }
    }

    /** PLAN §14.1 Output modes: "_key, _value and _headers as nested JSON of any length";
     * "nesting deeper than Jackson's default 1,000 levels prints as text". Malformed JSON stays text too. */
    @Test void jsonHandlesLongAndDeepValues() throws Exception {
        String url = url(topic());
        int size = 21_000_000; // Above Jackson's default 20,000,000-character string limit.
        String expected = "0".repeat(size - 1) + "1";
        var oracle = new ObjectMapper(com.fasterxml.jackson.core.JsonFactory.builder().streamReadConstraints(
                com.fasterxml.jackson.core.StreamReadConstraints.builder().maxStringLength(size + 100).build()).build())
                .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        String contents = "'{\"s\":\"'||printf('%0" + size + "d',1)";
        var checks = new ArrayList<org.junit.jupiter.api.function.Executable>();
        for (String column : List.of("_key", "_value", "_headers")) checks.add(() -> {
            var result = run("", "--mode", "json", url, "SELECT " + contents + "||'\"}' AS " + column);
            assertEquals(0, result.status(), result.messages()); assertEquals("", result.messages());
            var row = oracle.readTree(result.out());
            assertTrue(row.get(column).isObject(), column + " stays nested above the default string limit");
            assertEquals(expected, row.get(column).get("s").textValue());
        });
        checks.add(() -> {
            var invalid = run("", "--mode", "json", url, "SELECT " + contents + " AS _value");
            assertEquals(0, invalid.status(), invalid.messages()); assertEquals("", invalid.messages());
            var value = oracle.readTree(invalid.out()).get("_value");
            assertTrue(value.isTextual(), "a genuinely unfinished JSON string stays text");
            assertEquals("{\"s\":\"" + expected, value.textValue());
        });
        int depth = 100_000;
        for (boolean object : List.of(false, true)) {
            String open = object ? "{\"v\":" : "[", close = object ? "}" : "]";
            // Over-depth values, including their whitespace, must be preserved as text in every input form.
            String expression = "replace(printf('%" + depth + "s',''),' ',' " + open + " ')||'0'||"
                    + "replace(printf('%" + depth + "s',''),' ',' " + close + " ')";
            String original = (" " + open + " ").repeat(depth) + "0" + (" " + close + " ").repeat(depth);
            String text = JSON.writeValueAsString(original);
            String fields = "\"_key\":" + text + ",\"_value\":" + text + ",\"_headers\":" + text;
            String sql = "SELECT " + expression + " AS _key, " + expression + " AS _value, "
                    + expression + " AS _headers";
            for (boolean stdin : List.of(false, true)) checks.add(() -> {
                var result = stdin
                        ? run(sql + ";\nSELECT 42 AS alive;\n", "--mode", "json", url)
                        : run("", "--mode", "json", url, sql, "SELECT 42 AS alive");
                assertEquals(0, result.status(), result.messages()); assertEquals("", result.messages());
                assertEquals("{" + fields + "}\n{\"alive\":42}\n", result.out());
            });
            checks.add(() -> {
                try (var follow = new Following("", "--mode", "json", url, "follow 0.1 SELECT "
                        + "0 AS _partition, 0 AS _offset, " + expression + " AS _key, "
                        + expression + " AS _value, " + expression + " AS _headers")) {
                    follow.awaitRuns(2);
                    follow.finish("");
                    assertEquals("{\"_partition\":0,\"_offset\":0," + fields + "}\n", follow.output());
                }
            });
            checks.add(() -> {
                // Trailing syntax must also remain text in its entirety.
                var invalid = run("", "--mode", "json", url, "SELECT " + expression + "||' 1' AS _value");
                assertEquals(0, invalid.status(), invalid.messages()); assertEquals("", invalid.messages());
                assertEquals("{\"_value\":" + JSON.writeValueAsString(original + " 1") + "}\n", invalid.out());
            });
        }
        assertAll(checks);
    }

    private String topic() {
        String topic = TestStack.uniqueTopic("cli");
        TestStack.createTopic(topic, 1, Map.of("cleanup.policy", "delete"));
        TestStack.send(topic, 0, null, "{\"id\":42}".getBytes(StandardCharsets.UTF_8),
                "{\"n\":7,\"nested\":{\"ok\":true}}".getBytes(StandardCharsets.UTF_8),
                List.of(new RecordHeader("text", "hello".getBytes(StandardCharsets.UTF_8))));
        return topic;
    }
    private String url(String topic) throws Exception {
        return "jdbc:kafcacheql://" + TestStack.BOOTSTRAP + "?config.file=" + settings(topic, false);
    }
    private Path settings(String topic, boolean bootstrap) throws Exception {
        Properties p = new Properties();
        if (bootstrap) p.setProperty("bootstrap.servers", TestStack.BOOTSTRAP);
        p.setProperty("cache.path", dir.resolve("cache.db").toString());
        p.setProperty("topics.include", topic);
        p.setProperty("topic." + topic + ".key.format", "json");
        p.setProperty("topic." + topic + ".value.format", "json");
        Path config = dir.resolve("client.properties");
        try (var out = Files.newOutputStream(config)) { p.store(out, null); }
        return config;
    }
    // PLAN §14: Confluent's versions may emit only the JDK's four-line Unsafe diagnostic.
    // Keep raw stderr (and print it below); all other output still faces the existing assertions.
    private static final java.util.regex.Pattern UNSAFE_WARNING = java.util.regex.Pattern.compile(
            "(?m)^WARNING: A terminally deprecated method in sun\\.misc\\.Unsafe has been called\\R"
            + "WARNING: sun\\.misc\\.Unsafe::(\\w+) has been called by ([\\w.$]+) \\(file:[^\\r\\n]+\\)\\R"
            + "WARNING: Please consider reporting this to the maintainers of class \\2\\R"
            + "WARNING: sun\\.misc\\.Unsafe::\\1 will be removed in a future release\\R");
    private record Output(int status, String out, String err) {
        String messages() { return UNSAFE_WARNING.matcher(err).replaceAll(""); }
    }
    private Output run(String input, String... args) throws Exception {
        return runAtHome(dir, input, args);
    }
    private Output runAtHome(Path home, String input, String... args) throws Exception {
        List<String> command = cli(home, args);
        Path out = Files.createTempFile(dir, "stdout", ".txt"), err = Files.createTempFile(dir, "stderr", ".txt");
        Process process = new ProcessBuilder(command).redirectOutput(out.toFile()).redirectError(err.toFile()).start();
        try {
            try (var stdin = process.getOutputStream()) { stdin.write(input.getBytes(StandardCharsets.UTF_8)); }
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "CLI finishes");
            String errors = Files.readString(err);
            System.err.print(errors); // Every warning remains visible.
            var result = new Output(process.exitValue(), Files.readString(out), errors);
            io.github.ifnesi.kafcacheql.testkit.SqlErrors.assertReadable(result.messages());
            return result;
        } finally { process.destroyForcibly(); }
    }
    private static List<String> cli(Path home, String... args) {
        List<String> command = new ArrayList<>(List.of(java(), "-Xmx1g", "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"), "-jar", jar()));
        if (home != null) command.add(1, "-Duser.home=" + home);
        command.addAll(List.of(args));
        return command;
    }

    /** A pipe client; JDBC boundary events observe quiet runs without depending on printed heartbeats. */
    private final class Following implements AutoCloseable {
        private final Process process;
        private final Path errors = Files.createTempFile(dir, "follow-errors", ".txt");
        private final BlockingQueue<String> lines = new LinkedBlockingQueue<>();
        private final java.util.Queue<String> transcript = new java.util.concurrent.ConcurrentLinkedQueue<>();
        private final Thread reader;
        private final Path boundaries;
        private final boolean json;

        Following(String input, String... args) throws Exception {
            this(Files.createTempFile(dir, "follow-runs", ".txt"), false, input, args);
        }

        Following(Path boundaries, String input, String... args) throws Exception {
            this(boundaries, true, input, args);
        }

        private Following(Path boundaries, boolean slow, String input, String... args) throws Exception {
            this.boundaries = boundaries;
            var arguments = List.of(args);
            int mode = arguments.indexOf("--mode");
            json = mode >= 0 && arguments.get(mode + 1).equals("json");
            var command = cli(dir, args);
            Path probe = Path.of(CliIT.class.getResource("/probe/CliFollowProbe.java").toURI());
            int entry = command.indexOf("-jar");
            command.set(entry, "-cp");
            command.addAll(entry + 2, List.of(probe.toString(), boundaries.toString(), Boolean.toString(slow)));
            command.add(1, "--enable-native-access=ALL-UNNAMED");
            process = new ProcessBuilder(command).redirectError(errors.toFile()).start();
            try (var stdin = process.getOutputStream()) { stdin.write(input.getBytes(StandardCharsets.UTF_8)); }
            reader = Thread.startVirtualThread(() -> {
                try (var inputLines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                    for (String line; (line = inputLines.readLine()) != null;) { transcript.add(line); lines.add(line); }
                } catch (java.io.IOException error) { lines.add("IO failure: " + error); }
                finally { lines.add("EOF"); }
            });
        }

        com.fasterxml.jackson.databind.JsonNode row() throws Exception {
            String line = lines.poll(20, TimeUnit.SECONDS);
            assertNotNull(line, "follow produced a row: " + Files.readString(errors));
            assertNotEquals("EOF", line, Files.readString(errors));
            return jsonRow(line);
        }

        List<com.fasterxml.jackson.databind.JsonNode> rows(int count) throws Exception {
            var rows = new ArrayList<com.fasterxml.jackson.databind.JsonNode>(count);
            for (int i = 0; i < count; i++) rows.add(row());
            return rows;
        }

        int completedRuns() throws Exception {
            if (!Files.exists(boundaries)) return 0;
            return (int) Files.readAllLines(boundaries).stream().filter(line -> line.startsWith("end ")).count();
        }

        void awaitRuns(int count) throws Exception {
            try (var changes = FileSystems.getDefault().newWatchService()) {
                boundaries.getParent().register(changes, StandardWatchEventKinds.ENTRY_CREATE, StandardWatchEventKinds.ENTRY_MODIFY);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (completedRuns() < count) {
                    long remaining = deadline - System.nanoTime();
                    assertTrue(remaining > 0, "follow completes " + count + " runs: " + Files.readString(errors));
                    var key = changes.poll(remaining, TimeUnit.NANOSECONDS);
                    assertNotNull(key, "follow completes " + count + " runs: " + Files.readString(errors));
                    key.pollEvents(); key.reset();
                }
            }
        }

        String output() { return String.join("\n", transcript) + (transcript.isEmpty() ? "" : "\n"); }

        void stop() throws Exception { stop(""); }

        void stop(String expectedWarnings) throws Exception {
            finish(expectedWarnings);
            if (json) {
                jsonRows(output()); // Every line still parses after SIGINT, with no unfinished array.
                assertEquals(List.of("EOF"), List.copyOf(lines), "quiet reruns produced no extra rows");
            }
        }

        void finish(String expectedWarnings) throws Exception {
            assertTrue(process.isAlive(), Files.readString(errors));
            assertEquals(0, new ProcessBuilder("kill", "-INT", Long.toString(process.pid())).start().waitFor());
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "SIGINT ends follow outside a session");
            reader.join();
            assertEquals(expectedWarnings, new Output(process.exitValue(), "", Files.readString(errors)).messages());
        }

        @Override public void close() {
            process.destroyForcibly();
            try { process.waitFor(); reader.join(); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while closing the CLI", interrupted);
            }
        }
    }
    private static String java() { return System.getProperty("test.cli.java", Path.of(System.getProperty("java.home"), "bin", "java").toString()); }
    private static String jar() { return Path.of(System.getProperty("shadedJar")).toAbsolutePath().toString(); }

    /** §14.1: --version needs neither a URL nor a connection, and takes no other arguments.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void versionNeedsNoConnectionAndTakesNoOtherArguments() throws Exception {
        var version = run("", "--version");
        assertEquals(0, version.status(), version.messages());
        assertEquals("KafCacheQL " + System.getProperty("projectVersion") + "\n", version.out());
        assertEquals("", version.messages());
        try (var broker = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            String url = "jdbc:kafcacheql://localhost:" + broker.getLocalPort();
            for (var args : List.of(List.of("--version", url), List.of(url, "--version"),
                    List.of("--mode", "json", "--version"), List.of("--version", "--version"))) {
                var invalid = run("", args.toArray(String[]::new));
                assertEquals(1, invalid.status()); assertEquals("", invalid.out());
                assertEquals("ERROR: --version takes no other arguments.\n" + USAGE, invalid.messages());
            }
            broker.setSoTimeout(100);
            assertThrows(java.net.SocketTimeoutException.class, broker::accept, "no connection was attempted");
        }
    }

    /** §14.1 Running it: a settings file supplies bootstrap.servers and opens a session or runs statements.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void settingsFileRunsArgumentsStdinAndSession() throws Exception {
        String topic = topic();
        Path file = settings(topic, true);
        String sql = "SELECT n FROM \"" + topic + "\"";
        for (String argument : List.of(file.toString(), "~/client.properties")) {
            var arguments = run("", argument, sql, "SELECT 8 AS next");
            assertEquals(0, arguments.status(), arguments.messages());
            assertEquals("n\n-\n7\nnext\n----\n8   \n", arguments.out());
            assertEquals("", arguments.messages());
            var stdin = run(sql + ";\nSELECT 8 AS next;\n", argument);
            assertEquals(0, stdin.status(), stdin.messages());
            assertEquals(arguments.out(), stdin.out()); assertEquals("", stdin.messages());
        }
        pty(topic, "jdbc:kafcacheql://" + TestStack.BOOTSTRAP + "?config.file=" + file, "settings-file");
    }

    /** §14.1 Running it: config.file is a connection property, so a path needs no URL encoding. */
    @Test void settingsFilePathWithSpacesNeedsNoUrlEncoding() throws Exception {
        String topic = topic();
        Path file = Files.move(settings(topic, true), dir.resolve("local settings #&+%.properties"));
        var result = run("", file.toString(), "SELECT n FROM \"" + topic + "\"");
        assertEquals(0, result.status(), result.messages());
        assertEquals("n\n-\n7\n", result.out()); assertEquals("", result.messages());
    }

    /** §14.1 Running it: any existing regular settings file can replace the URL, including a relative path. */
    @Test void settingsFileRelativePath() throws Exception {
        String topic = topic();
        Path relative = Path.of("").toAbsolutePath().relativize(settings(topic, true).toAbsolutePath());
        assertFalse(relative.isAbsolute());
        var result = run("", relative.toString(), "SELECT n FROM \"" + topic + "\"");
        assertEquals(0, result.status(), result.messages());
        assertEquals("n\n-\n7\n", result.out()); assertEquals("", result.messages());
    }

    /** §14.1 Running it: a file without bootstrap.servers says to set it or pass a JDBC URL. */
    @Test void settingsFileWithoutBootstrapExplainsHowToConnect() throws Exception {
        Path file = settings(topic(), false);
        var result = run("", file.toString(), "SELECT 1 AS never");
        assertEquals(1, result.status()); assertEquals("", result.out());
        assertEquals("ERROR: No bootstrap servers: put them in the URL (jdbc:kafcacheql://host:9092) "
                + "or set bootstrap.servers.\n", result.messages());
    }

    /** §14.1 Running it: neither a JDBC URL nor an existing regular file is an error naming both forms. */
    @Test void connectionArgumentMustBeUrlOrRegularFile() throws Exception {
        for (Path file : List.of(dir.resolve("missing.properties"), dir)) {
            var result = run("", file.toString(), "SELECT 1 AS never");
            assertEquals(1, result.status()); assertEquals("", result.out());
            assertEquals("ERROR: Expected a JDBC URL (jdbc:...) or an existing regular settings file.\n" + USAGE,
                    result.messages());
        }
    }

    /** §14.1 Running it: [--mode table|line|json] precedes either the URL or the settings file.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void settingsFileWithJsonMode() throws Exception {
        String topic = topic();
        var result = run("", "--mode", "json", settings(topic, true).toString(), "SELECT n FROM \"" + topic + "\"");
        assertEquals(0, result.status(), result.messages());
        assertEquals("{\"n\":7}\n", result.out()); assertEquals("", result.messages());
    }

    /** §14.1: each argument is one statement; aligned header/NULL, JSON numbers and nested JSON.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void argumentsAndTableAndJsonOutput() throws Exception {
        String topic = topic(), url = url(topic);
        var table = run("", url, "SELECT n, NULL AS \"absent\" FROM \"" + topic + "\"", "SELECT 12345 AS wider");
        assertEquals(0, table.status(), table.messages());
        assertEquals("n | absent\n--+-------\n7 | NULL  \nwider\n-----\n12345\n", table.out());
        assertEquals("", table.messages(), "§14.1: no log output");
        assertFalse(table.messages().contains("No SLF4J providers"));
        assertFalse(table.messages().contains("no providers"));
        var json = run("", "--mode", "json", url,
                "SELECT n, NULL AS \"absent\", _key, _value, _headers, 'plain' AS text FROM \"" + topic + "\"",
                "SELECT 2 AS second");
        assertEquals(0, json.status(), json.messages());
        assertEquals("", json.messages(), "§14.1: no log output");
        var lines = json.out().lines().toList();
        assertEquals(2, lines.size(), json.out());
        var row = jsonRow(lines.getFirst());
        assertEquals(7, row.get("n").intValue()); assertTrue(row.get("n").isNumber());
        assertTrue(row.get("absent").isNull()); assertEquals("plain", row.get("text").textValue());
        assertEquals(42, row.get("_key").get("id").intValue());
        assertTrue(row.get("_value").get("nested").get("ok").booleanValue());
        assertEquals("hello", row.get("_headers").get(0).get("value").textValue());
        assertEquals(2, jsonRow(lines.get(1)).get("second").intValue());
        // §14.1: nesting applies only to exactly one complete JSON value; other text is unchanged.
        for (String text : List.of("123 trailing", "", "   ", "plain text", "123 456", "{} []")) {
            String sql = "SELECT '" + text + "' AS _value, '" + text + "' AS _key, '" + text + "' AS _headers";
            var literal = run("", "--mode", "json", url, sql);
            assertEquals(0, literal.status(), literal.messages()); assertEquals("", literal.messages());
            var object = jsonRow(literal.out());
            for (String column : List.of("_value", "_key", "_headers")) {
                assertTrue(object.get(column).isTextual(), literal.out());
                assertEquals(text, object.get(column).textValue());
            }
        }
        var nested = run("", "--mode", "json", url,
                "SELECT ' 123 ' AS _value, 'true' AS _key, 'null' AS _headers UNION ALL SELECT '[1]' AS _value, '{}' AS _key, '\"text\"' AS _headers");
        assertEquals(0, nested.status(), nested.messages()); assertEquals("", nested.messages());
        var complete = jsonRows(nested.out());
        assertTrue(complete.get(0).get("_value").isNumber()); assertTrue(complete.get(0).get("_key").booleanValue());
        assertTrue(complete.get(0).get("_headers").isNull()); assertTrue(complete.get(1).get("_value").isArray());
        assertTrue(complete.get(1).get("_key").isObject()); assertEquals("text", complete.get(1).get("_headers").textValue());
        var failure = run("", url, "SELECT missing FROM \"" + topic + "\"", "SELECT 999 AS never");
        assertEquals(1, failure.status()); assertFalse(failure.out().contains("never"));
        assertTrue(failure.messages().contains("missing"), failure.messages());
        assertEquals(1, failure.messages().lines().count(), "only the driver error");
        assertTrue(failure.messages().startsWith("ERROR: "), failure.messages());
        var missingFile = run("", "jdbc:kafcacheql://localhost:1?config.file=/nope.properties", "SHOW TABLES");
        assertEquals("ERROR: config.file /nope.properties doesn't exist.\n", missingFile.messages());
        int port;
        try (var socket = new java.net.ServerSocket(0)) { port = socket.getLocalPort(); }
        String brokers = "localhost:" + port;
        var unreachable = run("", "jdbc:kafcacheql://" + brokers + "?default.api.timeout.ms=500&request.timeout.ms=100", "SHOW TABLES");
        assertEquals("ERROR: Can't reach Kafka at " + brokers + ": timed out after 0.5 s.\n", unreachable.messages());
        assertEquals(1, run("").status(), "usage error");
        // §14.1: safe diagnostics and cells, schema queries on the selected Java runtime, native SQLite UNION types.
        String schemaTopic = TestStack.uniqueTopic("cli-schema");
        TestStack.createTopic(schemaTopic, 1, Map.of());
        var schema = new org.apache.avro.Schema.Parser().parse("""
                {"type":"record","name":"CliSchema","fields":[{"name":"ms","type":"long"}]}
                """);
        var record = new org.apache.avro.generic.GenericData.Record(schema); record.put("ms", 42L);
        TestStack.sendAvro(schemaTopic, "k", record, null, TestStack.SchemaIdIn.PREFIX);
        String schemaUrl = url(schemaTopic) + "&topic." + schemaTopic + ".value.format=auto&schema.registry.url=" + TestStack.REGISTRY;
        var backed = run("", "--mode", "json", schemaUrl, "SELECT ms FROM \"" + schemaTopic + "\" WHERE _offset=0");
        assertEquals(0, backed.status(), backed.messages()); assertEquals("", backed.messages());
        assertEquals(42, jsonRow(backed.out()).get("ms").longValue());
        System.out.println("Avro CLI stderr:\n" + backed.err());
        assertAll(
                () -> {
                    var typo = run("", "jdbc:kafcacheq://localhost:9092?password=PLANTED-CLI-SECRET", "SHOW TABLES");
                    assertEquals(1, typo.status());
                    assertEquals("ERROR: Not a KafCacheQL URL: it must start with jdbc:kafcacheql:\n", typo.messages());
                    assertFalse(typo.out().contains("PLANTED-CLI-SECRET"));
                },
                () -> {
                    String control = "before\u001b[2Jafter\r\n\t\u0000\u007f\u0085";
                    // Kafka payload and a SQL column label must both be safe in a terminal.
                    TestStack.sendString(schemaTopic, "control", control, null);
                    String label = "head\u001b[2J\r\u0085";
                    String query = "SELECT _value ->> '$' AS '" + label + "' FROM \"" + schemaTopic + "\" WHERE _offset=1";
                    var cells = run("", schemaUrl, query);
                    assertEquals(0, cells.status(), cells.messages()); assertEquals("", cells.messages());
                    String heading = "head\\x1b[2J\\r\\x85", value = "before\\x1b[2Jafter\\r\\n\\t\\x00\\x7f\\x85";
                    int width = Math.max(heading.length(), value.length());
                    assertEquals(heading + " ".repeat(width-heading.length()) + "\n" + "-".repeat(width) + "\n" + value + "\n", cells.out());
                    var escaped = run("", "--mode", "json", schemaUrl, query);
                    assertEquals(0, escaped.status(), escaped.messages()); assertEquals("", escaped.messages());
                    assertEquals(control, jsonRow(escaped.out()).get(label).textValue());
                    assertFalse(escaped.out().contains("\u001b")); assertFalse(escaped.out().contains("\r"));
                },
                () -> {
                    String direct = "SELECT ms FROM \"" + schemaTopic + "\" WHERE _offset=0", literal = "SELECT 1.5 AS ms";
                    for (String query : List.of(direct + " UNION ALL " + literal, literal + " UNION ALL " + direct)) {
                        var union = run("", "--mode", "json", schemaUrl, query);
                        assertEquals(0, union.status(), union.messages()); assertEquals("", union.messages());
                        var values = jsonRows(union.out());
                        assertEquals(query.startsWith(direct) ? 42 : 1.5, values.get(0).get("ms").doubleValue());
                        assertEquals(query.startsWith(direct) ? 1.5 : 42, values.get(1).get("ms").doubleValue());
                    }
                });
        // §14: each schema format works through the shaded JAR; only the JDK Unsafe warnings are allowed.
        String jsonTopic = TestStack.uniqueTopic("cli-json-schema");
        TestStack.createTopic(jsonTopic, 1, Map.of());
        var jsonSchema = new io.confluent.kafka.schemaregistry.json.JsonSchema(
                "{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}}}");
        try (var serializer = new io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer<>()) {
            serializer.configure(Map.of("schema.registry.url", TestStack.REGISTRY), false);
            var envelope = io.confluent.kafka.schemaregistry.json.JsonSchemaUtils.envelope(jsonSchema, JSON.readTree("{\"id\":42}"));
            TestStack.send(jsonTopic, 0, null, null, serializer.serialize(jsonTopic, envelope), null);
        }
        String jsonUrl = url(jsonTopic) + "&topic." + jsonTopic + ".value.format=auto&schema.registry.url=" + TestStack.REGISTRY;
        var schemaJson = run("", "--mode", "json", jsonUrl, "SELECT id FROM \"" + jsonTopic + "\"");
        assertEquals(0, schemaJson.status(), schemaJson.messages()); assertEquals("", schemaJson.messages());
        assertEquals(42, jsonRow(schemaJson.out()).get("id").longValue());
        System.out.println("JSON Schema CLI stderr:\n" + schemaJson.err());
        String protobufTopic = TestStack.uniqueTopic("cli-protobuf");
        TestStack.createTopic(protobufTopic, 1, Map.of());
        var protobufSchema = new io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema(
                "syntax = \"proto3\"; message CliProto { int64 id = 1; }");
        var descriptor = protobufSchema.toDescriptor();
        var message = com.google.protobuf.DynamicMessage.newBuilder(descriptor)
                .setField(descriptor.findFieldByName("id"), 42L).build();
        try (var serializer = new io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer<com.google.protobuf.Message>()) {
            serializer.configure(Map.of("schema.registry.url", TestStack.REGISTRY), false);
            TestStack.send(protobufTopic, 0, null, null, serializer.serialize(protobufTopic, message), null);
        }
        String protobufUrl = url(protobufTopic) + "&topic." + protobufTopic + ".value.format=auto&schema.registry.url=" + TestStack.REGISTRY;
        var protobuf = run("", "--mode", "json", protobufUrl, "SELECT id FROM \"" + protobufTopic + "\"");
        assertEquals(0, protobuf.status(), protobuf.messages()); assertEquals("", protobuf.messages());
        assertEquals(42, jsonRow(protobuf.out()).get("id").longValue());
        System.out.println("Protobuf CLI stderr:\n" + protobuf.err());
    }

    /** §14.1 Output modes: line prints aligned names, NULL and escaped controls, with only a blank
     * line between rows; --mode selects table/line/json and rejects missing/unknown names and --json.
     */
    @Test void outputModesAndRejectedOptions() throws Exception {
        String topic = TestStack.uniqueTopic("cli-line");
        TestStack.createTopic(topic, 1, Map.of());
        for (String text : List.of("before\u001b[2Jafter\r\n\t\u0000\u007f\u0085", "João")) {
            TestStack.send(topic, 0, null, null, JSON.writeValueAsBytes(Map.of("text", text)), null);
        }
        String url = url(topic);
        String query = "SELECT _offset, _value ->> '$.text' AS \"漢字\", NULL AS café FROM \"" + topic + "\" ORDER BY _offset";
        String usage = USAGE;
        String invalidMode = "ERROR: Mode must be table, line or json.\n" + usage;
        assertAll(
                () -> {
                    var line = run("", "--mode", "line", url, query);
                    assertEquals(0, line.status(), line.messages()); assertEquals("", line.messages());
                    assertEquals("_offset: 0\n   漢字: before\\x1b[2Jafter\\r\\n\\t\\x00\\x7f\\x85\n   café: NULL\n\n"
                            + "_offset: 1\n   漢字: João\n   café: NULL\n", line.out());
                    var empty = run("", "--mode", "line", url, query + " LIMIT 0");
                    assertEquals(0, empty.status(), empty.messages()); assertEquals("", empty.messages()); assertEquals("", empty.out());
                    var table = run("", "--mode", "table", url, query);
                    var defaults = run("", url, query);
                    assertEquals(0, table.status(), table.messages()); assertEquals("", table.messages());
                    assertEquals(0, defaults.status(), defaults.messages()); assertEquals("", defaults.messages());
                    assertEquals(defaults.out(), table.out());
                },
                () -> {
                    // §14.1: line rows stay separated across statements; empty results add nothing.
                    String first = "SELECT _offset AS n FROM \"" + topic + "\" WHERE _offset=0";
                    String second = "SELECT _offset AS n FROM \"" + topic + "\" WHERE _offset=1";
                    var statements = List.of(query + " LIMIT 0", first, second, query + " LIMIT 0", first, query + " LIMIT 0");
                    var arguments = new ArrayList<>(List.of("--mode", "line", url)); arguments.addAll(statements);
                    var consecutive = run("", arguments.toArray(String[]::new));
                    assertEquals(0, consecutive.status(), consecutive.messages()); assertEquals("", consecutive.messages());
                    assertEquals("n: 0\n\nn: 1\n\nn: 0\n", consecutive.out());
                    var script = run(String.join(";\n", statements) + ";\n", "--mode", "line", url);
                    assertEquals(0, script.status(), script.messages()); assertEquals("", script.messages());
                    assertEquals(consecutive.out(), script.out());
                },
                () -> {
                    // §14.1 Running it: --mode belongs before the URL, never among SQL arguments.
                    for (String[] args : List.of(new String[] {url, "--mode", "line", query},
                            new String[] {"--mode", "line", url, query, "--mode", "json"})) {
                        var late = run("", args);
                        assertEquals(1, late.status()); assertEquals("", late.out());
                        assertEquals("ERROR: Put --mode before the URL or settings file.\n" + usage, late.messages());
                    }
                },
                () -> {
                    var bogus = run("", "--mode", "bogus", url, query);
                    assertEquals(1, bogus.status()); assertEquals("", bogus.out()); assertEquals(invalidMode, bogus.messages());
                },
                () -> {
                    var missing = run("", "--mode");
                    assertEquals(1, missing.status()); assertEquals("", missing.out()); assertEquals(invalidMode, missing.messages());
                },
                () -> {
                    var removed = run("", "--json", url, query);
                    assertEquals(1, removed.status()); assertEquals("", removed.out());
                    assertEquals("ERROR: Unknown option: --json.\n" + usage, removed.messages());
                });
    }

    /** §14.1: stdin ends statements at a semicolon ending a line; first failure stops with status 1.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void scriptStopsAtTheFirstFailure() throws Exception {
        String topic = topic(), url = url(topic);
        // §14.1: stdin or stdout redirected means script mode, even with a terminal present.
        pty(topic, url, "pipe");
        var result = run("SELECT\n 'a;b' AS text;\nSELECT n FROM \"" + topic + "\";\n"
                + "SELECT missing FROM \"" + topic + "\";\nSELECT 999 AS never;\n", "--mode", "json", url);
        assertEquals(1, result.status());
        assertEquals("{\"text\":\"a;b\"}\n{\"n\":7}\n", result.out());
        assertTrue(result.messages().contains("missing"), result.messages());
        assertEquals(0, run("SELECT n FROM \"" + topic + "\";\n", url).status());
        // §14.1 Help: scripts and arguments print neither greeting nor help; help is sent as SQL.
        var help = run("help;\nSELECT 999 AS never;\n", "--mode", "json", url);
        assertEquals(1, help.status()); assertEquals("", help.out());
        var argument = run("", "--mode", "json", url, "help;");
        assertEquals(1, argument.status()); assertEquals("", argument.out());
        assertTrue(help.messages().startsWith("ERROR: "), help.messages());
        assertEquals(argument.messages(), help.messages(), "the driver's SQL rejection, as for an argument");
    }

    /** §14.1: cache statements work as anywhere else; DROP prints its warning on stderr.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void cacheStatementsAndWarnings() throws Exception {
        String topic = topic(), url = url(topic);
        var result = run("", "--mode", "json", url, "SYNC " + topic, "DROP TABLE \"" + topic + "\"");
        assertEquals(0, result.status(), result.messages());
        var row = jsonRow(result.out());
        assertEquals(topic, row.get("table_name").textValue());
        assertEquals(1, row.get("fetched_records").longValue());
        assertTrue(result.messages().contains("Kafka is unchanged"), result.messages());
        assertFalse(result.messages().contains("No SLF4J providers"), result.messages());
        assertEquals(1, result.messages().lines().count(), "only the driver warning");
        assertTrue(result.messages().startsWith("WARN: "), result.messages());
        assertTrue(TestStack.topicExists(topic));
        // PLAN §8.7: SHOW patterns share SYNC syntax and matching; filters and offline visibility apply.
        String other = TestStack.uniqueTopic("cli-other"), filtered = TestStack.uniqueTopic("cli-filtered");
        TestStack.createTopic(other, 2, Map.of("cleanup.policy", "compact")); TestStack.createTopic(filtered, 1, Map.of());
        String listed = url + "&topics.include=" + topic + "|" + other + "|" + filtered + "&topics.exclude=" + filtered;
        // §8.7/§12.2: uncached modes and partition counts come from Kafka, but no records are fetched.
        var uncached = run("", "--mode", "json", listed, "SHOW TABLES");
        assertEquals(0, uncached.status(), uncached.messages()); assertEquals("", uncached.messages());
        var tables = jsonRows(uncached.out()); assertEquals(2, tables.size());
        for (var table : tables) {
            boolean compacted = table.get("table_name").textValue().equals(other);
            assertEquals(compacted ? "compacted" : "append", table.get("mode").textValue());
            assertEquals(compacted ? 2 : 1, table.get("partitions").intValue());
            assertTrue(table.get("cached_rows").isNull()); assertTrue(table.get("cached_bytes").isNull());
        }
        var forced = run("", "--mode", "json", listed + "&topic." + other + ".mode=append", "SHOW TABLES " + other);
        assertEquals(0, forced.status(), forced.messages()); assertEquals("", forced.messages());
        assertEquals("append", jsonRow(forced.out()).get("mode").textValue());
        try (var c = DriverManager.getConnection(listed); var statement = c.createStatement();
             var rows = statement.executeQuery("SELECT n FROM \"" + topic + "\"")) { assertTrue(rows.next()); }
        for (boolean offline : List.of(false, true)) {
            String target = listed + "&offline=" + offline;
            Set<String> all = offline ? Set.of(topic) : Set.of(topic, other);
            var cases = List.of(
                    Map.entry("*" + topic.substring(0, topic.length() - 1) + "?", Set.of(topic)),
                    Map.entry(topic + ", " + other, all),
                    Map.entry("\"" + topic + "\"", Set.of(topic)),
                    Map.entry("`" + topic + "`", Set.of(topic)),
                    Map.entry("[" + topic + "]", Set.of(topic)),
                    Map.entry(topic + ", *", all),
                    Map.entry(topic.toUpperCase(java.util.Locale.ROOT), Set.<String>of()),
                    Map.entry("no-such-" + topic, Set.<String>of()),
                    Map.entry(filtered, Set.<String>of()),
                    Map.entry(other, offline ? Set.<String>of() : Set.of(other)));
            var commands = new ArrayList<>(List.of("--mode", "json", target));
            for (int i = 0; i < cases.size(); i++) {
                commands.add("SHOW TABLES " + cases.get(i).getKey());
                commands.add("SELECT " + i + " AS result_end");
            }
            var show = run("", commands.toArray(String[]::new));
            assertEquals(0, show.status(), show.messages()); assertEquals("", show.messages());
            var results = jsonRows(show.out()).iterator();
            for (int i = 0; i < cases.size(); i++) {
                var names = new java.util.HashSet<String>();
                var listedRow = results.next();
                while (!listedRow.has("result_end")) {
                    assertTrue(names.add(listedRow.get("table_name").textValue()), "patterns must not duplicate rows");
                    listedRow = results.next();
                }
                assertEquals(i, listedRow.get("result_end").intValue());
                assertEquals(cases.get(i).getValue(), names, cases.get(i).getKey());
            }
            assertFalse(results.hasNext());
        }
    }

    /** PLAN §8.7 / §14.1: lag is available in the shaded CLI, counts new offsets and supports patterns.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void showLagThroughTheShadedCli() throws Exception {
        String topic = topic(), url = url(topic);
        var first = run("", "--mode", "json", url, "SYNC " + topic, "SHOW LAG " + topic);
        assertEquals(0, first.status(), first.messages()); assertEquals("", first.messages());
        var initial = jsonRows(first.out()).get(1);
        assertEquals(1, initial.get("cached_up_to").longValue()); assertEquals(0, initial.get("lag").longValue());
        TestStack.send(topic, 0, null, null, "{\"n\":8}".getBytes(StandardCharsets.UTF_8), null);
        var lag = run("", "--mode", "json", url, "SHOW LAG *" + topic.substring(0, topic.length()-1) + "? BY PARTITION", "SHOW LAG no-such-*");
        assertEquals(0, lag.status(), lag.messages()); assertEquals("", lag.messages());
        var row = jsonRow(lag.out());
        assertEquals(0, row.get("partition").intValue()); assertFalse(row.has("partitions"));
        assertEquals(1, row.get("cached_up_to").longValue()); assertEquals(2, row.get("kafka_end").longValue()); assertEquals(1, row.get("lag").longValue());
        assertEquals(1, jsonRows(lag.out()).size(), "an empty second result prints nothing");
        var offline = run("", url + "&offline=true", "SHOW LAG");
        assertEquals(1, offline.status()); assertEquals("ERROR: SHOW LAG needs Kafka and cannot run offline.\n", offline.messages());
    }

    private Path command(String name, String body) throws Exception {
        Path folder = Files.createDirectories(dir.resolve(".kafcacheql/commands"));
        return Files.writeString(folder.resolve(name + ".sql"), body);
    }
    private Output userRun(String input, String... args) throws Exception { return runAtHome(dir, input, args); }

    /** PLAN §14.1: arguments are split "the same way when running and when completing with TAB";
     * a quote opens an argument only when wrapped, and an unclosed quote keeps the cursor in that argument.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandCompletionUsesTheExecutionSplitter() throws Exception {
        String topic = topic(), url = url(topic);
        command("two", "SELECT ${1:string} AS text, n FROM ${2:table};\n");
        pty(topic, url, "commands-shared-split");
    }

    /** PLAN §14.1: "Arguments, and the command name before them, are split on whitespace
     * (Character.isWhitespace), the same way when running and when completing with TAB."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandWhitespaceUsesOneRule() throws Exception {
        String topic = topic(), url = url(topic);
        command("two", "SELECT ${1:string} AS text, n FROM ${2:table};\n");
        for (String space : List.of(" ", "\t", "\u2003", "\u2009", "\u001c")) {
            var output = userRun("", "--mode", "json", url, "/two" + space + "'a" + space + "b'" + space + topic);
            assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
            var rows = jsonRows(output.out()); assertEquals(1, rows.size());
            assertEquals("a" + space + "b", rows.get(0).get("text").textValue()); assertEquals(7, rows.get(0).get("n").intValue());
        }
        var script = userRun("/two\u2003O\u2003" + topic + "\n", "--mode", "json", url);
        assertEquals(0, script.status(), script.messages()); assertEquals("", script.messages());
        assertEquals("{\"text\":\"O\",\"n\":7}\n", script.out());
        pty(topic, url, "commands-unicode-space");
    }

    /** PLAN §14.1: "Any other ${ in the file (unfinished, nested, or a default holding { or })
     * is a file error naming it, never left as text."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void strayUserCommandPlaceholdersAreFileErrors() throws Exception {
        String topic = topic(), url = url(topic);
        for (String placeholder : List.of("${1:int", "${bad${1:int=2}}", "${1:string=a{b}",
                "${bad}", "${1:int=2} ${")) {
            Path file = command("broken", "-- " + placeholder + "\nSELECT 1 AS never;\n");
            var output = userRun("", url, "/broken");
            assertEquals(1, output.status(), placeholder); assertEquals("", output.out());
            assertTrue(output.messages().contains(file.toString()), output.messages());
        }
        // The first closing brace ends the placeholder; later text is outside its default.
        command("literal", "-- ${1:string=a}b}\nSELECT ${1:string} AS value;\n");
        var literal = userRun("", "--mode", "json", url, "/literal");
        assertEquals(0, literal.status(), literal.messages()); assertEquals("", literal.messages());
        assertEquals("{\"value\":\"a\"}\n", literal.out());
        pty(topic, url, "commands-malformed-placeholder");
    }

    /** PLAN §14.1: "table (written as a quoted identifier, quoted as TAB completion quotes topic names)";
     * JDBC's quote character is doubled so the whole argument remains one identifier.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandTableArgumentsDoubleIdentifierQuotes() throws Exception {
        String url = url(topic());
        command("quotecheck", "SELECT 1 AS ${1:table};\n");
        var output = userRun("", "--mode", "json", url, "/quotecheck a\"b");
        assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
        var rows = jsonRows(output.out()); assertEquals(1, rows.size()); assertEquals(1, rows.get(0).size());
        assertEquals(1, rows.get(0).get("a\"b").intValue());
    }

    /** PLAN §14.1: "a file with an error is listed with its error in place of a description,
     * and the others still show"; TAB leaves a file with an error out.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void brokenUserCommandsStayInHelpButNotCompletion() throws Exception {
        String topic = topic(), url = url(topic);
        command("a", "-- One\nSELECT 1;\n");
        command("broken", "SELECT ${2:int};\n");
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-broken-list");
    }

    /** PLAN §14.1: "int (a whole number, checked)" and defaults are checked when the file is read.
     * The manager's clarification requires Long.parseLong and writing the parsed value.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandIntegersUseTheLongRange() throws Exception {
        String url = url(topic());
        command("integer", "SELECT '${1:int}' AS value;\n");
        for (String value : List.of("9223372036854775808", "-9223372036854775809")) {
            var output = userRun("", url, "/integer " + value, "SELECT 999 AS never");
            assertEquals(1, output.status()); assertEquals("", output.out());
            assertTrue(output.messages().contains("Usage: /integer <int>"), output.messages());
        }
        for (var value : List.of(Map.entry("+0009", "9"),
                Map.entry("-9223372036854775808", "-9223372036854775808"),
                Map.entry("9223372036854775807", "9223372036854775807"))) {
            var output = userRun("", "--mode", "json", url, "/integer " + value.getKey());
            assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
            assertEquals(value.getValue(), jsonRow(output.out()).get("value").textValue());
        }
        Path file = command("integer", "SELECT ${1:int=9223372036854775808};\n");
        var invalidDefault = userRun("", url, "/integer 1");
        assertEquals(1, invalidDefault.status()); assertEquals("", invalidDefault.out());
        assertTrue(invalidDefault.messages().contains(file.toString()), invalidDefault.messages());
    }

    /** PLAN §14.1: "Example commands are in the repository under examples/commands";
     * topic first, optional row limits except /last's minutes; /last shows every record in its time window.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void allUserCommandExamplesQueryRealRecords() throws Exception {
        String topic = TestStack.uniqueTopic("cli-examples");
        TestStack.createTopic(topic, 1, Map.of("cleanup.policy", "delete"));
        String key = "O'Brien space";
        long now = System.currentTimeMillis();
        long first = now - 180_000, latest = now - 10_000, damaged = now - 20_000;
        TestStack.sendString(topic, key, "{\"n\":1}", first);
        TestStack.sendString(topic, "other", "{\"n\":2}", latest);
        TestStack.sendString(topic, key, "not json", damaged);
        TestStack.sendString(topic, "other", "{\"n\":3}", now - 15_000);
        String url = url(topic) + "&topic." + topic + ".key.format=string";
        for (String name : List.of("tail", "last", "findkey", "errors", "stats")) {
            command(name, Files.readString(Path.of("examples/commands/" + name + ".sql")));
        }
        var output = userRun("", "--mode", "json", url, "/tail " + topic + " 2", "/last " + topic + " 2",
                "/findkey " + topic + " '" + key.replace("'", "''") + "'", "/errors " + topic, "/stats " + topic);
        assertEquals(0, output.status(), output.messages());
        var results = jsonRows(output.out());
        assertEquals(9, results.size(), output.out());
        var tail = results.subList(0, 2);
        assertEquals(3, tail.get(0).get("_offset").longValue()); assertEquals(2, tail.get(1).get("_offset").longValue());
        var last = results.subList(2, 5);
        assertEquals(List.of(1L, 3L, 2L), last.stream()
                .map(row -> row.get("_offset").longValue()).toList());
        var found = results.subList(5, 7);
        assertEquals(2, found.get(0).get("_offset").longValue()); assertEquals(0, found.get(1).get("_offset").longValue());
        for (var row : found) assertEquals(key, row.get("_key").textValue());
        var error = results.get(7);
        assertEquals(0, error.get("_partition").intValue()); assertEquals(2, error.get("_offset").longValue());
        assertEquals(damaged, error.get("_timestamp").longValue());
        assertTrue(error.get("_decode_error").isTextual()); assertFalse(error.get("_decode_error").textValue().isBlank());
        var stats = results.get(8);
        assertEquals(0, stats.get("_partition").intValue()); assertEquals(4, stats.get("records").longValue());
        assertEquals(0, stats.get("first_offset").longValue()); assertEquals(3, stats.get("last_offset").longValue());
    }

    /** §14.1: "All placeholders are filled in one pass over the text, inside string literals and comments too."
     * Typed table/string substitution quotes identifiers and doubles literal quotes; int is checked as a whole number.
     * "One wrapped in single or double quotes may hold spaces, with that quote doubled inside."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandSubstitutesTypedArgumentsOnce() throws Exception {
        String topic = topic(), url = url(topic);
        String text = "O'Brien ${1:int} costs $5 \\ today for a \"big customer\"";
        TestStack.send(topic, 0, null, null, JSON.writeValueAsBytes(Map.of("n", 12, "text", text)), null);
        command("find", "-- Find ${1:int} in ${2:table}\n"
                + "SELECT n, ${1:int} AS supplied, '${1:int}' AS inside FROM ${2:table} "
                + "WHERE _value ->> '$.text' = ${3:string} AND n = ${1:int};\n");
        for (String argument : List.of("'" + text.replace("'", "''") + "'", "\"" + text.replace("\"", "\"\"") + "\"")) {
            var output = userRun("", "--mode", "json", url, "/find 12 " + topic + " " + argument);
            assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
            var rows = jsonRows(output.out()); assertEquals(1, rows.size());
            var row = rows.get(0);
            assertEquals(12, row.get("n").intValue()); assertEquals(12, row.get("supplied").intValue());
            assertEquals("12", row.get("inside").textValue());
        }
    }

    /** §14.1: "/tail ... stays a tail query."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userTailFetchesOnlyTheTail() throws Exception {
        String topic = topic(), url = url(topic);
        for (int i = 1; i < 10; i++) TestStack.send(topic, 0, null, null, JSON.writeValueAsBytes(Map.of("n", i)), null);
        command("tail", Files.readString(Path.of("examples/commands/tail.sql")));
        var tail = userRun("", "--mode", "json", url, "/tail " + topic + " 2", "SHOW TABLES");
        assertEquals(0, tail.status(), tail.messages()); assertEquals("", tail.messages());
        var rows = jsonRows(tail.out()); assertEquals(3, rows.size());
        assertEquals(9, rows.get(0).get("_offset").longValue()); assertEquals(8, rows.get(1).get("_offset").longValue());
        assertEquals(2, rows.get(2).get("cached_rows").longValue());
    }

    /** PLAN §14.1 User commands: "/last ... last ... 15 minutes ... no LIMIT: a cold cache fetches
     * only those minutes, every record in them shows ... follow /last misses nothing from its window";
     * the optional second argument overrides the window.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userLastFetchesEveryRecordInItsTimeWindow() throws Exception {
        String topic = TestStack.uniqueTopic("cli-last");
        TestStack.createTopic(topic, 2, Map.of("cleanup.policy", "delete"));
        long now = System.currentTimeMillis();
        long[] ages = {1_200_000, 300_000, 60_000, 55_000, 50_000, 45_000, 40_000,
                35_000, 30_000, 25_000, 20_000, 15_000, 10_000, 5_000};
        for (int partition = 0; partition < 2; partition++) for (long age : ages) {
            TestStack.send(topic, partition, now - age, null, JSON.writeValueAsBytes(Map.of("age", age)), null);
        }
        String base = url(topic);
        command("last", Files.readString(Path.of("examples/commands/last.sql")));
        for (int minutes : List.of(15, 2)) {
            Path cache = dir.resolve("last-" + minutes + ".db");
            assertFalse(Files.exists(cache), "the cache starts cold");
            var output = userRun("", "--mode", "json", base + "&cache.path=" + cache,
                    "/last " + topic + (minutes == 15 ? "" : " 2"), "SHOW TABLES");
            assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
            var rows = jsonRows(output.out());
            int first = minutes == 15 ? 1 : 2;
            var expected = new java.util.HashSet<String>();
            for (int partition = 0; partition < 2; partition++) for (int offset = first; offset < ages.length; offset++) {
                expected.add(partition + ":" + offset);
            }
            var actual = new java.util.HashSet<String>();
            long previous = Long.MAX_VALUE;
            assertEquals(expected.size() + 1, rows.size(), "records followed by SHOW TABLES");
            for (var row : rows.subList(0, rows.size() - 1)) {
                long timestamp = row.get("_timestamp").longValue();
                assertTrue(timestamp >= now - minutes * 60_000L && timestamp <= previous, row.toString());
                previous = timestamp;
                assertTrue(actual.add(row.get("_partition") + ":" + row.get("_offset")), row.toString());
            }
            assertEquals(expected, actual, "every record in the window, without a row limit");
            assertEquals(expected.size(), rows.getLast().get("cached_rows").longValue(),
                    "a cold cache fetched only the time window");
        }
        try (var follow = new Following("", "--mode", "json", base + "&cache.path=" + dir.resolve("last-2.db"),
                "follow 0.1 /last " + topic + " 2")) {
            var initial = follow.rows(24);
            assertEquals(24, initial.stream().map(row -> row.get("_partition") + ":" + row.get("_offset")).distinct().count(),
                    "all records in two minutes, beyond even the old default limit of 20");
            for (int partition = 0; partition < 2; partition++) for (int n = 0; n < 3; n++) {
                TestStack.send(topic, partition, System.currentTimeMillis(), null,
                        JSON.writeValueAsBytes(Map.of("age", 0)), null);
            }
            var seen = new java.util.HashSet<String>();
            while (seen.size() < 6) {
                var row = follow.row();
                assertTrue(seen.add(row.get("_partition") + ":" + row.get("_offset")), row.toString());
            }
            assertEquals(Set.of("0:14", "0:15", "0:16", "1:14", "1:15", "1:16"), seen,
                    "a burst from both partitions is returned in full, without a LIMIT gap");
            follow.awaitRuns(follow.completedRuns() + 2);
            follow.stop();
        }
    }

    /** §14.1: "Too few or too many arguments (Expected 1 argument., Expected 1 to 3 arguments.),
     * or one that doesn't fit its type, is an error showing the usage, and nothing runs";
     * a table argument "already quoted ... is taken as the name inside".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandArgumentErrorsRunNothing() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read a topic\nSELECT * FROM ${2:table} LIMIT ${1:int};\n");
        for (String args : List.of("", "2", "2 " + topic + " extra", "bad " + topic, "1.5 " + topic, "1; " + topic, "2 'unclosed")) {
            var output = userRun("", url, "/read " + args, "SELECT 999 AS never");
            assertEquals(1, output.status(), output.messages()); assertEquals("", output.out());
            assertTrue(output.messages().contains("/read <int> <table>"), output.messages());
        }
        command("one", "SELECT n FROM ${1:table};\n");
        command("optional", "SELECT n, ${2:string=text} AS text FROM ${1:table} LIMIT ${3:int=20};\n");
        for (var shape : List.of(
                List.of("one", "Expected 1 argument.", "/one <table>"),
                List.of("read", "Expected 2 arguments.", "/read <int> <table>"),
                List.of("optional", "Expected 1 to 3 arguments.", "/optional <table> [<string>=text] [<int>=20]"))) {
            for (String args : List.of("", " a b c d")) {
                var output = userRun("", url, "/" + shape.get(0) + args, "SELECT 999 AS never");
                assertEquals(1, output.status()); assertEquals("", output.out());
                assertEquals("ERROR: " + shape.get(1) + "\nUsage: " + shape.get(2) + "\n", output.messages());
            }
        }
        for (String table : List.of("\"" + topic, "\"" + topic + "\"suffix", "\"" + topic + "\"\"")) {
            var output = userRun("", url, "/read 2 " + table, "SELECT 999 AS never");
            assertEquals(1, output.status()); assertEquals("", output.out());
            assertTrue(output.messages().contains("Invalid quoted argument"), output.messages());
            assertTrue(output.messages().contains("Usage: /read <int> <table>"), output.messages());
        }
        var cache = userRun("", "--mode", "json", url, "SHOW TABLES");
        assertEquals(0, cache.status(), cache.messages());
        assertTrue(jsonRow(cache.out()).get("cached_rows").isNull(), cache.out());
    }

    /** PLAN §14.1: "a ; ending the command (spaces around it allowed) is dropped";
     * "an argument that itself ends in ; is single-quoted"; commands work in sessions, stdin and arguments.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandsAllowTrailingSemicolons() throws Exception {
        String topic = topic(), url = url(topic);
        for (int i = 1; i <= 20; i++) TestStack.send(topic, 0, null, null, JSON.writeValueAsBytes(Map.of("n", i)), null);
        for (String name : List.of("stats", "tail")) {
            command(name, Files.readString(Path.of("examples/commands/" + name + ".sql")));
        }
        command("literal", "SELECT ${1:string} AS text;\n");
        var invocations = List.of("/stats \"" + topic + "\" ;", "/stats \"" + topic + "\";", "/stats " + topic + ";",
                "/tail \"" + topic + "\" ;", "/tail \"" + topic + "\" 10; \u2003",
                "/literal 'abc;'", "/literal 'abc;';", "/literal \"abc;\"", "/literal \"abc;\";");
        for (boolean stdin : List.of(false, true)) {
            var output = stdin ? userRun(String.join("\n", invocations) + "\n", "--mode", "json", url)
                    : userRun("", java.util.stream.Stream.concat(java.util.stream.Stream.of("--mode", "json", url),
                            invocations.stream()).toArray(String[]::new));
            assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
            var rows = jsonRows(output.out()).iterator();
            for (int i = 0; i < invocations.size(); i++) {
                if (i < 3) {
                    var row = rows.next();
                    assertEquals(21, row.get("records").intValue());
                    assertEquals(0, row.get("first_offset").intValue());
                    assertEquals(20, row.get("last_offset").intValue());
                } else if (i < 5) {
                    for (int n = 0; n < (i == 3 ? 20 : 10); n++) assertEquals(20 - n, rows.next().get("_offset").intValue());
                } else assertEquals("{\"text\":\"abc;\"}", rows.next().toString());
            }
            assertFalse(rows.hasNext());
        }
        JSON.writeValue(dir.resolve("command-lines.json").toFile(), invocations);
        pty(topic, url, "commands-semicolons");
    }

    /** §14.1: "The numbers run from 1 with no gap, and a number used twice has one type";
     * "the value checked as an argument ... when the file is read", "its default at most once";
     * "a file that breaks any of this is an error naming it." */
    @Test void malformedUserCommandNamesItsFile() throws Exception {
        String url = url(topic());
        for (String body : List.of("SELECT ${2:int}", "SELECT ${1:int}, ${1:string}", "SELECT ${0:int}",
                "SELECT ${1:int=bad}", "SELECT ${1:int=2}, ${1:int=2}")) {
            Path file = command("broken", body);
            var output = userRun("", url, "/broken 1");
            assertEquals(1, output.status()); assertEquals("", output.out());
            assertTrue(output.messages().contains(file.toString()), output.messages());
        }
    }

    /** §14.1: "A placeholder may give a default ... which makes its argument optional";
     * the default is checked as an argument of its type when the file is read.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void omittedUserCommandArgumentsUseDefaults() throws Exception {
        String topic = topic(), url = url(topic);
        command("default", "-- Defaults\nSELECT n, ${2:int=20} AS amount, ${2:int} AS repeated, "
                + "${3:string=O'Brien space} AS text FROM ${1:table=" + topic + "};\n");
        var output = userRun("", "--mode", "json", url, "/default");
        assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
        assertEquals("{\"n\":7,\"amount\":20,\"repeated\":20,\"text\":\"O'Brien space\"}\n", output.out());
        pty(topic, url, "commands-default-help");
    }

    /** §14.1: "A placeholder may give a default ... which makes its argument optional";
     * an explicit argument replaces the default.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void suppliedUserCommandArgumentsOverrideDefaults() throws Exception {
        String topic = topic(), url = url(topic);
        command("default", "SELECT n, ${2:int=20} AS amount FROM ${1:table};\n");
        var output = userRun("", "--mode", "json", url, "/default " + topic + " 3");
        assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
        assertEquals("{\"n\":7,\"amount\":3}\n", output.out());
    }

    /** §14.1: "only trailing arguments may be optional, so once a number has a default every
     * higher number has one"; a breach is a file error naming it. */
    @Test void optionalUserCommandArgumentBeforeRequiredIsRejected() throws Exception {
        String url = url(topic());
        Path file = command("broken", "SELECT ${1:int=20}, ${2:int};\n");
        var output = userRun("", url, "/broken 1 2");
        assertEquals(1, output.status()); assertEquals("", output.out());
        assertTrue(output.messages().contains(file.toString()), output.messages());
    }

    /** §14.1: "A command works wherever a statement does ... as an argument, a whole argument
     * starting with / is one. Its failure counts as a failed statement for the exit status."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandsInArgumentsAndStdin() throws Exception {
        String url = url(topic());
        command("answer", "-- Answer\nSELECT ${1:int} AS answer;\n");
        command("many", "SELECT 1; SELECT 2;");
        for (boolean stdin : List.of(false, true)) {
            var good = stdin ? userRun("/answer 42\nSELECT 7 AS next;\n", "--mode", "json", url)
                    : userRun("", "--mode", "json", url, "/answer 42", "SELECT 7 AS next");
            assertEquals(0, good.status(), good.messages()); assertEquals("", good.messages());
            assertEquals("{\"answer\":42}\n{\"next\":7}\n", good.out());
            for (String bad : List.of("/answer bad", "/missing", "/many")) {
                var failure = stdin ? userRun(bad + "\nSELECT 999 AS never;\n", url)
                        : userRun("", url, bad, "SELECT 999 AS never");
                assertEquals(1, failure.status()); assertEquals("", failure.out());
                assertTrue(failure.messages().startsWith("ERROR: "), failure.messages());
            }
        }
    }

    /** PLAN §14.1: "A command line is checked at once against one pattern";
     * "/, / x, //x or /STATS ... is an error at once ... and to type help, never a statement left waiting for ;".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void invalidSlashCommandsFailImmediately() throws Exception {
        String topic = topic(), url = url(topic);
        command("stats", "SELECT n FROM ${1:table};\n");
        for (String invalid : List.of("/", "/ x", "//x", "/STATS")) {
            String expected = "ERROR: Invalid command \"" + invalid + "\": a command is / followed by its name "
                    + "(lowercase letters, digits, _ and -). Type help for the list.\n";
            for (boolean stdin : List.of(false, true)) {
                var output = stdin ? userRun(invalid + "\nSELECT 999 AS never;\n", url)
                        : userRun("", url, invalid, "SELECT 999 AS never");
                assertEquals(1, output.status()); assertEquals("", output.out());
                assertEquals(expected, output.messages());
            }
        }
        pty(topic, url, "commands-invalid");
    }

    /** §14.1: "a line starting with / while no statement is open is a command,
     * except one starting with a /* comment ... no ; needed";
     * "an unknown /name is an error ending Type help for the list. in a session."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandsInSession() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-session");
    }

    /** §14.1: "help ends with the user commands, one line each (name and description)";
     * "help <name> or help /<name> prints the usage line, a blank line, then the file as written".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandHelpInSession() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        Files.writeString(dir.resolve(".kafcacheql/commands/UPPER.sql"), "SELECT 1");
        Files.writeString(dir.resolve(".kafcacheql/commands/ignored.txt"), "SELECT 1");
        pty(topic, url, "commands-help");
    }

    /** §14.1: "TAB after a lone / lists the command names with each description beside it".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandNamesAndDescriptionsComplete() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        command("count", "-- Count records\nSELECT count(*) FROM ${1:table};\n");
        pty(topic, url, "commands-slash-tab");
    }

    /** §14.1: "after help it completes command names too".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandHelpNamesComplete() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-help-tab");
    }

    /** §14.1: "at a table argument topic names"; a table argument "already quoted, as TAB inserts it,
     * is taken as the name inside", including a quoted prefix during completion.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandTableArgumentsComplete() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${2:table} LIMIT ${1:int};\n");
        pty(topic, url, "commands-table-tab");
    }

    /** PLAN §14.1: "a ; ending the command ... is dropped" and arguments split
     * "the same way when running and when completing with TAB"; at a table argument TAB offers topics.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandCompletionAfterTerminator() throws Exception {
        String topic = topic(), url = url(topic);
        command("stats", "SELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-tab-after-terminator");
    }

    /** PLAN §14.1: commands "end at the end of [their] line" and work in "the session and in standard input";
     * each pasted physical line follows stdin's statement and command boundaries.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void pastedPhysicalLinesUseTheScriptRules() throws Exception {
        String topic = topic(), url = url(topic);
        for (String name : List.of("stats", "tail")) command(name, Files.readString(Path.of("examples/commands/" + name + ".sql")));
        command("echo", "SELECT ${1:string} AS value;\n");
        pty(topic, url, "commands-paste-lines");
    }

    /** PLAN §14.1: "Ctrl-C cancels the running statement ... not the session";
     * cancellation covers the handoff after accepting a command or SQL, including command loading.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void cancelImmediatelyAfterAcceptingALine() throws Exception {
        String topic = topic(), url = url(topic);
        command("slow", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) "
                + "SELECT sum(n) AS total FROM t;\n");
        pty(topic, url, "commands-immediate-cancel");
    }

    /** §14.1: "The file is read each time ... a new or changed file works at once, without a restart."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void userCommandFilesReloadInSession() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-reload");
    }

    /** §14.1: real terminal, prompt/quit/exit/EOF, errors continue, Ctrl-C cancels, in-memory history.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void interactiveSessionThroughARealPty() throws Exception {
        String topic = topic(), url = url(topic) + "&topics.include=" + topic + ".*|shop-" + topic;
        TestStack.createTopic("shop-" + topic, 1, Map.of());
        TestStack.createTopic(topic + "-north-a", 1, Map.of());
        TestStack.createTopic(topic + "-north-b", 1, Map.of());
        TestStack.createTopic(topic + "-south", 1, Map.of());
        pty(topic, url, "printing");
        pty(topic, url);
    }

    /** PLAN §14.1 follow: "highest offset shown per partition"; "each batch, the first included,
     * prints oldest first ... by _timestamp ... ties by _partition then _offset";
     * Output modes: "one JSON object per row ... with no enclosing array", also after SIGINT. */
    @Test void followJsonTracksPartitionsAndOrdersBatches() throws Exception {
        String topic = TestStack.uniqueTopic("cli-follow");
        TestStack.createTopic(topic, 2, Map.of("cleanup.policy", "delete"));
        for (var record : List.of(new long[]{0, 30, 30}, new long[]{1, 10, 10}, new long[]{0, 20, 20},
                new long[]{1, 20, 21}, new long[]{0, 20, 22})) {
            TestStack.send(topic, (int) record[0], TestStack.recent(record[1]), null,
                    JSON.writeValueAsBytes(Map.of("n", record[2])), null);
        }
        String sql = "WITH records AS (SELECT _partition, _offset, _timestamp, n, _value FROM \"" + topic
                + "\") SELECT * FROM records ORDER BY _timestamp DESC, _partition DESC, _offset DESC";
        try (var follow = new Following("", "--mode", "json", url(topic), "follow " + sql)) {
            var first = follow.rows(5);
            assertEquals(List.of(10, 20, 22, 21, 30), first.stream()
                    .map(row -> row.get("n").intValue()).toList());
            var seen = new java.util.HashSet<String>();
            for (var row : first) {
                assertTrue(seen.add(row.get("_partition") + ":" + row.get("_offset")));
                assertTrue(row.get("_value").isObject(), row.toString());
            }
            TestStack.send(topic, 1, TestStack.recent(40), null, JSON.writeValueAsBytes(Map.of("n", 40)), null);
            TestStack.send(topic, 0, TestStack.recent(50), null, JSON.writeValueAsBytes(Map.of("n", 50)), null);
            long previousTime = Long.MIN_VALUE, previousPartition = -1, previousOffset = -1;
            while (seen.size() < 7) {
                var row = follow.row();
                long timestamp = row.get("_timestamp").longValue(), partition = row.get("_partition").longValue();
                long offset = row.get("_offset").longValue();
                assertTrue(timestamp > previousTime || timestamp == previousTime
                        && (partition > previousPartition || partition == previousPartition && offset > previousOffset), row.toString());
                assertTrue(seen.add(partition + ":" + offset), "never repeat " + row);
                previousTime = timestamp; previousPartition = partition; previousOffset = offset;
            }
            assertEquals(Set.of("0:0", "0:1", "0:2", "0:3", "1:0", "1:1", "1:2"), seen);
            follow.awaitRuns(follow.completedRuns() + 2);
            follow.stop();
        }
    }

    /** PLAN §14.1 follow: "a run with no new rows prints nothing in any mode, never an empty []";
     * Output modes: "an empty result prints nothing" for normal JSON queries too. */
    @Test void followEmptyRunsPrintNothing() throws Exception {
        String topic = TestStack.uniqueTopic("cli-quiet");
        TestStack.createTopic(topic, 1, Map.of("cleanup.policy", "delete"));
        String url = url(topic), query = "SELECT _partition, _offset FROM \"" + topic + "\" WHERE _offset >= 0";
        for (String mode : List.of("json", "table", "line")) {
            try (var follow = new Following("", "--mode", mode, url, "follow 0.1 " + query)) {
                follow.awaitRuns(3);
                follow.stop();
                assertEquals("", follow.output(), mode + ": initially empty runs print nothing");
            }
        }
        var normal = run("", "--mode", "json", url, query);
        assertEquals(0, normal.status(), normal.messages()); assertEquals("", normal.out());
        TestStack.send(topic, 0, null, null, "{}".getBytes(StandardCharsets.UTF_8), null);
        for (String mode : List.of("json", "table", "line")) {
            try (var follow = new Following("", "--mode", mode, url, "follow 0.1 " + query)) {
                if (mode.equals("json")) assertEquals(0, follow.row().get("_offset").longValue());
                follow.awaitRuns(3);
                follow.stop();
                String expected = switch (mode) {
                    case "json" -> "{\"_partition\":0,\"_offset\":0}\n";
                    case "line" -> "_partition: 0\n   _offset: 0\n";
                    default -> "_partition | _offset\n-----------+--------\n0          | 0      \n";
                };
                assertEquals(expected, follow.output(), mode + ": quiet reruns add no output");
            }
        }
    }

    /** PLAN §14.1 follow: "table prints the header once ... first batch's column widths";
     * "Ctrl-C during a run or between runs ... returns the prompt (it is not a failure)".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followInSessionSharesCommandsPrintingAndCancellation() throws Exception {
        String topic = topic(), url = url(topic);
        command("tail", "-- Tail records\nSELECT _partition, n, _offset FROM ${1:table} ORDER BY _offset DESC LIMIT ${2:int=20};\n");
        command("slow", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) "
                + "SELECT 0 AS _partition, 0 AS _offset, sum(n) AS total FROM t;\n");
        pty(topic, url, () -> {
            TestStack.await(() -> Files.exists(dir.resolve("follow-first")), "follow prints its first row");
            TestStack.send(topic, 0, null, null, "{\"n\":123456}".getBytes(StandardCharsets.UTF_8), null);
            TestStack.send(topic, 0, null, null, "{\"n\":8}".getBytes(StandardCharsets.UTF_8), null);
        }, "follow-session");
    }

    /** PLAN §14.1: "Ctrl-C cancels the running statement"; for follow, "during a run or between runs
     * ends follow and returns the prompt"; an interrupt typed ahead with Enter still cancels once.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void queuedInterruptCancelsTheAcceptedStatement() throws Exception {
        String topic = topic(), url = url(topic);
        command("slow", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) "
                + "SELECT sum(n) AS total FROM t;\n");
        command("last", Files.readString(Path.of("examples/commands/last.sql")));
        pty(topic, url, "follow-queued-cancel");
    }

    /** PLAN §14.1: Ctrl-C cancels the running statement; typed-ahead input still belongs
     * to the next prompt, including JLine's bracketed paste of several physical lines.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void queuedBracketedPasteSurvivesCancellation() throws Exception {
        String topic = topic(), url = url(topic);
        command("slow", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) SELECT sum(n) FROM t;");
        command("echo", "SELECT ${1:string} AS value;");
        pty(topic, url, "queued-paste");
    }

    /** PLAN §14.1: terminal suspension is delegated to the terminal, also during execution.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void terminalCanSuspendAndResumeDuringExecution() throws Exception {
        String topic = topic(), url = url(topic);
        command("slow", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) SELECT sum(n) FROM t;");
        pty(topic, url, "suspend");
    }

    /** PLAN §14.1 follow: "A warning the driver repeats on every run ... is printed once per follow."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followPrintsEachDriverWarningOnce() throws Exception {
        String topic = topic();
        String url = url(topic) + "&append.default.window=30s&append.default.window.max.records=10";
        try (var follow = new Following("", "--mode", "json", url,
                "follow 0.1 SELECT _partition, _offset FROM \"" + topic + "\"")) {
            assertEquals(0, follow.row().get("_offset").longValue());
            follow.awaitRuns(4);
            follow.stop("WARN: " + topic + ": only records from the last 30s are read, up to 10 per partition; "
                    + "add a _timestamp or _offset condition to read more.\n");
        }
    }

    /** PLAN §14.1 follow: "When every row of a rerun (not the first run) is new ... prints once,
     * to standard error, a warning that more may have arrived than the query returns and to raise its LIMIT."
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followWarnsOnceWhenARerunIsEntirelyNew() throws Exception {
        String topic = topic(), url = url(topic);
        try (var follow = new Following("", "--mode", "json", url,
                "follow 2 SELECT _partition, _offset FROM \"" + topic + "\" ORDER BY _offset DESC LIMIT 1")) {
            assertEquals(0, follow.row().get("_offset").longValue());
            follow.awaitRuns(2); // Empty reruns must not give the warning.
            for (int burst = 1; burst <= 2; burst++) {
                for (int n = 0; n < 3; n++) TestStack.send(topic, 0, null, null,
                        JSON.writeValueAsBytes(Map.of("n", burst * 3 + n)), null);
                assertEquals(burst * 3, follow.row().get("_offset").longValue());
            }
            follow.awaitRuns(follow.completedRuns() + 2);
            follow.stop("WARN: follow: every row of a rerun is new; more may have arrived than the query returns. Raise its LIMIT.\n");
        }
    }

    /** PLAN §14.1 follow: the all-new warning applies to "a LIMIT anywhere in it,
     * in a WITH or a subquery too (as the driver's parser reads it)".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followFindsLimitsThroughoutTheStatement() throws Exception {
        String topic = topic(), url = url(topic);
        String limited = "SELECT _partition, _offset FROM \"" + topic
                + "\" WHERE _partition=0 ORDER BY _offset DESC LIMIT 1";
        String empty = "SELECT _partition, _offset FROM \"" + topic + "\" WHERE 0";
        long offset = 0;
        for (String query : List.of("WITH t AS (" + limited + ") SELECT * FROM t",
                "SELECT * FROM (" + limited + ")",
                empty + " UNION ALL SELECT * FROM (" + limited + ")",
                "WITH t AS (" + limited + ") SELECT * FROM t UNION ALL " + empty)) {
            try (var follow = new Following("", "--mode", "json", url, "follow .1 " + query)) {
                assertEquals(offset, follow.row().get("_offset").longValue());
                follow.awaitRuns(2);
                for (int n = 0; n < 2; n++) {
                    TestStack.send(topic, 0, null, null, JSON.writeValueAsBytes(Map.of("n", n)), null);
                    assertEquals(++offset, follow.row().get("_offset").longValue());
                }
                follow.awaitRuns(follow.completedRuns() + 2);
                follow.stop("WARN: follow: every row of a rerun is new; more may have arrived than the query returns. Raise its LIMIT.\n");
            }
        }
    }

    /** PLAN §14.1 follow: the all-new warning requires "the statement has a LIMIT
     * (as the driver's parser reads it)", after filling a user command.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followDoesNotWarnWithoutALimit() throws Exception {
        String topic = topic(), url = url(topic);
        command("recent", "SELECT _partition, _offset FROM ${1:table} WHERE _offset >= (SELECT max(_offset) FROM ${1:table}) /* LIMIT 1 */;");
        try (var follow = new Following("", "--mode", "json", url, "follow 0.1 /recent " + topic)) {
            assertEquals(0, follow.row().get("_offset").longValue());
            follow.awaitRuns(2);
            TestStack.send(topic, 0, System.currentTimeMillis(), null, TestStack.utf8("{\"n\":8}"), null);
            assertEquals(1, follow.row().get("_offset").longValue());
            follow.awaitRuns(follow.completedRuns() + 2);
            follow.stop();
        }
    }

    /** PLAN §14.1 follow: "a row's other columns are shown as they were when it first appeared
     * (a later change on the other side of a join reprints nothing)"; LEFT JOIN shows every record.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followLeftJoinOnlyPrintsNewDrivingRecords() throws Exception {
        String driving = topic(), joined = TestStack.uniqueTopic("cli-partner");
        TestStack.createTopic(joined, 1, Map.of("cleanup.policy", "compact"));
        String url = url(driving) + "&topics.include=" + driving + "|" + joined
                + "&topic." + joined + ".mode=compacted&topic." + joined + ".key.format=json&topic." + joined + ".value.format=json";
        String sql = "SELECT a._partition, a._offset, a.n, b._value ->> '$.label' AS partner FROM \""
                + driving + "\" a LEFT JOIN \"" + joined + "\" b ON a._key = b._key";
        byte[] key = "{\"id\":42}".getBytes(StandardCharsets.UTF_8);
        try (var follow = new Following("", "--mode", "json", url, "follow " + sql)) {
            var first = follow.row();
            assertEquals(7, first.get("n").intValue()); assertTrue(first.get("partner").isNull());
            for (String label : List.of("joined", "changed")) {
                TestStack.send(joined, 0, null, key, JSON.writeValueAsBytes(Map.of("label", label)), null);
                follow.awaitRuns(follow.completedRuns() + 3);
                TestStack.send(driving, 0, null, key, JSON.writeValueAsBytes(Map.of("n", label.equals("joined") ? 8 : 9)), null);
                var row = follow.row();
                assertEquals(label.equals("joined") ? 8 : 9, row.get("n").intValue());
                assertEquals(label, row.get("partner").textValue());
            }
            follow.awaitRuns(follow.completedRuns() + 2);
            follow.stop();
        }
    }

    /** PLAN §14.1 follow: "exactly one _partition and one _offset column (by name; in a join,
     * the driving topic's) ... otherwise follow stops at once with an error saying so".
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followRequiresUnambiguousIdentityBeforePrinting() throws Exception {
        String topic = topic(), url = url(topic);
        for (String sql : List.of("SELECT _partition, n FROM \"" + topic + "\"",
                "SELECT * FROM \"" + topic + "\" a LEFT JOIN \"" + topic + "\" b ON a.n = b.n",
                "SELECT _partition, _partition, _offset FROM \"" + topic + "\"")) {
            var output = run("", "--mode", "json", url, "follow " + sql, "SELECT 99 AS never");
            assertEquals(1, output.status()); assertEquals("", output.out());
            assertEquals("ERROR: follow requires exactly one _partition and one _offset column in the result.\n", output.messages());
        }
        command("drop", "DROP TABLE ${1:table};\n");
        for (String sql : List.of("SHOW TABLES", "/drop " + topic)) {
            var output = run("", url, "follow " + sql);
            assertEquals(1, output.status()); assertEquals("", output.out());
            assertTrue(output.messages().contains("SELECT"), output.messages());
        }
    }

    /** PLAN §14.1 follow: "pause between runs ... starts only after the previous run has finished,
     * its last row printed ... a slow run ... is still followed by the full pause"; "seconds, decimals allowed",
     * "any number of decimals, rounded to the nearest nanosecond, the minimum checked after rounding",
     * "at least 0.1 and 1 by default"; case-insensitive, works
     * "wherever a statement does" and reads that statement using the usual SQL/command boundaries.
     * PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array. */
    @Test void followIntervalAndInputRules() throws Exception {
        String topic = topic(), url = url(topic);
        String query = "SELECT _partition, _offset, n FROM \"" + topic + "\"";
        for (String seconds : List.of("0.5", "2", "1.25", "0.1", "0.1000000001", "0.0999999995", "0.1000000005")) {
            for (boolean stdin : seconds.equals("2") ? List.of(false, true) : List.of(false)) {
                Path boundaries = dir.resolve((stdin ? "stdin-" : "argument-") + seconds);
                long nanos = new java.math.BigDecimal(seconds).movePointRight(9).setScale(0, java.math.RoundingMode.HALF_UP).longValueExact();
                try (var follow = stdin ? new Following(boundaries, "FOLLOW " + seconds + " " + query + ";\n", "--mode", "json", url)
                        : new Following(boundaries, "", "--mode", "json", url, "follow " + seconds + " " + query)) {
                    assertEquals(0, follow.row().get("_offset").longValue());
                    follow.awaitRuns(3);
                    follow.stop();
                }
                var events = Files.readAllLines(boundaries).stream().map(line -> line.split(" ")).toList();
                assertTrue(events.size() >= 5, events.toString());
                assertTrue(Long.parseLong(events.get(1)[2]) - Long.parseLong(events.get(0)[2]) >= TimeUnit.SECONDS.toNanos(3),
                        "the first run was slow");
                for (int run = 1; run <= 2; run++) {
                    var start = events.get((run - 1) * 2);
                    var end = events.get((run - 1) * 2 + 1);
                    var next = events.get(run * 2);
                    assertEquals("start", start[0]); assertEquals(Integer.toString(run), start[1]);
                    assertEquals("end", end[0]); assertEquals(Integer.toString(run), end[1]);
                    assertEquals("start", next[0]); assertEquals(Integer.toString(run + 1), next[1]);
                    long gap = Long.parseLong(next[2]) - Long.parseLong(end[2]);
                    assertTrue(gap >= nanos, "pause after run " + run + " (" + seconds + " s): " + gap + " ns");
                }
            }
        }
        for (String invalid : List.of("follow", "follow;", "follow ;", "follow 0", "follow -1", "follow x",
                "follow 0.05 " + query, "follow 0 " + query, "follow -1 " + query, "follow x " + query,
                "follow 9223372036854775808 " + query, "follow 0.0999999994 " + query)) {
            for (boolean stdin : List.of(false, true)) {
                var output = stdin ? run(invalid + "\n", url) : run("", url, invalid);
                assertEquals(1, output.status()); assertEquals("", output.out());
                assertTrue(output.messages().contains("Usage: follow [<seconds>] <statement>"), output.messages());
            }
        }
        command("tail", Files.readString(Path.of("examples/commands/tail.sql")));
        pty(topic, url, "follow-invalid");
    }

    private void pty(String topic, String url, String... mode) throws Exception { pty(topic, url, null, mode); }

    private void pty(String topic, String url, Runnable during, String... mode) throws Exception {
        Path probe = Path.of(CliIT.class.getResource("/probe/CliPtyProbe.py").toURI());
        Path transcript = dir.resolve("pty.txt");
        String version;
        try (var connection = DriverManager.getConnection(url)) { version = connection.getMetaData().getDriverVersion(); }
        Path badInputs = dir.resolve("bad-inputs.json");
        JSON.writeValue(badInputs.toFile(), io.github.ifnesi.kafcacheql.testkit.SqlErrors.badInputs());
        Path refreshProbe = Path.of(CliIT.class.getResource("/probe/CliRefreshProbe.java").toURI());
        var command = new ArrayList<>(List.of("python3", probe.toString(), java(), System.getProperty("java.io.tmpdir"),
                jar(), url, topic, version, badInputs.toString(), TestStack.BOOTSTRAP,
                dir.resolve("cache.db").toRealPath().toString(), dir.toString(), refreshProbe.toString()));
        command.addAll(List.of(mode));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(transcript.toFile()).start();
        try {
            if (during != null) during.run();
            if (mode.length == 0) {
                // §14.1: a topic created after the prompt appears is picked up by the background refresh.
                TestStack.await(() -> Files.exists(dir.resolve("completion-ready")) || !process.isAlive(), "completion session starts");
                assertTrue(process.isAlive(), Files.readString(transcript));
                TestStack.createTopic(topic + "-later", 1, Map.of());
                Files.writeString(dir.resolve("completion-created"), "");
            }
            assertTrue(process.waitFor(100, TimeUnit.SECONDS), "PTY probe finishes");
            String output = Files.readString(transcript); System.out.print(output);
            assertEquals(0, process.exitValue(), output);
            io.github.ifnesi.kafcacheql.testkit.SqlErrors.assertReadable(output);
            assertTrue(output.contains("PTY checks passed"), output);
        } finally { process.destroyForcibly(); }
    }
}
