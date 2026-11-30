package io.github.ifnesi.kafcacheql;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ifnesi.kafcacheql.testkit.TestStack;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** PLAN §14.1: the standalone shaded JAR is a JDBC client, exercised as a terminal/script user. */
class CliIT {
    @TempDir Path dir;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String USAGE = "Usage: java -jar kafcacheql-jdbc.jar [--mode table|line|json] <jdbc-url> [statement ...]\n"
            + "       java -jar kafcacheql-jdbc.jar --version\n";
    @BeforeAll static void stack() { TestStack.requireUp(); }

    private String topic() {
        String topic = TestStack.uniqueTopic("cli");
        TestStack.createTopic(topic, 1, Map.of("cleanup.policy", "delete"));
        TestStack.send(topic, 0, null, "{\"id\":42}".getBytes(StandardCharsets.UTF_8),
                "{\"n\":7,\"nested\":{\"ok\":true}}".getBytes(StandardCharsets.UTF_8),
                List.of(new RecordHeader("text", "hello".getBytes(StandardCharsets.UTF_8))));
        return topic;
    }
    private String url(String topic) throws Exception {
        Properties p = new Properties();
        p.setProperty("cache.path", dir.resolve("cache.db").toString());
        p.setProperty("topics.include", topic);
        p.setProperty("topic." + topic + ".key.format", "json");
        p.setProperty("topic." + topic + ".value.format", "json");
        Path config = dir.resolve("client.properties");
        try (var out = Files.newOutputStream(config)) { p.store(out, null); }
        return "jdbc:kafcacheql://" + TestStack.BOOTSTRAP + "?config.file=" + config;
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
        List<String> command = new ArrayList<>(List.of(java(), "-Xmx1g", "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"), "-jar", jar()));
        if (home != null) command.add(1, "-Duser.home=" + home);
        command.addAll(List.of(args));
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
    private static String java() { return System.getProperty("test.cli.java", Path.of(System.getProperty("java.home"), "bin", "java").toString()); }
    private static String jar() { return Path.of(System.getProperty("shadedJar")).toAbsolutePath().toString(); }

    /** §14.1: --version needs neither a URL nor a connection, and takes no other arguments. */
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

    /** §14.1: each argument is one statement; aligned header/NULL, JSON numbers and nested JSON. */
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
        var row = JSON.readTree(lines.getFirst()).get(0);
        assertEquals(7, row.get("n").intValue()); assertTrue(row.get("n").isNumber());
        assertTrue(row.get("absent").isNull()); assertEquals("plain", row.get("text").textValue());
        assertEquals(42, row.get("_key").get("id").intValue());
        assertTrue(row.get("_value").get("nested").get("ok").booleanValue());
        assertEquals("hello", row.get("_headers").get(0).get("value").textValue());
        assertEquals(2, JSON.readTree(lines.get(1)).get(0).get("second").intValue());
        // §14.1: nesting applies only to exactly one complete JSON value; other text is unchanged.
        for (String text : List.of("123 trailing", "", "   ", "plain text", "123 456", "{} []")) {
            String sql = "SELECT '" + text + "' AS _value, '" + text + "' AS _key, '" + text + "' AS _headers";
            var literal = run("", "--mode", "json", url, sql);
            assertEquals(0, literal.status(), literal.messages()); assertEquals("", literal.messages());
            var object = JSON.readTree(literal.out()).get(0);
            for (String column : List.of("_value", "_key", "_headers")) {
                assertTrue(object.get(column).isTextual(), literal.out());
                assertEquals(text, object.get(column).textValue());
            }
        }
        var nested = run("", "--mode", "json", url,
                "SELECT ' 123 ' AS _value, 'true' AS _key, 'null' AS _headers UNION ALL SELECT '[1]' AS _value, '{}' AS _key, '\"text\"' AS _headers");
        assertEquals(0, nested.status(), nested.messages()); assertEquals("", nested.messages());
        var complete = JSON.readTree(nested.out());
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
        assertEquals(42, JSON.readTree(backed.out()).get(0).get("ms").longValue());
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
                    assertEquals(control, JSON.readTree(escaped.out()).get(0).get(label).textValue());
                    assertFalse(escaped.out().contains("\u001b")); assertFalse(escaped.out().contains("\r"));
                },
                () -> {
                    String direct = "SELECT ms FROM \"" + schemaTopic + "\" WHERE _offset=0", literal = "SELECT 1.5 AS ms";
                    for (String query : List.of(direct + " UNION ALL " + literal, literal + " UNION ALL " + direct)) {
                        var union = run("", "--mode", "json", schemaUrl, query);
                        assertEquals(0, union.status(), union.messages()); assertEquals("", union.messages());
                        var values = JSON.readTree(union.out());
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
        assertEquals(42, JSON.readTree(schemaJson.out()).get(0).get("id").longValue());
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
        assertEquals(42, JSON.readTree(protobuf.out()).get(0).get("id").longValue());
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
                        assertEquals("ERROR: Put --mode before the URL.\n" + usage, late.messages());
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

    /** §14.1: stdin ends statements at a semicolon ending a line; first failure stops with status 1. */
    @Test void scriptStopsAtTheFirstFailure() throws Exception {
        String topic = topic(), url = url(topic);
        // §14.1: stdin or stdout redirected means script mode, even with a terminal present.
        pty(topic, url, "pipe");
        var result = run("SELECT\n 'a;b' AS text;\nSELECT n FROM \"" + topic + "\";\n"
                + "SELECT missing FROM \"" + topic + "\";\nSELECT 999 AS never;\n", "--mode", "json", url);
        assertEquals(1, result.status());
        assertEquals("[{\"text\":\"a;b\"}]\n[{\"n\":7}]\n", result.out());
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

    /** §14.1: cache statements work as anywhere else; DROP prints its warning on stderr. */
    @Test void cacheStatementsAndWarnings() throws Exception {
        String topic = topic(), url = url(topic);
        var result = run("", "--mode", "json", url, "SYNC " + topic, "DROP TABLE \"" + topic + "\"");
        assertEquals(0, result.status(), result.messages());
        var row = JSON.readTree(result.out()).get(0);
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
        var tables = JSON.readTree(uncached.out()); assertEquals(2, tables.size());
        for (var table : tables) {
            boolean compacted = table.get("table_name").textValue().equals(other);
            assertEquals(compacted ? "compacted" : "append", table.get("mode").textValue());
            assertEquals(compacted ? 2 : 1, table.get("partitions").intValue());
            assertTrue(table.get("cached_rows").isNull()); assertTrue(table.get("cached_bytes").isNull());
        }
        var forced = run("", "--mode", "json", listed + "&topic." + other + ".mode=append", "SHOW TABLES " + other);
        assertEquals(0, forced.status(), forced.messages()); assertEquals("", forced.messages());
        assertEquals("append", JSON.readTree(forced.out()).get(0).get("mode").textValue());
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
            cases.forEach(test -> commands.add("SHOW TABLES " + test.getKey()));
            var show = run("", commands.toArray(String[]::new));
            assertEquals(0, show.status(), show.messages()); assertEquals("", show.messages());
            var results = show.out().lines().toList(); assertEquals(cases.size(), results.size());
            for (int i = 0; i < cases.size(); i++) {
                var names = new java.util.HashSet<String>();
                var rows = JSON.readTree(results.get(i)); rows.forEach(table -> names.add(table.get("table_name").textValue()));
                assertEquals(cases.get(i).getValue(), names, cases.get(i).getKey());
                assertEquals(names.size(), rows.size(), "patterns must not duplicate rows");
            }
        }
    }

    /** PLAN §8.7 / §14.1: lag is available in the shaded CLI, counts new offsets and supports patterns. */
    @Test void showLagThroughTheShadedCli() throws Exception {
        String topic = topic(), url = url(topic);
        var first = run("", "--mode", "json", url, "SYNC " + topic, "SHOW LAG " + topic);
        assertEquals(0, first.status(), first.messages()); assertEquals("", first.messages());
        var initial = JSON.readTree(first.out().lines().toList().get(1)).get(0);
        assertEquals(1, initial.get("cached_up_to").longValue()); assertEquals(0, initial.get("lag").longValue());
        TestStack.send(topic, 0, null, null, "{\"n\":8}".getBytes(StandardCharsets.UTF_8), null);
        var lag = run("", "--mode", "json", url, "SHOW LAG *" + topic.substring(0, topic.length()-1) + "? BY PARTITION", "SHOW LAG no-such-*");
        assertEquals(0, lag.status(), lag.messages()); assertEquals("", lag.messages());
        var row = JSON.readTree(lag.out().lines().toList().getFirst()).get(0);
        assertEquals(0, row.get("partition").intValue()); assertFalse(row.has("partitions"));
        assertEquals(1, row.get("cached_up_to").longValue()); assertEquals(2, row.get("kafka_end").longValue()); assertEquals(1, row.get("lag").longValue());
        assertEquals("[]", lag.out().lines().toList().get(1));
        var offline = run("", url + "&offline=true", "SHOW LAG");
        assertEquals(1, offline.status()); assertEquals("ERROR: SHOW LAG needs Kafka and cannot run offline.\n", offline.messages());
    }

    private Path command(String name, String body) throws Exception {
        Path folder = Files.createDirectories(dir.resolve(".kafcacheql/commands"));
        return Files.writeString(folder.resolve(name + ".sql"), body);
    }
    private Output userRun(String input, String... args) throws Exception { return runAtHome(dir, input, args); }

    /** PLAN §14.1: arguments are split "the same way when running and when completing with TAB";
     * a quote opens an argument only when wrapped, and an unclosed quote keeps the cursor in that argument. */
    @Test void userCommandCompletionUsesTheExecutionSplitter() throws Exception {
        String topic = topic(), url = url(topic);
        command("two", "SELECT ${1:string} AS text, n FROM ${2:table};\n");
        pty(topic, url, "commands-shared-split");
    }

    /** PLAN §14.1: "Arguments, and the command name before them, are split on whitespace
     * (Character.isWhitespace), the same way when running and when completing with TAB." */
    @Test void userCommandWhitespaceUsesOneRule() throws Exception {
        String topic = topic(), url = url(topic);
        command("two", "SELECT ${1:string} AS text, n FROM ${2:table};\n");
        for (String space : List.of(" ", "\t", "\u2003", "\u2009", "\u001c")) {
            var output = userRun("", "--mode", "json", url, "/two" + space + "'a" + space + "b'" + space + topic);
            assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
            var rows = JSON.readTree(output.out()); assertEquals(1, rows.size());
            assertEquals("a" + space + "b", rows.get(0).get("text").textValue()); assertEquals(7, rows.get(0).get("n").intValue());
        }
        var script = userRun("/two\u2003O\u2003" + topic + "\n", "--mode", "json", url);
        assertEquals(0, script.status(), script.messages()); assertEquals("", script.messages());
        assertEquals("[{\"text\":\"O\",\"n\":7}]\n", script.out());
        pty(topic, url, "commands-unicode-space");
    }

    /** PLAN §14.1: "Any other ${ in the file (unfinished, nested, or a default holding { or })
     * is a file error naming it, never left as text." */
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
        assertEquals("[{\"value\":\"a\"}]\n", literal.out());
        pty(topic, url, "commands-malformed-placeholder");
    }

    /** PLAN §14.1: "table (written as a quoted identifier, quoted as TAB completion quotes topic names)";
     * JDBC's quote character is doubled so the whole argument remains one identifier. */
    @Test void userCommandTableArgumentsDoubleIdentifierQuotes() throws Exception {
        String url = url(topic());
        command("quotecheck", "SELECT 1 AS ${1:table};\n");
        var output = userRun("", "--mode", "json", url, "/quotecheck a\"b");
        assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
        var rows = JSON.readTree(output.out()); assertEquals(1, rows.size()); assertEquals(1, rows.get(0).size());
        assertEquals(1, rows.get(0).get("a\"b").intValue());
    }

    /** PLAN §14.1: "a file with an error is listed with its error in place of a description,
     * and the others still show"; TAB leaves a file with an error out. */
    @Test void brokenUserCommandsStayInHelpButNotCompletion() throws Exception {
        String topic = topic(), url = url(topic);
        command("a", "-- One\nSELECT 1;\n");
        command("broken", "SELECT ${2:int};\n");
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-broken-list");
    }

    /** PLAN §14.1: "int (a whole number, checked)" and defaults are checked when the file is read.
     * The manager's clarification requires Long.parseLong and writing the parsed value. */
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
            assertEquals(value.getValue(), JSON.readTree(output.out()).get(0).get("value").textValue());
        }
        Path file = command("integer", "SELECT ${1:int=9223372036854775808};\n");
        var invalidDefault = userRun("", url, "/integer 1");
        assertEquals(1, invalidDefault.status()); assertEquals("", invalidDefault.out());
        assertTrue(invalidDefault.messages().contains(file.toString()), invalidDefault.messages());
    }

    /** PLAN §14.1: "Example commands are in the repository under examples/commands";
     * topic first, optional row limits, latest first; §8.4 distinguishes offset tail from timestamp ordering. */
    @Test void allUserCommandExamplesQueryRealRecords() throws Exception {
        String topic = TestStack.uniqueTopic("cli-examples");
        TestStack.createTopic(topic, 1, Map.of("cleanup.policy", "delete"));
        String key = "O'Brien space";
        long first = TestStack.recent(0), latest = TestStack.recent(20), damaged = TestStack.recent(10);
        TestStack.sendString(topic, key, "{\"n\":1}", first);
        TestStack.sendString(topic, "other", "{\"n\":2}", latest);
        TestStack.sendString(topic, key, "not json", damaged);
        String url = url(topic) + "&topic." + topic + ".key.format=string";
        for (String name : List.of("tail", "last", "findkey", "errors", "stats")) {
            command(name, Files.readString(Path.of("examples/commands/" + name + ".sql")));
        }
        var output = userRun("", "--mode", "json", url, "/tail " + topic + " 2", "/last " + topic + " 2",
                "/findkey " + topic + " '" + key.replace("'", "''") + "'", "/errors " + topic, "/stats " + topic);
        assertEquals(0, output.status(), output.messages());
        var results = output.out().lines().map(line -> {
            try { return JSON.readTree(line); }
            catch (java.io.IOException invalid) { throw new java.io.UncheckedIOException(invalid); }
        }).toList();
        assertEquals(5, results.size(), output.out());
        var tail = results.get(0); assertEquals(2, tail.size());
        assertEquals(2, tail.get(0).get("_offset").longValue()); assertEquals(1, tail.get(1).get("_offset").longValue());
        var last = results.get(1); assertEquals(2, last.size());
        assertEquals(1, last.get(0).get("_offset").longValue()); assertEquals(2, last.get(1).get("_offset").longValue());
        var found = results.get(2); assertEquals(2, found.size());
        assertEquals(2, found.get(0).get("_offset").longValue()); assertEquals(0, found.get(1).get("_offset").longValue());
        for (var row : found) assertEquals(key, row.get("_key").textValue());
        var errors = results.get(3); assertEquals(1, errors.size());
        var error = errors.get(0);
        assertEquals(0, error.get("_partition").intValue()); assertEquals(2, error.get("_offset").longValue());
        assertEquals(damaged, error.get("_timestamp").longValue());
        assertTrue(error.get("_decode_error").isTextual()); assertFalse(error.get("_decode_error").textValue().isBlank());
        var stats = results.get(4); assertEquals(1, stats.size());
        assertEquals(0, stats.get(0).get("_partition").intValue()); assertEquals(3, stats.get(0).get("records").longValue());
        assertEquals(0, stats.get(0).get("first_offset").longValue()); assertEquals(2, stats.get(0).get("last_offset").longValue());
    }

    /** §14.1: "All placeholders are filled in one pass over the text, inside string literals and comments too."
     * Typed table/string substitution quotes identifiers and doubles literal quotes; int is checked as a whole number.
     * "One wrapped in single or double quotes may hold spaces, with that quote doubled inside." */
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
            var rows = JSON.readTree(output.out()); assertEquals(1, rows.size());
            var row = rows.get(0);
            assertEquals(12, row.get("n").intValue()); assertEquals(12, row.get("supplied").intValue());
            assertEquals("12", row.get("inside").textValue());
        }
    }

    /** §14.1: "/tail ... stays a tail query ... one ordered by _timestamp gets no tail fetch." */
    @Test void userTailFetchesOnlyTheTail() throws Exception {
        String topic = topic(), url = url(topic);
        for (int i = 1; i < 10; i++) TestStack.send(topic, 0, null, null, JSON.writeValueAsBytes(Map.of("n", i)), null);
        for (String name : List.of("tail", "last")) command(name, Files.readString(Path.of("examples/commands/" + name + ".sql")));
        var tail = userRun("", "--mode", "json", url, "/tail " + topic + " 2", "SHOW TABLES");
        assertEquals(0, tail.status(), tail.messages()); assertEquals("", tail.messages());
        var lines = tail.out().lines().toList();
        var rows = JSON.readTree(lines.get(0)); assertEquals(2, rows.size());
        assertEquals(9, rows.get(0).get("_offset").longValue()); assertEquals(8, rows.get(1).get("_offset").longValue());
        assertEquals(2, JSON.readTree(lines.get(1)).get(0).get("cached_rows").longValue());
        var last = userRun("", "--mode", "json", url, "/last " + topic + " 2", "SHOW TABLES");
        assertEquals(0, last.status(), last.messages()); assertEquals("", last.messages());
        assertEquals(10, JSON.readTree(last.out().lines().toList().get(1)).get(0).get("cached_rows").longValue());
    }

    /** §14.1: "Too few or too many arguments (Expected 1 argument., Expected 1 to 3 arguments.),
     * or one that doesn't fit its type, is an error showing the usage, and nothing runs";
     * a table argument "already quoted ... is taken as the name inside". */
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
        assertTrue(JSON.readTree(cache.out()).get(0).get("cached_rows").isNull(), cache.out());
    }

    /** PLAN §14.1: "a ; ending the command (spaces around it allowed) is dropped";
     * "an argument that itself ends in ; is single-quoted"; commands work in sessions, stdin and arguments. */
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
            var lines = output.out().lines().toList(); assertEquals(invocations.size(), lines.size(), output.out());
            for (int i = 0; i < lines.size(); i++) {
                var rows = JSON.readTree(lines.get(i));
                if (i < 3) {
                    assertEquals(1, rows.size());
                    assertEquals(21, rows.get(0).get("records").intValue());
                    assertEquals(0, rows.get(0).get("first_offset").intValue());
                    assertEquals(20, rows.get(0).get("last_offset").intValue());
                } else if (i < 5) {
                    assertEquals(i == 3 ? 20 : 10, rows.size());
                    for (int n = 0; n < rows.size(); n++) assertEquals(20 - n, rows.get(n).get("_offset").intValue());
                } else assertEquals("[{\"text\":\"abc;\"}]", lines.get(i));
            }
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
     * the default is checked as an argument of its type when the file is read. */
    @Test void omittedUserCommandArgumentsUseDefaults() throws Exception {
        String topic = topic(), url = url(topic);
        command("default", "-- Defaults\nSELECT n, ${2:int=20} AS amount, ${2:int} AS repeated, "
                + "${3:string=O'Brien space} AS text FROM ${1:table=" + topic + "};\n");
        var output = userRun("", "--mode", "json", url, "/default");
        assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
        assertEquals("[{\"n\":7,\"amount\":20,\"repeated\":20,\"text\":\"O'Brien space\"}]\n", output.out());
        pty(topic, url, "commands-default-help");
    }

    /** §14.1: "A placeholder may give a default ... which makes its argument optional";
     * an explicit argument replaces the default. */
    @Test void suppliedUserCommandArgumentsOverrideDefaults() throws Exception {
        String topic = topic(), url = url(topic);
        command("default", "SELECT n, ${2:int=20} AS amount FROM ${1:table};\n");
        var output = userRun("", "--mode", "json", url, "/default " + topic + " 3");
        assertEquals(0, output.status(), output.messages()); assertEquals("", output.messages());
        assertEquals("[{\"n\":7,\"amount\":3}]\n", output.out());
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
     * starting with / is one. Its failure counts as a failed statement for the exit status." */
    @Test void userCommandsInArgumentsAndStdin() throws Exception {
        String url = url(topic());
        command("answer", "-- Answer\nSELECT ${1:int} AS answer;\n");
        command("many", "SELECT 1; SELECT 2;");
        for (boolean stdin : List.of(false, true)) {
            var good = stdin ? userRun("/answer 42\nSELECT 7 AS next;\n", "--mode", "json", url)
                    : userRun("", "--mode", "json", url, "/answer 42", "SELECT 7 AS next");
            assertEquals(0, good.status(), good.messages()); assertEquals("", good.messages());
            assertEquals("[{\"answer\":42}]\n[{\"next\":7}]\n", good.out());
            for (String bad : List.of("/answer bad", "/missing", "/many")) {
                var failure = stdin ? userRun(bad + "\nSELECT 999 AS never;\n", url)
                        : userRun("", url, bad, "SELECT 999 AS never");
                assertEquals(1, failure.status()); assertEquals("", failure.out());
                assertTrue(failure.messages().startsWith("ERROR: "), failure.messages());
            }
        }
    }

    /** PLAN §14.1: "A command line is checked at once against one pattern";
     * "/, / x, //x or /STATS ... is an error at once ... and to type help, never a statement left waiting for ;". */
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
     * "an unknown /name is an error ending Type help for the list. in a session." */
    @Test void userCommandsInSession() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-session");
    }

    /** §14.1: "help ends with the user commands, one line each (name and description)";
     * "help <name> or help /<name> prints the usage line, a blank line, then the file as written". */
    @Test void userCommandHelpInSession() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        Files.writeString(dir.resolve(".kafcacheql/commands/UPPER.sql"), "SELECT 1");
        Files.writeString(dir.resolve(".kafcacheql/commands/ignored.txt"), "SELECT 1");
        pty(topic, url, "commands-help");
    }

    /** §14.1: "TAB after a lone / lists the command names with each description beside it". */
    @Test void userCommandNamesAndDescriptionsComplete() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        command("count", "-- Count records\nSELECT count(*) FROM ${1:table};\n");
        pty(topic, url, "commands-slash-tab");
    }

    /** §14.1: "after help it completes command names too". */
    @Test void userCommandHelpNamesComplete() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-help-tab");
    }

    /** §14.1: "at a table argument topic names"; a table argument "already quoted, as TAB inserts it,
     * is taken as the name inside", including a quoted prefix during completion. */
    @Test void userCommandTableArgumentsComplete() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${2:table} LIMIT ${1:int};\n");
        pty(topic, url, "commands-table-tab");
    }

    /** PLAN §14.1: "a ; ending the command ... is dropped" and arguments split
     * "the same way when running and when completing with TAB"; at a table argument TAB offers topics. */
    @Test void userCommandCompletionAfterTerminator() throws Exception {
        String topic = topic(), url = url(topic);
        command("stats", "SELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-tab-after-terminator");
    }

    /** PLAN §14.1: commands "end at the end of [their] line" and work in "the session and in standard input";
     * each pasted physical line follows stdin's statement and command boundaries. */
    @Test void pastedPhysicalLinesUseTheScriptRules() throws Exception {
        String topic = topic(), url = url(topic);
        for (String name : List.of("stats", "tail")) command(name, Files.readString(Path.of("examples/commands/" + name + ".sql")));
        command("echo", "SELECT ${1:string} AS value;\n");
        pty(topic, url, "commands-paste-lines");
    }

    /** PLAN §14.1: "Ctrl-C cancels the running statement ... not the session";
     * cancellation covers the handoff after accepting a command or SQL, including command loading. */
    @Test void cancelImmediatelyAfterAcceptingALine() throws Exception {
        String topic = topic(), url = url(topic);
        command("slow", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) "
                + "SELECT sum(n) AS total FROM t;\n");
        pty(topic, url, "commands-immediate-cancel");
    }

    /** §14.1: "The file is read each time ... a new or changed file works at once, without a restart." */
    @Test void userCommandFilesReloadInSession() throws Exception {
        String topic = topic(), url = url(topic);
        command("read", "-- Read records\nSELECT n FROM ${1:table};\n");
        pty(topic, url, "commands-reload");
    }

    /** §14.1: real terminal, prompt/quit/exit/EOF, errors continue, Ctrl-C cancels, in-memory history. */
    @Test void interactiveSessionThroughARealPty() throws Exception {
        String topic = topic(), url = url(topic) + "&topics.include=" + topic + ".*|shop-" + topic;
        TestStack.createTopic("shop-" + topic, 1, Map.of());
        TestStack.createTopic(topic + "-north-a", 1, Map.of());
        TestStack.createTopic(topic + "-north-b", 1, Map.of());
        TestStack.createTopic(topic + "-south", 1, Map.of());
        pty(topic, url, "printing");
        pty(topic, url);
    }

    private void pty(String topic, String url, String... mode) throws Exception {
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
