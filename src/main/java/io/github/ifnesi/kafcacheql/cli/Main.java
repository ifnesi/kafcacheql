package io.github.ifnesi.kafcacheql.cli;

import io.github.ifnesi.kafcacheql.cli.Results.Mode;
import io.github.ifnesi.kafcacheql.driver.KafCacheQLDriver;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.SQLWarning;
import java.util.EnumMap;
import java.util.List;
import java.util.regex.Pattern;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.UserInterruptException;
import org.jline.terminal.Attributes.LocalFlag;
import org.jline.terminal.Terminal;
import org.jline.terminal.Terminal.Signal;
import org.jline.terminal.TerminalBuilder;
import org.jline.terminal.spi.SystemStream;
import org.jline.terminal.spi.TerminalProvider;
import org.slf4j.helpers.NOP_FallbackServiceProvider;

/** A plain JDBC client. Loading the driver as a library never loads this entry point. */
public final class Main {
    private static final String USAGE = "Usage: java -jar kafcacheql-jdbc.jar [--mode table|line|json] <jdbc-url> [statement ...]\n"
            + "       java -jar kafcacheql-jdbc.jar --version";
    private static final Pattern SESSION_COMMAND = Pattern.compile("(?i)(help|mode)(?:\\p{javaWhitespace}+(.+))?");
    private static final String HELP = """
            Statements end with ';' at the end of a line. Quote names that contain '-' or '.'.

              SELECT ... ;                   Query topics as tables; fetches what the query needs first
              SHOW TABLES [<pattern>, ...];  Topics, with cached rows and bytes
              SHOW LAG [<pattern>, ...];     Cached offsets behind Kafka
              DESCRIBE "<table>";            A table's columns and types
              SYNC [<pattern>, ...];         Fetch everything new: cached topics, or names with * and ?
              DROP TABLE "<table>";          Remove a topic from the local cache; Kafka is unchanged

              help [<name>]                  This list, or a user command's usage and SQL
              /<name> [args]                 Run ~/.kafcacheql/commands/<name>.sql (no ';' needed)
              mode [table|line|json]         Show or change how results print
              quit, exit                     Leave (or Ctrl-D)
              Ctrl-C                         Cancel the running statement
              TAB                            Complete keywords, topics, modes and user commands
              Up and down arrows             Earlier statements
              Ctrl-R                         Search earlier statements
              Ctrl-A, Ctrl-E                 Start, end of the line

            User commands: ${n:int|table|string}, optional ${n:type=value}; quote arguments with spaces.
            Docs: https://github.com/ifnesi/kafcacheql/blob/main/docs/cli.md
            """;
    private static final class Running implements AutoCloseable {
        private final Thread owner = Thread.currentThread();
        private Statement statement;
        private boolean closed;
        private volatile boolean cancelled;

        synchronized void cancel() throws SQLException {
            if (closed) return;
            cancelled = true;
            // Interruption bridges preparation and Statement.execute's own cancellation registration.
            owner.interrupt();
            if (statement != null) statement.cancel();
        }

        void check() throws SQLException {
            if (cancelled || owner.isInterrupted()) {
                cancelled = true;
                throw stopped(null);
            }
        }

        synchronized void attach(Statement statement) throws SQLException {
            check();
            this.statement = statement;
        }

        synchronized void detach() {
            statement = null;
            Thread.interrupted(); // Cleanup must run without the cancelled operation's interrupt flag.
        }

        static SQLException stopped(Exception cause) { return new SQLException("Query cancelled.", "57014", cause); }

        @Override public synchronized void close() {
            closed = true; // A signal that already captured this object must not interrupt the next read.
            statement = null;
            Thread.interrupted();
        }
    }

    /** Keep native bindings stable while JLine switches its Java handlers during readLine. */
    private static final class TerminalSignals implements AutoCloseable {
        private final TerminalProvider provider;
        private final EnumMap<Signal, Object> previous = new EnumMap<>(Signal.class);

        TerminalSignals(Terminal terminal, Runnable interrupt) throws IOException {
            provider = TerminalProvider.load("jni");
            // These are the signals LineReader handles. Other signals retain their native defaults.
            for (Signal signal : List.of(Signal.INT, Signal.WINCH, Signal.CONT)) {
                Object handler = provider.registerSignal(signal.name(),
                        signal == Signal.INT ? interrupt : () -> terminal.raise(signal));
                if (handler != null) previous.put(signal, handler);
            }
        }

        @Override public void close() {
            previous.forEach((signal, handler) -> provider.unregisterSignal(signal.name(), handler));
        }
    }

    private volatile Running running;
    private boolean failed;
    private boolean session;
    private Mode mode;
    private final Results results = new Results();
    private final Commands commands = new Commands();

    private Main(Mode mode) { this.mode = mode; }

    public static void main(String[] args) {
        // Explicit SPI selection, only in this executable: library users keep their host's provider.
        System.setProperty("slf4j.provider", NOP_FallbackServiceProvider.class.getName());
        System.setProperty("slf4j.internal.verbosity", "ERROR");
        System.exit(run(args));
    }

    private static int run(String[] args) {
        if (java.util.Arrays.asList(args).contains("--version")) {
            if (args.length != 1) return usageError("--version takes no other arguments.");
            System.out.println("KafCacheQL " + KafCacheQLDriver.VERSION);
            return 0;
        }
        int url = 0;
        Mode mode = Mode.TABLE;
        if (args.length > 0 && args[0].equals("--mode")) {
            try { mode = Mode.parse(args.length > 1 ? args[1] : ""); }
            catch (IllegalArgumentException invalid) { return usageError(invalid.getMessage()); }
            url = 2;
        }
        if (args.length > url && args[url].startsWith("--")) {
            return usageError("Unknown option: " + args[url] + ".");
        }
        if (args.length <= url) {
            System.err.println(USAGE);
            return 1;
        }
        if (!args[url].startsWith("jdbc:kafcacheql:")) {
            System.err.println("ERROR: Not a KafCacheQL URL: it must start with jdbc:kafcacheql:");
            return 1;
        }
        for (int i = url + 1; i < args.length; i++) {
            if (args[i].equals("--mode")) return usageError("Put --mode before the URL.");
        }
        var cli = new Main(mode);
        try (var connection = DriverManager.getConnection(args[url])) {
            warnings(connection.getWarnings()); connection.clearWarnings();
            if (args.length > url + 1) {
                for (int i = url + 1; i < args.length; i++) {
                    try (var active = new Running()) {
                        if (!cli.execute(connection, args[i], active)) break;
                    }
                }
            } else if (interactive()) {
                cli.interactive(connection);
            } else {
                cli.script(connection);
            }
            return cli.failed ? 1 : 0;
        } catch (SQLException | IOException error) {
            cli.error(error);
            return 1;
        }
    }

    private static int usageError(String message) {
        System.err.println("ERROR: " + message);
        System.err.println(USAGE);
        return 1;
    }

    private boolean execute(Connection connection, String sql, Running active) {
        try {
            active.check();
            if (Commands.starts(sql)) sql = commands.fill(connection, sql);
            active.check();
            try (Statement statement = connection.createStatement()) {
                active.attach(statement);
                try {
                    if (statement.execute(sql)) {
                        try (var rows = statement.getResultSet()) { results.print(rows, mode, session, () -> active.cancelled); }
                    }
                } finally {
                    active.detach();
                    warnings(statement.getWarnings()); statement.clearWarnings();
                    warnings(connection.getWarnings()); connection.clearWarnings();
                }
            }
            active.check();
            return true;
        } catch (SQLException | IOException error) {
            failed = true;
            error(active.cancelled ? Running.stopped(error) : error);
            return false;
        }
    }

    private void script(Connection connection) throws IOException {
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        var sql = new StringBuilder();
        for (String line; (line = input.readLine()) != null;) {
            try (var active = new Running()) {
                if (!line(connection, sql, line, active)) return;
            } catch (SQLException error) {
                failed = true;
                error(error);
                return;
            }
        }
        if (!sql.toString().isBlank()) throw new IOException("Unterminated statement: expected ';' at the end of a line.");
    }

    /** One physical-line handler for stdin and every line in an accepted JLine buffer. */
    private boolean line(Connection connection, StringBuilder sql, String line, Running active) throws SQLException {
        active.check();
        if (sql.isEmpty()) {
            if (line.isBlank()) return true;
            if (session) {
                String text = line.substring(0, Commands.end(line)).strip();
                if (text.equalsIgnoreCase("quit") || text.equalsIgnoreCase("exit")) return false;
                var command = SESSION_COMMAND.matcher(text);
                if (command.matches()) {
                    String argument = command.group(2);
                    if (command.group(1).equalsIgnoreCase("help")) help(connection, argument);
                    else {
                        try {
                            if (argument != null) mode = Mode.parse(argument.strip());
                            System.out.println("Mode: " + mode);
                        } catch (IllegalArgumentException invalid) {
                            failed = true;
                            error(invalid);
                        }
                    }
                    return true;
                }
            }
            if (Commands.starts(line)) return execute(connection, line, active) || session;
        }
        sql.append(line).append('\n');
        if (Commands.end(line) < line.length()) {
            String statement = sql.toString();
            sql.setLength(0);
            return execute(connection, statement, active) || session;
        }
        return true;
    }

    private void help(Connection connection, String name) throws SQLException {
        if (name != null) {
            name = name.strip();
            var user = commands.read(name.startsWith("/") ? name.substring(1) : name);
            System.out.println(user.usage());
            System.out.println();
            System.out.print(user.body());
            return;
        }
        banner(connection);
        System.out.println();
        System.out.print(HELP);
        var users = commands.list();
        if (!users.isEmpty()) {
            System.out.println("\nUser commands (~/.kafcacheql/commands):");
            int width = users.stream().mapToInt(user -> user.name().length() + 1).max().orElseThrow();
            for (var user : users) System.out.printf("  %-" + width + "s  %s%n", "/" + user.name(), user.description());
        }
    }

    private static boolean interactive() throws IOException {
        TerminalProvider provider = TerminalProvider.load("jni");
        return provider.isSystemStream(SystemStream.Input) && provider.isSystemStream(SystemStream.Output);
    }

    private static void banner(Connection connection) throws SQLException {
        var info = connection.getClientInfo();
        String connected = Boolean.parseBoolean(info.getProperty("offline")) ? "offline (cache only)"
                : "connected to " + info.getProperty("bootstrap.servers");
        Path cache = Path.of(info.getProperty("cache.path")), home = Path.of(System.getProperty("user.home"));
        String shown = cache.startsWith(home) ? "~" + cache.toString().substring(home.toString().length()) : cache.toString();
        System.out.println("KafCacheQL " + connection.getMetaData().getDriverVersion() + ", " + connected);
        System.out.println("Cache: " + shown);
        System.out.println("Type help for commands, quit to leave.");
    }

    private void interrupt(Terminal terminal) {
        Running active = running;
        if (active == null) terminal.raise(Signal.INT); // JLine owns Ctrl-C while editing.
        else {
            try { active.cancel(); }
            catch (SQLException error) { error(error); }
        }
    }

    @SuppressWarnings("try") // Signal bindings have the same lifetime as the terminal.
    private void interactive(Connection connection) throws IOException, SQLException {
        session = true;
        banner(connection);
        var sql = new StringBuilder();
        try (var completions = new Completions(connection, sql::toString, commands);
             Terminal terminal = TerminalBuilder.builder().system(true).provider("jni").dumb(false).nativeSignals(false).build();
             var signals = new TerminalSignals(terminal, () -> interrupt(terminal))) {
            LineReader reader = LineReaderBuilder.builder().terminal(terminal)
                    .parser(completions).completer(completions)
                    .option(LineReader.Option.CASE_INSENSITIVE, true)
                    .option(LineReader.Option.AUTO_LIST, true)
                    .option(LineReader.Option.LIST_AMBIGUOUS, true)
                    .option(LineReader.Option.AUTO_MENU, false)
                    .option(LineReader.Option.DISABLE_EVENT_EXPANSION, true)
                    .build(); // No HISTORY_FILE: DefaultHistory stays in memory.
            // JLine invokes this after accepting input, before echoing its final newline or returning it.
            reader.getWidgets().put(LineReader.CALLBACK_FINISH, () -> {
                running = new Running();
                // Raw editing disables ISIG. Enable it before the acceptance echo, so Ctrl-C
                // is a signal throughout JLine's cleanup and the handoff to execution.
                var attributes = terminal.getAttributes();
                attributes.setLocalFlag(LocalFlag.ISIG, true);
                terminal.setAttributes(attributes);
                return true;
            });
            while (true) {
                try {
                    String buffer = reader.readLine(sql.isEmpty() ? "kafcacheql> " : "       ...> ");
                    var lines = buffer.lines().iterator();
                    while (lines.hasNext()) {
                        if (!line(connection, sql, lines.next(), running)) return;
                        if (running.cancelled) { sql.setLength(0); break; }
                    }
                } catch (UserInterruptException interrupt) {
                    if (running != null) {
                        failed = true;
                        error(Running.stopped(interrupt));
                    }
                    sql.setLength(0);
                } catch (SQLException error) {
                    failed = true;
                    error(running != null && running.cancelled ? Running.stopped(error) : error);
                    sql.setLength(0);
                } catch (EndOfFileException end) {
                    return;
                } finally {
                    if (running != null) running.close();
                    running = null;
                }
            }
        }
    }

    private static void warnings(SQLWarning warning) {
        for (; warning != null; warning = warning.getNextWarning()) {
            System.err.println("WARN: " + warning.getMessage());
        }
    }

    private void error(Exception error) {
        String message = error.getMessage();
        if (session && error instanceof SQLException sql && "42000".equals(sql.getSQLState())
                && message != null && (message.startsWith("Unknown statement \"") || message.startsWith("Unknown user command \""))) {
            message += " Type help for the list.";
        }
        System.err.println("ERROR: " + message);
    }
}
