package io.github.ifnesi.kafcacheql.cli;

import io.github.ifnesi.kafcacheql.cli.Results.Mode;
import io.github.ifnesi.kafcacheql.config.DriverConfig;
import io.github.ifnesi.kafcacheql.config.DriverProperty;
import io.github.ifnesi.kafcacheql.driver.KafCacheQLDriver;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.IOError;
import java.io.InterruptedIOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.SQLWarning;
import java.util.ArrayDeque;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.UserInterruptException;
import org.jline.reader.impl.LineReaderImpl;
import org.jline.terminal.Attributes;
import org.jline.terminal.Attributes.ControlChar;
import org.jline.terminal.Attributes.LocalFlag;
import org.jline.terminal.Terminal;
import org.jline.terminal.Terminal.Signal;
import org.jline.terminal.TerminalBuilder;
import org.jline.terminal.impl.DeferredTerminal;
import org.jline.terminal.spi.SystemStream;
import org.jline.terminal.spi.TerminalProvider;
import org.jline.utils.NonBlockingReader;
import org.slf4j.helpers.NOP_FallbackServiceProvider;

/** A plain JDBC client. Loading the driver as a library never loads this entry point. */
public final class Main {
    private static final String USAGE = "Usage: java -jar kafcacheql-jdbc.jar [--mode table|line|json] <jdbc-url | settings-file> [statement ...]\n"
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
              follow [<seconds>] <statement> Print new rows until Ctrl-C (pause >=0.1s; default 1s)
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
            if (closed || cancelled) return;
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

    /** Prepend captured input at the terminal-reader boundary, where JLine reads paste bodies too.
     * A macro is a key binding queue, not a faithful terminal input stream. */
    private static final class ReplayReader extends NonBlockingReader {
        private final NonBlockingReader terminal;
        private final ArrayDeque<StringReader> prefixes = new ArrayDeque<>();

        ReplayReader(NonBlockingReader terminal) { this.terminal = terminal; }

        void prepend(String text) {
            if (!text.isEmpty()) prefixes.addFirst(new StringReader(text));
        }

        @Override protected int read(long timeout, boolean peek) throws IOException {
            while (!prefixes.isEmpty()) {
                var prefix = prefixes.getFirst();
                if (peek) prefix.mark(1);
                int character = prefix.read();
                if (character >= 0) {
                    if (peek) prefix.reset();
                    return character;
                }
                prefixes.removeFirst();
            }
            return peek ? terminal.peek(timeout) : terminal.read(timeout);
        }

        @Override public int readBuffered(char[] chars, int offset, int length, long timeout) throws IOException {
            if (length == 0) return 0;
            while (!prefixes.isEmpty()) {
                int count = prefixes.getFirst().read(chars, offset, length);
                if (count >= 0) return count;
                prefixes.removeFirst();
            }
            return terminal.readBuffered(chars, offset, length, timeout);
        }
    }

    /** JLine's own forwarding terminal keeps every operation on the native terminal except reads. */
    private static final class InputTerminal extends DeferredTerminal {
        private final ReplayReader reader;
        private final Attributes executing;
        private final BooleanSupplier accepted;

        InputTerminal(Terminal terminal, Attributes executing, BooleanSupplier accepted) {
            reader = new ReplayReader(terminal.reader());
            this.executing = executing;
            this.accepted = accepted;
            complete(terminal);
        }

        @Override public NonBlockingReader reader() { return reader; }

        @Override public void setAttributes(Attributes attributes) {
            // JLine cleans up after callback-finish. Once accepted, execution owns the terminal;
            // until then JLine must retain the original VINTR for editing and completion menus.
            super.setAttributes(accepted.getAsBoolean() ? executing : attributes);
        }
    }

    /** Read JLine's pushback and terminal queue while execution owns the accepted line. */
    private static final class ExecutionInput implements AutoCloseable {
        private final LineReaderImpl reader;
        private final ReplayReader replay;
        private final Running active;
        private final StringBuilder ahead = new StringBuilder();
        private final Thread listener;
        private volatile boolean stopping;
        private IOException failure;

        ExecutionInput(LineReader reader, ReplayReader replay, Running active) {
            this.reader = (LineReaderImpl) reader;
            this.replay = replay;
            this.active = active;
            listener = Thread.startVirtualThread(this::listen);
        }

        private void listen() {
            try {
                while (!stopping) {
                    int character = reader.readCharacter(); // Public JLine API; waits for input, no polling here.
                    if (character < 0) return;
                    if (character == 3) active.cancel();
                    else ahead.appendCodePoint(character);
                }
            } catch (EndOfFileException end) {
                // The terminal retains EOF for the next readLine.
            } catch (IOError error) {
                if (!stopping || !(error.getCause() instanceof InterruptedIOException)) {
                    failure = new IOException("Reading terminal input failed.", error);
                    cancel();
                }
            } catch (SQLException error) {
                failure = new IOException("Cancelling the statement failed.", error);
            }
        }

        private void cancel() {
            try { active.cancel(); }
            catch (SQLException error) { failure.addSuppressed(error); }
        }

        @Override public void close() throws IOException {
            stopping = true;
            active.close(); // A late signal must not interrupt the join or the next prompt.
            listener.interrupt();
            try { listener.join(); }
            catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while returning terminal input to JLine.");
            }
            replay.prepend(ahead.toString());
            if (failure != null) throw failure;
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
        int endpoint = 0;
        Mode mode = Mode.TABLE;
        if (args.length > 0 && args[0].equals("--mode")) {
            try { mode = Mode.parse(args.length > 1 ? args[1] : ""); }
            catch (IllegalArgumentException invalid) { return usageError(invalid.getMessage()); }
            endpoint = 2;
        }
        if (args.length > endpoint && args[endpoint].startsWith("--")) {
            return usageError("Unknown option: " + args[endpoint] + ".");
        }
        if (args.length <= endpoint) {
            System.err.println(USAGE);
            return 1;
        }
        if (args[endpoint].startsWith("jdbc:") && !args[endpoint].startsWith("jdbc:kafcacheql:")) {
            System.err.println("ERROR: Not a KafCacheQL URL: it must start with jdbc:kafcacheql:");
            return 1;
        }
        for (int i = endpoint + 1; i < args.length; i++) {
            if (args[i].equals("--mode")) return usageError("Put --mode before the URL or settings file.");
        }
        var cli = new Main(mode);
        try {
            String jdbcUrl = args[endpoint];
            var properties = new Properties();
            if (!jdbcUrl.startsWith("jdbc:")) {
                String key = DriverProperty.CONFIG_FILE.key();
                Path file = DriverConfig.path(key, jdbcUrl);
                if (!Files.isRegularFile(file)) {
                    return usageError("Expected a JDBC URL (jdbc:...) or an existing regular settings file.");
                }
                properties.setProperty(key, file.toString());
                jdbcUrl = "jdbc:kafcacheql://";
            }
            try (var connection = DriverManager.getConnection(jdbcUrl, properties)) {
                warnings(connection.getWarnings()); connection.clearWarnings();
                if (args.length > endpoint + 1) {
                    for (int i = endpoint + 1; i < args.length; i++) {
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
            }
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
        Follow follow = null;
        try {
            follow = Follow.parse(sql, false);
            String source = follow == null ? sql : follow.statement();
            var following = follow == null ? null : new Results.Following();
            Set<String> seenWarnings = follow == null ? null : new HashSet<>();
            do {
                active.check();
                String query = Commands.starts(source) ? commands.fill(connection, source) : source;
                boolean limited = follow != null && Follow.query(query);
                active.check();
                try (Statement statement = connection.createStatement()) {
                    active.attach(statement);
                    try {
                        if (statement.execute(query)) {
                            try (var rows = statement.getResultSet()) {
                                results.print(rows, mode, session, () -> active.cancelled, following);
                                if (following != null) warnings(following.warning(limited), seenWarnings);
                            }
                        }
                    } finally {
                        active.detach();
                        warnings(statement.getWarnings(), seenWarnings); statement.clearWarnings();
                        warnings(connection.getWarnings(), seenWarnings); connection.clearWarnings();
                    }
                }
                active.check();
                if (follow == null) return true;
                Thread.sleep(follow.pause()); // Thread interruption wakes the wait without polling.
            } while (true);
        } catch (SQLException | IOException | InterruptedException error) {
            if (follow != null && (active.cancelled || error instanceof InterruptedException)) return true;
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
        if (!Follow.starts(sql.isEmpty() ? line : sql)) active.check();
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
            var follow = Follow.parse(line, false);
            if (Commands.starts(follow == null ? line : follow.statement())) return execute(connection, line, active) || session;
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
            // JLine restores these attributes after readLine. Keep input raw until Terminal.close
            // restores the original attributes, so typed-ahead Ctrl-C remains readable rather than
            // flushing other input in the kernel's cooked-mode signal handling.
            terminal.enterRawMode();
            var editing = terminal.getAttributes();
            var executing = new Attributes(editing);
            // Leave job control with the terminal, but receive Ctrl-C as input so it cannot flush
            // typed-ahead text or get stranded in JLine's queue. VSUSP retains the terminal's setting.
            executing.setLocalFlag(LocalFlag.ISIG, true);
            executing.setLocalFlag(LocalFlag.NOFLSH, true);
            executing.setControlChar(ControlChar.VINTR, 0);
            var inputTerminal = new InputTerminal(terminal, executing, () -> running != null);
            LineReader reader = LineReaderBuilder.builder().terminal(inputTerminal)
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
                terminal.setAttributes(executing);
                return true;
            });
            while (true) {
                try {
                    String buffer = reader.readLine(sql.isEmpty() ? "kafcacheql> " : "       ...> ");
                    try (var input = new ExecutionInput(reader, inputTerminal.reader, running)) {
                        var lines = buffer.lines().iterator();
                        while (lines.hasNext()) {
                            if (!line(connection, sql, lines.next(), running)) return;
                            if (running.cancelled) { sql.setLength(0); break; }
                        }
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
                    terminal.setAttributes(editing);
                    if (running != null) running.close();
                    running = null;
                }
            }
        }
    }

    private static void warnings(SQLWarning warning) {
        warnings(warning, null);
    }

    private static void warnings(SQLWarning warning, Set<String> seen) {
        for (; warning != null; warning = warning.getNextWarning()) {
            if (seen == null || seen.add(warning.getMessage())) System.err.println("WARN: " + warning.getMessage());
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
