package io.github.ifnesi.kafcacheql.cli;

import com.google.common.base.Ascii;
import io.github.ifnesi.kafcacheql.cli.Results.Mode;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.CompletingParsedLine;
import org.jline.reader.LineReader;
import org.jline.reader.ParsedLine;
import org.jline.reader.SyntaxError;
import org.jline.reader.impl.DefaultParser;

/** Supplies context-specific candidates; JLine does all matching and insertion. */
final class Completions extends DefaultParser implements Completer, AutoCloseable {
    private static final List<Candidate> STARTERS = List.of("SELECT", "WITH", "SHOW TABLES", "SHOW LAG", "DESCRIBE",
            "SYNC", "DROP TABLE", "help", "quit", "exit", "mode", "follow").stream().map(Candidate::new).toList();
    private static final List<Candidate> FOLLOW_STARTERS = List.of("SELECT", "WITH").stream().map(Candidate::new).toList();
    private static final List<Candidate> WORDS = List.of("SELECT", "FROM", "WHERE", "ORDER BY", "GROUP BY",
            "LIMIT", "HAVING", "JOIN", "LEFT JOIN", "ON", "AS", "AND", "OR", "WITH", "UNION ALL",
            "SHOW TABLES", "SHOW LAG", "DESCRIBE", "SYNC", "DROP TABLE", "help", "quit", "exit", "mode")
            .stream().map(Candidate::new).toList();
    private static final List<Candidate> MODES = Arrays.stream(Mode.values()).map(Mode::toString).map(Candidate::new).toList();
    private static final Map<String, List<Candidate>> NEXT_WORD = Map.of(
            "SHOW", List.of(new Candidate("TABLES"), new Candidate("LAG")), "DROP", List.of(new Candidate("TABLE")), "MODE", MODES);
    private static final Set<String> BEFORE_TOPIC = Set.of("DESCRIBE", "FROM", "JOIN", "SYNC");
    private final Connection connection;
    private final Identifiers identifiers;
    private final Supplier<String> statementPrefix;
    private final Commands commands;
    private final ScheduledExecutorService refresh = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon(true).name("kafcacheql-completions").factory());
    private record Topics(Map<String, String> quoted, List<Candidate> candidates) {}
    private volatile Topics topics = new Topics(Map.of(), List.of());

    Completions(Connection connection, Supplier<String> statementPrefix, Commands commands) throws SQLException {
        this.connection = connection;
        identifiers = new Identifiers(connection);
        this.statementPrefix = statementPrefix;
        this.commands = commands;
        escapeChars(new char[0]);
        refresh();
        // Test-only clock interval, not a connection setting. Normal sessions refresh at most once a minute.
        long interval = Long.getLong("kafcacheql.test.completion.refresh.ms", 60_000L);
        refresh.scheduleWithFixedDelay(this::refresh, interval, interval, TimeUnit.MILLISECONDS);
    }

    private void refresh() {
        try {
            var metadata = connection.getMetaData();
            var names = new HashMap<String, String>();
            try (var rows = metadata.getTables(null, null, null, new String[]{"TABLE"})) {
                while (rows.next()) {
                    String name = rows.getString("TABLE_NAME");
                    if (!name.startsWith("$")) names.put(name, identifiers.quote(name));
                }
            }
            topics = new Topics(Map.copyOf(names), names.keySet().stream().map(Candidate::new).toList());
        } catch (SQLException unavailable) {
            // Completion is disposable: retain the last successful list, without terminal output.
        }
    }

    @Override public void complete(LineReader reader, ParsedLine line, List<Candidate> candidates) {
        var parsed = (CompletionLine) line;
        if (parsed.userCommands != null) {
            candidates.addAll(parsed.userCommands);
            return;
        }
        if (parsed.firstWord) {
            candidates.addAll(STARTERS);
        } else if (parsed.nextWords != null) {
            candidates.addAll(parsed.nextWords);
        } else {
            if (parsed.showLag) candidates.add(new Candidate("BY PARTITION"));
            else if (!parsed.topicNames && !parsed.userTable) candidates.addAll(WORDS);
            candidates.addAll(parsed.names.candidates());
        }
    }

    @Override public boolean isDelimiterChar(CharSequence buffer, int pos) {
        return buffer.charAt(pos) == ',' && !Commands.starts(buffer) || super.isDelimiterChar(buffer, pos);
    }

    @Override public ParsedLine parse(String line, int cursor, ParseContext context) {
        String prefix = statementPrefix.get();
        String current = line;
        int position = cursor;
        boolean following = false;
        if (context == ParseContext.COMPLETE) {
            try {
                var follow = Follow.parse(prefix + line, true);
                if (follow != null && prefix.length() + cursor >= follow.start()) {
                    following = true;
                    if (follow.start() > prefix.length()) {
                        int skip = follow.start() - prefix.length();
                        current = line.substring(skip);
                        position -= skip;
                        prefix = "";
                    } else prefix = prefix.substring(follow.start());
                }
            } catch (SQLException invalid) {
                var parsed = (CompletingParsedLine) super.parse(line, cursor, context);
                return new CompletionLine(parsed, parsed, topics, false, false, line, cursor);
            }
        }
        var parsed = context == ParseContext.COMPLETE && prefix.isEmpty()
                && Commands.starts(current)
                ? commandLine(current, position) : (CompletingParsedLine) super.parse(current, position, context);
        var statement = prefix.isEmpty() ? parsed : super.parse(prefix + current, prefix.length() + position, context);
        // Accept-line also parses: command-file access here belongs only to completion.
        return new CompletionLine(parsed, statement, topics, context == ParseContext.COMPLETE && prefix.isEmpty(), following, line, cursor);
    }

    private List<Candidate> userCommands(boolean slash) throws SQLException {
        return commands.list().stream().filter(Commands.Listing::valid).map(command -> new Candidate(
                (slash ? "/" : "") + command.name(), (slash ? "/" : "") + command.name(),
                null, command.description(), null, null, true)).toList();
    }

    private CompletingParsedLine commandLine(String line, int cursor) {
        try {
            var split = Commands.split(line, true);
            var arguments = split.values();
            int position = Math.min(cursor, split.end());
            String suffix = cursor > split.end() ? line.substring(split.end()) : "";
            var words = arguments.stream().map(Commands.Argument::value).collect(Collectors.toCollection(ArrayList::new));
            int word = 0;
            while (word < arguments.size() && arguments.get(word).end() < position) word++;
            if (word == arguments.size() || position < arguments.get(word).start()) {
                words.add(word, "");
                return new CommandLine(line, words, word, 0, cursor, cursor - position, suffix.length(), suffix);
            }
            var argument = arguments.get(word);
            int rawCursor = cursor - argument.start();
            int wordCursor = argument.value().length();
            if (position < argument.end()) {
                var before = Commands.split(line.substring(argument.start(), position), true).values();
                wordCursor = before.isEmpty() ? 0 : before.getFirst().value().length();
            }
            return new CommandLine(line, words, word, wordCursor, cursor, rawCursor,
                    argument.end() - argument.start() + suffix.length(), suffix);
        } catch (SQLException invalid) {
            throw new SyntaxError(0, cursor, invalid.getMessage());
        }
    }

    private final class CommandLine extends ArgumentList {
        private final String suffix;

        CommandLine(String line, List<String> words, int word, int wordCursor, int cursor,
                    int rawCursor, int rawLength, String suffix) {
            super(line, words, word, wordCursor, cursor, null, rawCursor, rawLength);
            this.suffix = suffix;
        }
    }

    private final class CompletionLine extends ArgumentList {
        private final CompletingParsedLine parsed;
        private final Topics names;
        private final boolean firstWord;
        private final List<Candidate> nextWords;
        private final boolean topicNames;
        private final boolean showLag;
        private final List<Candidate> userCommands;
        private final boolean userTable;

        CompletionLine(CompletingParsedLine parsed, ParsedLine statement, Topics names, boolean completing,
                       boolean following, String line, int cursor) {
            super(line, parsed.words(), parsed.wordIndex(), parsed.wordCursor(), cursor,
                    null, parsed.rawWordCursor(), parsed.rawWordLength());
            this.parsed = parsed;
            this.names = names;
            var before = statement.words().subList(0, statement.wordIndex());
            firstWord = before.isEmpty();
            String previous = firstWord ? "" : Ascii.toUpperCase(before.getLast());
            nextWords = before.size() == 1 ? NEXT_WORD.get(previous) : null;
            showLag = before.size() >= 2 && Ascii.equalsIgnoreCase(before.getFirst(), "SHOW")
                    && Ascii.equalsIgnoreCase(before.get(1), "LAG");
            // JLine supplies the words, including those on earlier lines and after pattern commas.
            topicNames = BEFORE_TOPIC.contains(previous)
                    || !before.isEmpty() && Ascii.equalsIgnoreCase(before.getFirst(), "SYNC")
                    || before.size() >= 2 && previous.equals("TABLE")
                            && Ascii.equalsIgnoreCase(before.get(before.size() - 2), "DROP")
                    || before.size() >= 2 && Ascii.equalsIgnoreCase(before.getFirst(), "SHOW")
                            && Ascii.equalsIgnoreCase(before.get(1), "TABLES");
            List<Candidate> users = null;
            boolean commandTable = false;
            if (completing) {
                try {
                    if (following && firstWord) {
                        users = new ArrayList<>(FOLLOW_STARTERS);
                        users.addAll(userCommands(true));
                    } else if (firstWord && statement.word().startsWith("/")
                            || before.size() == 1 && Ascii.equalsIgnoreCase(before.getFirst(), "help")) {
                        boolean slash = firstWord || statement.word().startsWith("/");
                        users = userCommands(slash);
                    } else if (!before.isEmpty() && Commands.starts(before.getFirst())) {
                        var parameters = commands.read(before.getFirst().substring(1)).parameters();
                        int argument = before.size() - 1;
                        commandTable = argument < parameters.size() && parameters.get(argument).type().equals("table");
                        if (!commandTable) users = List.of();
                    }
                } catch (SQLException unavailable) {
                    users = List.of(); // Executing the command or help reports file errors.
                }
            }
            userCommands = users;
            userTable = commandTable;
        }

        @Override public CharSequence escape(CharSequence candidate, boolean complete) {
            String quoted = firstWord || nextWords != null || userCommands != null ? null : names.quoted().get(candidate.toString());
            CharSequence escaped = complete && quoted != null ? quoted : parsed.escape(candidate, complete);
            return parsed instanceof CommandLine command && !command.suffix.isEmpty() ? escaped.toString() + command.suffix : escaped;
        }
    }

    @Override public void close() {
        refresh.shutdownNow();
        refresh.close();
    }
}
