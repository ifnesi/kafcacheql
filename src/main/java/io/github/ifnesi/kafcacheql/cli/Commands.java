package io.github.ifnesi.kafcacheql.cli;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** File-backed SQL shortcuts. Nothing is retained between uses. */
final class Commands {
    private static final Pattern NAME = Pattern.compile("[a-z0-9][a-z0-9_-]*");
    private static final Pattern INVOCATION = Pattern.compile("\\p{javaWhitespace}*/(" + NAME.pattern()
            + ")(?=\\p{javaWhitespace}|;|$)");
    // The second alternative catches every stray opener instead of skipping malformed text.
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([0-9]+):(int|table|string)(?:=([^{}]*))?}|\\$\\{");
    private final Path directory = Path.of(System.getProperty("user.home"), ".kafcacheql", "commands");

    static boolean starts(CharSequence line) {
        int first = 0;
        while (first < line.length() && Character.isWhitespace(line.charAt(first))) first++;
        return first < line.length() && line.charAt(first) == '/'
                && (first + 1 == line.length() || line.charAt(first + 1) != '*');
    }

    record Parameter(String type, String defaultValue) {
        String checked(String value) throws SQLException {
            return switch (type) {
                case "int" -> {
                    try { yield Long.toString(Long.parseLong(value)); }
                    catch (NumberFormatException invalid) {
                        throw new SQLException("Expected int: a signed 64-bit whole number.", "42000", invalid);
                    }
                }
                case "table" -> {
                    if (value.isBlank()) throw syntax("Expected a table name.");
                    yield value;
                }
                case "string" -> value;
                default -> throw new AssertionError(type);
            };
        }
    }

    record Listing(String name, String description, boolean valid) {}

    record Command(String name, String body, List<Parameter> parameters) {
        String description() {
            return body.lines().map(String::stripLeading).filter(line -> line.startsWith("--"))
                    .findFirst().map(line -> line.substring(2).strip()).orElse("");
        }

        String usage() {
            return "/" + name + parameters.stream().map(parameter -> parameter.defaultValue() == null
                    ? " <" + parameter.type() + ">" : " [<" + parameter.type() + ">=" + parameter.defaultValue() + "]")
                    .collect(java.util.stream.Collectors.joining());
        }
    }

    private Command load(String name, Path file) throws SQLException {
        String body;
        try { body = Files.readString(file); }
        catch (IOException unreadable) { throw new SQLException(file + ": " + unreadable.getMessage(), "42000", unreadable); }
        var types = new TreeMap<Integer, Parameter>();
        var placeholders = PLACEHOLDER.matcher(body);
        while (placeholders.find()) {
            if (placeholders.group(1) == null) throw invalid(file, "Expected ${n:type} or ${n:type=value}, with int, table or string; braces cannot occur in a default.");
            int number;
            try { number = Integer.parseInt(placeholders.group(1)); }
            catch (NumberFormatException invalid) { throw invalid(file, "Placeholder number is too large."); }
            if (number < 1) throw invalid(file, "Placeholder numbers must start at 1.");
            var value = new Parameter(placeholders.group(2), placeholders.group(3));
            var previous = types.putIfAbsent(number, value);
            if (previous != null) {
                if (!previous.type().equals(value.type())) throw invalid(file, "Placeholder " + number + " has two types.");
                if (value.defaultValue() != null) {
                    if (previous.defaultValue() != null) throw invalid(file, "Placeholder " + number + " gives its default twice.");
                    types.put(number, value);
                }
            }
            if (value.defaultValue() != null) {
                try { value.checked(value.defaultValue()); }
                catch (SQLException invalid) {
                    throw new SQLException(file + ": Default for argument " + number + ": " + invalid.getMessage(), "42000", invalid);
                }
            }
        }
        if (!types.isEmpty() && types.lastKey() != types.size()) throw invalid(file, "Placeholder numbers must run from 1 without gaps.");
        boolean optional = false;
        for (var parameter : types.values()) {
            if (parameter.defaultValue() != null) optional = true;
            else if (optional) throw invalid(file, "Only trailing arguments may have defaults.");
        }
        return new Command(name, body, List.copyOf(types.values()));
    }

    private static SQLException syntax(String message) { return new SQLException(message, "42000"); }
    private static SQLException invalid(Path file, String message) { return syntax(file + ": " + message); }

    Command read(String name) throws SQLException {
        Path file = directory.resolve(name + ".sql");
        if (!NAME.matcher(name).matches() || !Files.isRegularFile(file)) {
            throw new SQLException("Unknown user command \"/" + name + "\".", "42000");
        }
        return load(name, file);
    }

    List<Listing> list() throws SQLException {
        if (!Files.exists(directory)) return List.of();
        var commands = new ArrayList<Listing>();
        try (var files = Files.list(directory)) {
            for (Path file : files.sorted().toList()) {
                String filename = file.getFileName().toString();
                if (!filename.endsWith(".sql") || !Files.isRegularFile(file)) continue;
                String name = filename.substring(0, filename.length() - 4);
                if (!NAME.matcher(name).matches()) continue;
                try {
                    var command = load(name, file);
                    commands.add(new Listing(name, command.description(), true));
                } catch (SQLException invalid) {
                    commands.add(new Listing(name, invalid.getMessage(), false));
                }
            }
        } catch (IOException unavailable) {
            throw new SQLException(directory + ": " + unavailable.getMessage(), "42000", unavailable);
        }
        return List.copyOf(commands);
    }

    String fill(Connection connection, String invocation) throws SQLException {
        var name = INVOCATION.matcher(invocation);
        if (!name.lookingAt()) {
            throw syntax("Invalid command \"" + invocation.strip() + "\": a command is / followed by its name "
                    + "(lowercase letters, digits, _ and -). Type help for the list.");
        }
        Command command = read(name.group(1));
        var parameters = command.parameters();
        String usage = "Usage: " + command.usage();
        List<Argument> arguments;
        try { arguments = split(invocation, name.end(), false).values(); }
        catch (SQLException invalid) { throw new SQLException(invalid.getMessage() + "\n" + usage, "42000", invalid); }
        long required = parameters.stream().filter(parameter -> parameter.defaultValue() == null).count();
        if (arguments.size() < required || arguments.size() > parameters.size()) {
            String count = required == parameters.size() ? required + (required == 1 ? " argument." : " arguments.")
                    : required + " to " + parameters.size() + " arguments.";
            throw syntax("Expected " + count + "\n" + usage);
        }
        var identifiers = new Identifiers(connection);
        var values = new ArrayList<String>(parameters.size());
        for (int i = 0; i < parameters.size(); i++) {
            var parameter = parameters.get(i);
            String argument = i < arguments.size() ? arguments.get(i).value() : parameter.defaultValue();
            try {
                argument = parameter.checked(argument);
                values.add(switch (parameter.type()) {
                    case "int" -> argument;
                    case "table" -> identifiers.quote(argument);
                    case "string" -> "'" + argument.replace("'", "''") + "'";
                    default -> throw new AssertionError(parameter.type());
                });
            }
            catch (SQLException invalid) {
                throw new SQLException("Argument " + (i + 1) + ": " + invalid.getMessage() + "\n" + usage, "42000", invalid);
            }
        }
        String sql = PLACEHOLDER.matcher(command.body()).replaceAll(match ->
                Matcher.quoteReplacement(values.get(Integer.parseInt(match.group(1)) - 1))).stripTrailing();
        return sql.substring(0, end(sql));
    }

    record Argument(String value, int start, int end) {}
    record Arguments(List<Argument> values, int end) {}

    /** End before a final terminator, retaining whitespace when there is no terminator. */
    static int end(CharSequence text) {
        int end = text.length();
        while (end > 0 && Character.isWhitespace(text.charAt(end - 1))) end--;
        return end > 0 && text.charAt(end - 1) == ';' ? end - 1 : text.length();
    }

    static Arguments split(String text, boolean completing) throws SQLException {
        return split(text, 0, completing);
    }

    /** Execution arguments and raw completion boundaries share this splitter. */
    private static Arguments split(String text, int from, boolean completing) throws SQLException {
        var arguments = new ArrayList<Argument>();
        int terminator = end(text);
        int end = text.length();
        for (int i = from; i < text.length();) {
            if (i == terminator) { end = terminator; break; }
            if (Character.isWhitespace(text.charAt(i))) { i++; continue; }
            int start = i;
            char quote = text.charAt(i);
            if (quote != '\'' && quote != '"') {
                while (i < text.length() && i != terminator && !Character.isWhitespace(text.charAt(i))) i++;
                arguments.add(new Argument(text.substring(start, i), start, i));
                continue;
            }
            i++;
            var argument = new StringBuilder();
            boolean closed = false;
            while (i < text.length()) {
                char c = text.charAt(i++);
                if (c != quote) argument.append(c);
                else if (i < text.length() && text.charAt(i) == quote) { argument.append(quote); i++; }
                else { closed = true; break; }
            }
            if (!closed && !completing || i < text.length() && i != terminator && !Character.isWhitespace(text.charAt(i))) {
                throw syntax("Invalid quoted argument: close it with " + quote
                        + " and put no text after the closing quote; double " + quote + " inside the argument.");
            }
            arguments.add(new Argument(argument.toString(), start, i));
        }
        return new Arguments(arguments, end);
    }
}
