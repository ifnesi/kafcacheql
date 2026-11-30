package io.github.ifnesi.kafcacheql.cli;

import io.github.ifnesi.kafcacheql.sql.Query;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.parser.TokenMgrException;
import net.sf.jsqlparser.statement.select.Select;

/** The CLI modifier; SQL syntax and execution remain the driver's job. */
record Follow(Duration pause, String statement, int start) {
    private static final Pattern PREFIX = Pattern.compile("(?i)\\p{javaWhitespace}*follow(?=\\p{javaWhitespace}|;|$)\\p{javaWhitespace}*");
    private static final Pattern TOKEN = Pattern.compile("[^\\p{javaWhitespace}]+\\p{javaWhitespace}*");
    private static final Pattern STATEMENT = Pattern.compile("(?i)(?:SELECT|WITH)\\b|/|--");
    private static final String USAGE = "Usage: follow [<seconds>] <statement>";
    private static final BigDecimal MINIMUM = new BigDecimal("0.1");

    static boolean starts(CharSequence text) { return PREFIX.matcher(text).lookingAt(); }

    static Follow parse(String text, boolean completing) throws SQLException {
        var prefix = PREFIX.matcher(text);
        if (!prefix.lookingAt()) return null;
        int start = prefix.end(), end = Commands.end(text);
        Duration pause = Duration.ofSeconds(1);
        if (start < end && !STATEMENT.matcher(text).region(start, text.length()).lookingAt()) {
            var interval = TOKEN.matcher(text).region(start, end);
            if (interval.lookingAt()) {
                try {
                    var seconds = new BigDecimal(interval.group().stripTrailing()).setScale(9, RoundingMode.HALF_UP);
                    if (seconds.compareTo(MINIMUM) < 0) throw new ArithmeticException("Interval below 0.1 seconds");
                    var parts = seconds.divideAndRemainder(BigDecimal.ONE);
                    pause = Duration.ofSeconds(parts[0].longValueExact(), parts[1].movePointRight(9).longValueExact());
                } catch (NumberFormatException | ArithmeticException invalid) {
                    throw new SQLException("follow needs a SELECT, WITH ... SELECT or user command, optionally preceded "
                            + "by seconds of at least 0.1 (decimals rounded to the nearest nanosecond).\n" + USAGE, "42000", invalid);
                }
                start = interval.end();
            }
        }
        if (start >= end && !completing) throw new SQLException("follow needs a statement.\n" + USAGE, "42000");
        return new Follow(pause, text.substring(start), start);
    }

    static boolean query(String sql) throws SQLException {
        // Reuse the driver's parser: comments and quoted text are not a second SQL parsing rule.
        try {
            var first = new AtomicReference<String>();
            var statement = CCJSqlParserUtil.parse(sql, parser -> {
                parser.withSquareBracketQuotation(true);
                first.set(parser.getToken(1).image);
            });
            if (("SELECT".equalsIgnoreCase(first.get()) || "WITH".equalsIgnoreCase(first.get()))
                    && statement instanceof Select select) {
                return Query.hasLimit(select);
            }
        } catch (JSQLParserException | TokenMgrException invalid) {
            throw new SQLException("follow needs a SELECT or WITH ... SELECT query.", "42000", invalid);
        }
        throw new SQLException("follow needs a SELECT or WITH ... SELECT query.", "42000");
    }
}
