package io.github.ifnesi.kafcacheql.sql;

import static io.github.ifnesi.kafcacheql.config.ConfigErrors.sentence;

import com.google.common.base.Ascii;
import io.github.ifnesi.kafcacheql.cache.TopicRegistry.ResolvedTable;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.JdbcParameter;
import net.sf.jsqlparser.expression.JsonExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.parser.CCJSqlParserTreeConstants;
import net.sf.jsqlparser.parser.ParseException;
import net.sf.jsqlparser.parser.Token;
import net.sf.jsqlparser.parser.TokenMgrException;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.AllTableColumns;
import net.sf.jsqlparser.statement.select.Limit;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SelectVisitor;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.WithItem;
import net.sf.jsqlparser.util.TablesNamesFinder;

/** One execution's SQL tree: validate the entire statement before resolving any table. */
public record Query(Select select, List<Reference> references, Set<Integer> parameters, Command command) {
    public enum Kind { SHOW, LAG, DESCRIBE, DROP, SYNC }
    public record Command(Kind kind, String table, boolean ifExists, List<String> patterns, boolean byPartition) {}
    private static final Set<String> START_WORDS = Set.of("SELECT", "WITH", "SHOW", "DESCRIBE", "DROP", "SYNC");
    private static final String GLOB = "[A-Za-z0-9._?*\\-]+";
    private static final java.util.regex.Pattern TOPIC_PATTERN = java.util.regex.Pattern.compile(
            "(?:" + GLOB + "|\"" + GLOB + "\"|`" + GLOB + "`|\\[" + GLOB + "\\])");
    private static final java.util.regex.Pattern PATTERN_COMMAND = java.util.regex.Pattern.compile(
            "(?i)\\s*(SYNC|SHOW\\s+(TABLES|LAG))(?=\\s|;|$)");
    private static final java.util.regex.Pattern BY_PARTITION = java.util.regex.Pattern.compile("(?i)(?:^|\\s)BY\\s+PARTITION$");
    private static Query command(Kind kind, String table, boolean ifExists, List<String> patterns) {
        return new Query(null, List.of(), Set.of(), new Command(kind, table, ifExists, patterns, false));
    }
    public record Reference(Table table, ResolvedTable target, PlainSelect select) {}
    @FunctionalInterface public interface Resolver { ResolvedTable resolve(String name) throws SQLException; }

    /** Use the parser's traversal for LIMITs at any depth, including CTEs and expression subqueries. */
    public static boolean hasLimit(Select select) {
        var limits = new Walker() {
            private boolean found;
            @Override public <S> Void visitLimit(Limit limit, S context) {
                found |= limit != null;
                return null;
            }
            @Override public <S> Void visit(Table table, S context) { return null; }
        };
        select.accept((SelectVisitor<Void>) limits, null);
        return limits.found;
    }

    public static Query parseAndResolve(String sql, Resolver resolver) throws SQLException {
        if (sql == null) throw new SQLException(sentence("SQL is null"), "42000");
        Query patterned = patternCommand(sql);
        if (patterned != null) return patterned;
        Select select;
        var first = new AtomicReference<Token>();
        try {
            var statements = CCJSqlParserUtil.parseStatements(sql, p -> {
                p.withSquareBracketQuotation(true);
                first.set(p.getToken(1)); // Peek using this parser's lexer; comments and quoting stay its job.
            });
            validateStart(first.get(), null);
            if (statements.size() != 1) throw new SQLException(sentence("Only one statement at a time is supported."), "42000");
            var statement = statements.getFirst();
            if (statement instanceof net.sf.jsqlparser.statement.show.ShowTablesStatement show) {
                if (!show.toString().equalsIgnoreCase("SHOW TABLES")) throw patternSyntax(Kind.SHOW, null);
                return command(Kind.SHOW, null, false, List.of());
            }
            if (statement instanceof net.sf.jsqlparser.statement.DescribeStatement describe) {
                return command(Kind.DESCRIBE, tableName(describe.getTable()), false, List.of());
            }
            if (statement instanceof net.sf.jsqlparser.statement.drop.Drop drop) {
                if (!"TABLE".equalsIgnoreCase(drop.getType()) || drop.isMaterialized() || drop.isUsingTemporary()
                        || drop.getNames().size() != 1 || drop.getParameters() != null && !drop.getParameters().isEmpty()
                        || drop.getTypeToParameters() != null && !drop.getTypeToParameters().isEmpty()) throw unsupportedStatement();
                return command(Kind.DROP, tableName(drop.getName()), drop.isIfExists(), List.of());
            }
            if (!(statement instanceof Select s)
                    || !(s instanceof PlainSelect || s instanceof SetOperationList || s instanceof ParenthesedSelect)) {
                throw unsupportedStatement();
            }
            select = s;
        } catch (JSQLParserException | TokenMgrException e) {
            validateStart(first.get(), e);
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                // TokenMgrException exposes its EOF flag only in its own diagnostic message.
                if (cause instanceof TokenMgrException lexer && lexer.getMessage() != null
                        && lexer.getMessage().contains("Encountered: <EOF>")) {
                    throw new SQLException("SQL syntax error: the statement ends inside a quoted name, string or comment that isn't closed.",
                            "42000", e);
                }
                if (cause instanceof ParseException parse && parse.currentToken != null && parse.currentToken.next != null) {
                    throw syntaxError(parse.currentToken.next, e);
                }
            }
            // Other lexical failures and parser timeouts provide no structured rejected token.
            throw new SQLException(sentence("Invalid SQL syntax"), "42000", e);
        }
        var tables = new Tables();
        select.accept((SelectVisitor<Void>) tables, null);
        if (!tables.readOnly) throw unsupportedStatement();
        var references = new ArrayList<Reference>();
        var resolved = new HashMap<String, ResolvedTable>();
        for (var located : tables.references) {
            Table table = located.table();
            String name = tableName(table);
            String key = Ascii.toLowerCase(name);
            ResolvedTable target = resolved.get(key);
            if (target == null) {
                target = resolver.resolve(name);
                resolved.put(key, target);
            }
            references.add(new Reference(table, target, located.select()));
        }
        return new Query(select, List.copyOf(references), Set.copyOf(tables.parameters), null);
    }

    /** A flat list, not a regex repeating groups recursively once per pattern. */
    private static Query patternCommand(String sql) {
        var head = PATTERN_COMMAND.matcher(sql);
        if (!head.lookingAt()) return null;
        String tail = sql.substring(head.end()).strip();
        if (tail.endsWith(";")) tail = tail.substring(0, tail.length() - 1).strip();
        Kind kind = Ascii.equalsIgnoreCase(head.group(1), "SYNC") ? Kind.SYNC
                : Ascii.equalsIgnoreCase(head.group(2), "LAG") ? Kind.LAG : Kind.SHOW;
        var suffix = BY_PARTITION.matcher(tail);
        boolean byPartition = kind == Kind.LAG && suffix.find();
        if (byPartition) tail = tail.substring(0, suffix.start()).strip();
        var patterns = new ArrayList<String>();
        if (!tail.isEmpty()) for (String item : tail.split(",", -1)) {
            String pattern = item.strip();
            // Invalid input keeps the parser's existing syntax diagnostics (including multiple statements).
            if (!TOPIC_PATTERN.matcher(pattern).matches()) return null;
            char first = pattern.charAt(0);
            patterns.add(first == '"' || first == '`' || first == '[' ? pattern.substring(1, pattern.length() - 1) : pattern);
        }
        return new Query(null, List.of(), Set.of(), new Command(kind, null, false, List.copyOf(patterns), byPartition));
    }

    private static void validateStart(Token first, Throwable cause) throws SQLException {
        // Parenthesized SELECTs are already accepted; inspect their first keyword too.
        while (first != null && "(".equals(first.image)) first = first.next;
        if (first == null && cause != null) return; // A lexical failure before the first token.
        String word = first == null ? "" : first.image;
        if (word.isEmpty() || ";".equals(word)) throw new SQLException(sentence("Empty statement."), "42000", cause);
        if (Ascii.equalsIgnoreCase(word, "SYNC")) throw patternSyntax(Kind.SYNC, cause);
        if (!START_WORDS.contains(Ascii.toUpperCase(word))) {
            throw new SQLException(sentence("Unknown statement \"" + word
                    + "\": only SELECT, WITH ... SELECT, SHOW TABLES, SHOW LAG, DESCRIBE, DROP TABLE and SYNC are supported."), "42000", cause);
        }
        Token second = first.next;
        if (second != null && Ascii.equalsIgnoreCase(word, "DROP") && !Ascii.equalsIgnoreCase(second.image, "TABLE"))
            throw new SQLException(sentence("Only DROP TABLE is supported."), "42000", cause);
        if (second != null && Ascii.equalsIgnoreCase(word, "SHOW")) {
            boolean lag = Ascii.equalsIgnoreCase(second.image, "LAG");
            if (!lag && !Ascii.equalsIgnoreCase(second.image, "TABLES")) throw syntaxError(second, cause);
            if (lag || cause != null) throw patternSyntax(lag ? Kind.LAG : Kind.SHOW, cause);
        }
    }

    private static SQLException patternSyntax(Kind kind, Throwable cause) {
        String statement = switch (kind) { case SYNC -> "SYNC"; case LAG -> "SHOW LAG"; default -> "SHOW TABLES"; };
        return new SQLException(sentence(statement + " expects topic names or patterns separated by commas, such as "
                + statement + " orders, shop-*" + (kind == Kind.LAG ? ", optionally followed by BY PARTITION." : ".")), "42000", cause);
    }

    private static SQLException syntaxError(Token token, Throwable cause) {
        String message = "SQL syntax error at line " + token.beginLine + ", column " + token.beginColumn
                + ": unexpected token '" + token.image + "'.";
        if ("-".equals(token.image) || ".".equals(token.image)) {
            message += " Quote names that contain '-' or '.', such as \"my-topic\".";
        }
        return new SQLException(sentence(message), "42000", cause);
    }

    private static String tableName(Table table) throws SQLException {
        restoreIdentifier(table);
        // Only the cache's main schema is available. A quoted dotted name is one name part.
        if (table.getDatabaseName() != null || table.getSchemaName() != null && !Ascii.equalsIgnoreCase(table.getUnquotedSchemaName(), "main"))
            throw new SQLException(sentence("Unknown table " + table.getFullyQualifiedName()), "42S02");
        return table.getUnquotedName();
    }

    private static SQLException unsupportedStatement() {
        return new SQLException(sentence("Only one SELECT, WITH ... SELECT, SHOW TABLES, SHOW LAG, DESCRIBE, DROP TABLE or SYNC statement is supported"), "42000");
    }

    private static void restoreIdentifier(Table table) {
        // 5.4 splits a single quoted identifier containing dots. The grammar node retains it intact.
        var node = table.getASTNode();
        if (node.getId() == CCJSqlParserTreeConstants.JJTFROMITEM) node = node.jjtGetChild(0);
        if (node.jjtGetFirstToken() == node.jjtGetLastToken()) identifier(table, node.jjtGetFirstToken().image);
    }

    private static void identifier(Table table, String name) {
        table.getNameParts().clear();
        table.setName(name, false);
    }

    /** The parser's traversal plus the SQLite operand visits shared with bounds extraction. */
    private static class Walker extends TablesNamesFinder<Void> {
        private Walker() { init(false); }

        @Override public <S> Void visit(Select select, S context) {
            return select.accept((SelectVisitor<Void>) this, context);
        }

        @Override public <S> Void visit(JsonExpression expression, S context) {
            return Expressions.json(expression, this, context);
        }

        @Override public <S> Void visit(LikeExpression expression, S context) {
            return Expressions.like(expression, this, context);
        }
    }

    /** Reuse the library's traversal, with SQLite's scoped, case-insensitive CTE names. */
    private static final class Tables extends Walker {
        private record Located(Table table, PlainSelect select) {}
        private final List<Located> references = new ArrayList<>();
        private final Set<Integer> parameters = new HashSet<>();
        private Set<String> ctes = Set.of();
        private PlainSelect current;
        private boolean readOnly = true;

        private void scoped(Select select, Runnable visit) {
            Set<String> outer = ctes;
            if (select.getWithItemsList() != null) {
                ctes = new HashSet<>(outer);
                for (var item : select.getWithItemsList()) ctes.add(Ascii.toLowerCase(item.getUnquotedAliasName()));
            }
            try { visit.run(); }
            finally { ctes = outer; }
        }

        @Override public <S> Void visit(PlainSelect select, S context) {
            if ((select.getIntoTables() != null && !select.getIntoTables().isEmpty())
                    || select.getIntoTempTable() != null) readOnly = false;
            PlainSelect outer = current;
            current = select;
            try { scoped(select, () -> super.visit(select, context)); }
            finally { current = outer; }
            return null;
        }

        @Override public <S> Void visit(ParenthesedSelect select, S context) {
            scoped(select, () -> super.visit(select, context));
            return null;
        }

        @Override public <S> Void visit(SetOperationList select, S context) {
            scoped(select, () -> super.visit(select, context));
            return null;
        }

        @Override public <S> Void visit(WithItem<?> item, S context) {
            if (item.getStatement() instanceof ParenthesedSelect select) {
                select.accept((SelectVisitor<Void>) this, context);
            } else readOnly = false;
            return null;
        }

        @Override public <S> Void visit(Table table, S context) {
            restoreIdentifier(table);
            if (table.getSchemaName() != null || !ctes.contains(Ascii.toLowerCase(table.getUnquotedName()))) {
                references.add(new Located(table, current));
            }
            return null;
        }

        @Override public <S> Void visit(Column column, S context) {
            restoreQualifier(column.getTable(), column.getASTNode().jjtGetFirstToken().image);
            return null;
        }

        @Override public <S> Void visit(AllTableColumns wildcard, S context) {
            restoreQualifier(wildcard.getTable(), wildcard.getASTNode().jjtGetFirstToken().image);
            return null;
        }

        private static void restoreQualifier(Table qualifier, String token) {
            // Qualifiers preserve their delimiter list even when Table splits a quoted dotted name.
            if (qualifier != null && qualifier.getNameParts().size() > 1 && qualifier.getNamePartDelimiters().isEmpty()) {
                identifier(qualifier, token);
            }
        }

        @Override public <S> Void visit(JdbcParameter parameter, S context) {
            // Folding a constant operand must not renumber the remaining parameters in the query.
            parameter.setUseFixedIndex(true);
            parameters.add(parameter.getIndex());
            return null;
        }

    }
}
