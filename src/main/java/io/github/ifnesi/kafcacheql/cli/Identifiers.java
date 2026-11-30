package io.github.ifnesi.kafcacheql.cli;

import java.sql.Connection;
import java.sql.SQLException;

/** JDBC identifier quoting shared by topic completion and user commands. */
final class Identifiers {
    private final String quote;

    Identifiers(Connection connection) throws SQLException {
        quote = connection.getMetaData().getIdentifierQuoteString();
    }

    String quote(String name) {
        return quote + name.replace(quote, quote + quote) + quote;
    }
}
