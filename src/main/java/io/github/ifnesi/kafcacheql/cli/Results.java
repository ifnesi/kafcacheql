package io.github.ifnesi.kafcacheql.cli;

import static io.github.ifnesi.kafcacheql.util.ControlCharacters.escape;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.jline.utils.AttributedString;

/** Rendering belongs to the JDBC client, not the driver. */
final class Results {
    enum Mode {
        TABLE, LINE, JSON;

        static Mode parse(String name) {
            try { return valueOf(name.toUpperCase(Locale.ROOT)); }
            catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("Mode must be table, line or json.");
            }
        }

        @Override public String toString() { return name().toLowerCase(Locale.ROOT); }
    }

    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> JSON_COLUMNS = Set.of("_key", "_value", "_headers");
    private boolean lineRowPrinted;

    void print(ResultSet rows, Mode mode, boolean interactive, BooleanSupplier cancelled) throws SQLException, IOException {
        var output = new Output(cancelled);
        var metadata = rows.getMetaData();
        int count = metadata.getColumnCount();
        var columns = new ArrayList<String>(count);
        for (int i = 1; i <= count; i++) columns.add(metadata.getColumnLabel(i));
        if (mode == Mode.JSON) {
            try (var out = JSON.getFactory().createGenerator(output)
                    .disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET)) {
                out.writeStartArray();
                while (rows.next()) {
                    output.check();
                    out.writeStartObject();
                    for (int i = 1; i <= count; i++) {
                        output.check();
                        String name = columns.get(i - 1);
                        out.writeFieldName(name);
                        if (JSON_COLUMNS.contains(name)) jsonValue(out, rows.getString(i));
                        else out.writeObject(rows.getObject(i));
                    }
                    out.writeEndObject();
                }
                out.writeEndArray();
            }
            output.newline();
        } else {
            columns.replaceAll(Results::cell);
            int[] widths = columns.stream().mapToInt(Results::width).toArray();
            if (mode == Mode.LINE) {
                if (interactive) lineRowPrinted = false;
                int widest = java.util.Arrays.stream(widths).max().orElse(0);
                while (rows.next()) {
                    output.check();
                    if (lineRowPrinted) output.newline();
                    lineRowPrinted = true;
                    for (int i = 1; i <= count; i++) {
                        output.fill(Output.SPACES, widest - widths[i - 1]);
                        output.write(columns.get(i - 1)); output.write(": ");
                        output.write(cell(rows.getString(i))); output.newline();
                    }
                }
            } else {
                var values = new ArrayList<List<String>>();
                while (rows.next()) {
                    output.check();
                    var row = new ArrayList<String>(count);
                    for (int i = 1; i <= count; i++) {
                        String value = cell(rows.getString(i));
                        widths[i - 1] = Math.max(widths[i - 1], width(value));
                        row.add(value);
                    }
                    values.add(row);
                }
                tableRow(output, columns, widths);
                for (int i = 0; i < widths.length; i++) {
                    if (i > 0) output.write("-+-");
                    output.fill(Output.DASHES, widths[i]);
                }
                output.newline();
                for (var row : values) tableRow(output, row, widths);
            }
        }
        output.flush(); // Also check after the final write: cancelling its last cell is still cancellation.
    }

    /** All rendering, including Jackson's large writes, goes through the same bounded, cancellable writer. */
    private static final class Output extends Writer {
        private static final int CHUNK = 1024;
        static final String SPACES = " ".repeat(CHUNK), DASHES = "-".repeat(CHUNK);
        private final Writer target = new OutputStreamWriter(System.out, StandardCharsets.UTF_8);
        private final BooleanSupplier cancelled;

        Output(BooleanSupplier cancelled) { this.cancelled = cancelled; }

        void check() throws InterruptedIOException {
            if (cancelled.getAsBoolean()) throw new InterruptedIOException("Query cancelled.");
        }
        @Override public void write(char[] chars, int offset, int length) throws IOException {
            while (length > 0) {
                check(); int n = Math.min(CHUNK, length);
                target.write(chars, offset, n); offset += n; length -= n;
            }
            check();
        }
        @Override public void write(String text, int offset, int length) throws IOException {
            while (length > 0) {
                check(); int n = Math.min(CHUNK, length);
                target.write(text, offset, n); offset += n; length -= n;
            }
            check();
        }
        void fill(String chunk, int length) throws IOException {
            while (length > 0) {
                int n = Math.min(chunk.length(), length);
                write(chunk, 0, n); length -= n;
            }
        }
        void newline() throws IOException { write(System.lineSeparator()); }
        @Override public void flush() throws IOException { check(); target.flush(); check(); }
        @Override public void close() throws IOException { flush(); } // Never close the session's stdout.
    }

    private static void jsonValue(JsonGenerator out, String value) throws IOException {
        if (value == null) { out.writeNull(); return; }
        JsonNode parsed;
        try { parsed = JSON.readTree(value); }
        catch (JsonProcessingException invalid) { out.writeString(value); return; }
        if (parsed.isMissingNode()) out.writeString(value);
        else out.writeTree(parsed);
    }

    private static String cell(String value) {
        if (value == null) return "NULL";
        return escape(value);
    }

    private static int width(String value) { return new AttributedString(value).columnLength(); }
    private static void tableRow(Output output, List<String> row, int[] widths) throws IOException {
        for (int i = 0; i < row.size(); i++) {
            if (i > 0) output.write(" | ");
            String value = row.get(i);
            output.write(value);
            output.fill(Output.SPACES, widths[i] - width(value));
        }
        output.newline();
    }
}
