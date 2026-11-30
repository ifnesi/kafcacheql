package io.github.ifnesi.kafcacheql.cli;

import static io.github.ifnesi.kafcacheql.util.ControlCharacters.escape;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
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

    // JDBC values have already been read: length limits must not change their JSON type.
    // Keep Jackson's default nesting limits; exceptionally deep values are printed as text.
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder()
                    .maxStringLength(Integer.MAX_VALUE)
                    .maxNameLength(Integer.MAX_VALUE)
                    .maxNumberLength(Integer.MAX_VALUE)
                    .maxDocumentLength(0)
                    .maxTokenCount(0).build())
            .build()).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> JSON_COLUMNS = Set.of("_key", "_value", "_headers");
    private boolean lineRowPrinted;

    /** Retained only for one follow operation; batches themselves are released after printing. */
    static final class Following {
        private final HashMap<Long, Long> shown = new HashMap<>();
        private int[] widths;
        private boolean started;
        private boolean ran;
        private boolean allNew, warned;

        SQLWarning warning(boolean limited) {
            if (!limited || !allNew || warned) return null;
            warned = true;
            return new SQLWarning("follow: every row of a rerun is new; more may have arrived than the query returns. Raise its LIMIT.", "01000");
        }

        private record Row(long partition, long offset, long timestamp, Object[] values) {}

        /** Returns null when the run has no new rows. */
        Cursor batch(ResultSet rows, List<String> columns, Mode mode, Output output) throws SQLException, IOException {
            int partition = -1, offset = -1, timestamp = -1;
            int partitions = 0, offsets = 0;
            for (int i = 0; i < columns.size(); i++) {
                if (columns.get(i).equalsIgnoreCase("_partition")) { partitions++; partition = i + 1; }
                if (columns.get(i).equalsIgnoreCase("_offset")) { offsets++; offset = i + 1; }
                if (timestamp < 0 && columns.get(i).equalsIgnoreCase("_timestamp")) timestamp = i + 1;
            }
            if (partitions != 1 || offsets != 1) {
                throw new SQLException("follow requires exactly one _partition and one _offset column in the result.", "42000");
            }
            var batch = new ArrayList<Row>();
            boolean old = false;
            while (rows.next()) {
                output.check();
                long p = rows.getLong(partition), o = rows.getLong(offset);
                if (o <= shown.getOrDefault(p, Long.MIN_VALUE)) { old = true; continue; }
                long time = timestamp < 0 ? o : rows.getLong(timestamp);
                var values = new Object[columns.size()];
                for (int i = 0; i < values.length; i++) {
                    output.check();
                    values[i] = mode == Mode.JSON && !JSON_COLUMNS.contains(columns.get(i))
                            ? rows.getObject(i + 1) : rows.getString(i + 1);
                }
                batch.add(new Row(p, o, time, values));
            }
            allNew = ran && !old && !batch.isEmpty();
            ran = true;
            if (batch.isEmpty()) return null;
            batch.sort(Comparator.comparingLong(Row::timestamp).thenComparingLong(Row::partition).thenComparingLong(Row::offset));
            var iterator = batch.iterator();
            return new Cursor() {
                private Row row;
                @Override public boolean next() {
                    if (!iterator.hasNext()) return false;
                    row = iterator.next();
                    // Filtering used the previous batch's marks, before any timestamp reordering.
                    shown.merge(row.partition(), row.offset(), Math::max);
                    return true;
                }
                @Override public Object value(int column) { return row.values()[column - 1]; }
            };
        }
    }

    interface Cursor {
        boolean next() throws SQLException;
        Object value(int column) throws SQLException;
    }

    void print(ResultSet rows, Mode mode, boolean interactive, BooleanSupplier cancelled, Following following) throws SQLException, IOException {
        var output = new Output(cancelled);
        var metadata = rows.getMetaData();
        int count = metadata.getColumnCount();
        var columns = new ArrayList<String>(count);
        for (int i = 1; i <= count; i++) columns.add(metadata.getColumnLabel(i));
        Cursor cursor = following == null ? new Cursor() {
            @Override public boolean next() throws SQLException { return rows.next(); }
            @Override public Object value(int column) throws SQLException {
                return mode == Mode.JSON && !JSON_COLUMNS.contains(columns.get(column - 1))
                        ? rows.getObject(column) : rows.getString(column);
            }
        } : following.batch(rows, columns, mode, output);
        if (cursor == null) {
            output.check();
            return; // A quiet follow run reaches none of the renderers, including the table header.
        }
        if (mode == Mode.JSON) {
            try (var out = JSON.getFactory().createGenerator(output)
                    .disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET)
                    .setRootValueSeparator(null)) {
                while (cursor.next()) {
                    output.check();
                    out.writeStartObject();
                    for (int i = 1; i <= count; i++) {
                        output.check();
                        String name = columns.get(i - 1);
                        out.writeFieldName(name);
                        if (JSON_COLUMNS.contains(name)) jsonValue(out, (String) cursor.value(i));
                        else out.writeObject(cursor.value(i));
                    }
                    out.writeEndObject();
                    out.writeRaw(System.lineSeparator());
                    out.flush();
                }
            }
        } else {
            columns.replaceAll(Results::cell);
            int[] widths = mode == Mode.TABLE && following != null && following.widths != null
                    ? following.widths : columns.stream().mapToInt(Results::width).toArray();
            if (mode == Mode.LINE) {
                if (interactive && (following == null || !following.started)) lineRowPrinted = false;
                int widest = java.util.Arrays.stream(widths).max().orElse(0);
                while (cursor.next()) {
                    output.check();
                    if (lineRowPrinted) output.newline();
                    lineRowPrinted = true;
                    for (int i = 1; i <= count; i++) {
                        output.fill(Output.SPACES, widest - widths[i - 1]);
                        output.write(columns.get(i - 1)); output.write(": ");
                        output.write(cell((String) cursor.value(i))); output.newline();
                    }
                }
            } else {
                boolean first = following == null || following.widths == null;
                table(cursor, columns, widths, first, output);
                if (following != null) following.widths = widths;
            }
        }
        output.flush(); // Also check after the final write: cancelling its last cell is still cancellation.
        if (following != null) following.started = true;
    }

    static void table(Cursor cursor, List<String> columns, int[] widths, boolean first, Output output)
            throws SQLException, IOException {
        // Width discovery needs a full batch only on the first run. Later batches already
        // own their raw rows for sorting; stream their formatted rows without another copy.
        var values = first ? new ArrayList<List<String>>() : null;
        while (cursor.next()) {
            output.check();
            var row = new ArrayList<String>(columns.size());
            for (int i = 1; i <= columns.size(); i++) {
                String value = cell((String) cursor.value(i));
                if (first) widths[i - 1] = Math.max(widths[i - 1], width(value));
                row.add(value);
            }
            if (first) values.add(row);
            else tableRow(output, row, widths);
        }
        if (first) {
            tableRow(output, columns, widths);
            for (int i = 0; i < widths.length; i++) {
                if (i > 0) output.write("-+-");
                output.fill(Output.DASHES, widths[i]);
            }
            output.newline();
        }
        if (first) for (var row : values) tableRow(output, row, widths);
    }

    /** All rendering, including Jackson's large writes, goes through the same bounded, cancellable writer. */
    static final class Output extends Writer {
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
        catch (JsonParseException | MismatchedInputException | StreamConstraintsException invalid) {
            out.writeString(value); return;
        }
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
