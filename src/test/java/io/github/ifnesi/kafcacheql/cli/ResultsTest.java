package io.github.ifnesi.kafcacheql.cli;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

class ResultsTest {
    /** PLAN §14.1: later table rows "keep the first batch's column widths". Rendering those
     * already-buffered rows must stream, rather than retain another full formatted batch.
     * JDBC buffers the raw batch for sorting; this renderer boundary observes the extra buffering. */
    @Test @ResourceLock(Resources.SYSTEM_OUT)
    void fixedWidthsRenderBeforeReadingTheWholeBatch() throws Exception {
        var bytes = new ByteArrayOutputStream();
        var previous = System.out;
        try (var captured = new PrintStream(bytes, false, StandardCharsets.UTF_8)) {
            System.setOut(captured);
            var cursor = new Results.Cursor() {
                private int row;
                @Override public boolean next() {
                    if (row == 1) assertTrue(bytes.size() > 0, "print the first row before reading the next");
                    return row++ < 2;
                }
                @Override public Object value(int column) { return "a".repeat(20_000); }
            };
            try (var output = new Results.Output(() -> false)) {
                Results.table(cursor, List.of("value"), new int[]{5}, false, output);
            }
            assertEquals(("a".repeat(20_000) + System.lineSeparator()).repeat(2), bytes.toString(StandardCharsets.UTF_8));
        } finally {
            System.setOut(previous);
        }
    }
}
