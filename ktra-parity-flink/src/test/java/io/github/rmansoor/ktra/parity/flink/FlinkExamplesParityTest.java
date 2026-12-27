// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.parity.flink;

import io.github.rmansoor.ktra.compiler.KtrCompiler;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlBackend;
import io.github.rmansoor.ktra.sql.SqlProgram;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Runs the example transformations as Flink SQL on a local Flink (batch mode) and compares the files with the
 * expected output. The Flink CSV sink writes no header line, so only the data rows are compared.
 */
class FlinkExamplesParityTest {

    private static final Path EXAMPLES = Path.of("..", "examples").toAbsolutePath().normalize();
    private static final Path OUT = Path.of("target", "parity-out").toAbsolutePath();

    @BeforeAll
    static void clean() throws IOException {
        if (Files.exists(OUT)) {
            try (Stream<Path> s = Files.walk(OUT)) {
                s.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static void run(String example, String ktr) throws IOException {
        run(example, ktr, io.github.rmansoor.ktra.sql.LowerOptions.batch());
    }

    private static void run(String example, String ktr, io.github.rmansoor.ktra.sql.LowerOptions options)
            throws IOException {
        Path dir = EXAMPLES.resolve(example);
        SqlProgram program = SqlBackend.lower(KtrCompiler.compile(dir.resolve(ktr), Map.of(
                "INPUT_DIR", dir.toString(), "OUTPUT_DIR", OUT.resolve(example).toString())).planOrThrow(),
                Dialect.FLINK, options);
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        env.getConfig().set("parallelism.default", "2");
        program.setup().forEach(env::executeSql);
        for (SqlProgram.SinkStatement st : program.statements()) {
            try {
                env.executeSql(st.sql()).await();
            } catch (Exception e) {
                throw new AssertionError("Statement for sink " + st.sinkId() + " failed:\n" + st.sql(), e);
            }
        }
    }

    /**
     * Splits a delimited line and removes optional quotes. Flink's CSV writer quotes every value that contains a
     * space or another special character, where Kettle quotes only when it must. Both are the same CSV data.
     */
    static List<String> fields(String line) {
        return fields(line, ';', '"');
    }

    static List<String> fields(String line, char delimiter, char quote) {
        List<String> out = new java.util.ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quoted) {
                if (c == quote && i + 1 < line.length() && line.charAt(i + 1) == quote) {
                    cur.append(quote);
                    i++;
                } else if (c == quote) {
                    quoted = false;
                } else {
                    cur.append(c);
                }
            } else if (c == quote) {
                quoted = true;
            } else if (c == delimiter) {
                out.add(cur.toString());
                cur.setLength(0);
            } else {
                cur.append(c);
            }
        }
        out.add(cur.toString());
        return out;
    }


    /**
     * The lines, sorted. Lines are compared as text, as Kettle wrote them, so the enclosing of values is checked too.
     */
    private static List<String> sortedRows(List<String> lines) {
        return lines.stream().sorted().toList();
    }

    private static List<String> expectedBody(String example, String file) throws IOException {
        Path kettle = EXAMPLES.resolve(example).resolve("kettle").resolve(file + ".txt");
        Path path = Files.exists(kettle) ? kettle
                : EXAMPLES.resolve(example).resolve("expected").resolve(file + ".csv");
        return Files.readAllLines(path).stream().skip(1).toList();
    }

    private static List<String> actual(String example, String dirName) throws IOException {
        Path dir = OUT.resolve(example).resolve(dirName);
        try (Stream<Path> s = Files.list(dir)) {
            List<Path> parts = s.filter(p -> !p.getFileName().toString().startsWith("."))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString())).toList();
            List<String> lines = new java.util.ArrayList<>();
            for (Path p : parts) {
                lines.addAll(Files.readAllLines(p));
            }
            return lines;
        }
    }

    @Test
    void ordersTotalsMatchAndKeepTheSortOrder() throws IOException {
        run("orders", "orders.ktr");
        assertEquals(expectedBody("orders", "customer_totals"), actual("orders", "customer_totals"));
    }

    @Test
    void ordersRejectedRowsMatch() throws IOException {
        run("orders", "orders.ktr");
        assertEquals(sortedRows(expectedBody("orders", "rejected_orders")),
                sortedRows(actual("orders", "rejected_orders")));
    }

    @Test
    void leftOuterJoinKeepsCustomersWithoutARegion() throws IOException {
        run("join", "join.ktr");
        assertEquals(sortedRows(expectedBody("join", "customers_with_regions")),
                sortedRows(actual("join", "customers_with_regions")));
    }

    @Test
    void cleanedPeopleMatch() throws IOException {
        run("clean", "clean.ktr");
        assertEquals(sortedRows(expectedBody("clean", "clean_people")), sortedRows(actual("clean", "clean_people")));
    }

    @Test
    void routedOutputsMatch() throws IOException {
        run("route", "route.ktr");
        for (String name : List.of("out_a", "out_bc", "out_null", "out_other")) {
            assertEquals(sortedRows(expectedBody("route", name)), sortedRows(actual("route", name)), name);
        }
    }

    @Test
    void concatenatedLinesMatch() throws IOException {
        run("concat", "concat.ktr");
        assertEquals(sortedRows(expectedBody("concat", "concat_people")),
                sortedRows(actual("concat", "concat_people")));
    }

    /** Empty, short and long lines and enclosed values, as Kettle 10.1's CSV Input reads them (CWDI-428). */
    @Test
    void csvLinesAreReadAsKettleReadsThem() throws IOException {
        run("lines", "lines.ktr");
        assertEquals(sortedRows(rawBody(EXAMPLES.resolve("lines").resolve("kettle").resolve("lines.txt"))),
                sortedRows(rawActual("lines", "lines")));
    }

    /**
     * Select Values' Meta-data tab, as PDI 10.1 converts. A number read from a text file keeps up to 50 decimals when
     * it is made text with a mask, which needs DecimalFormat: the ktra Flink functions.
     */
    @Test
    void selectValuesMetadataChangesMatchKettleWithTheFlinkFunctions() throws IOException {
        run("select", "select.ktr", io.github.rmansoor.ktra.sql.LowerOptions.batch().withFlinkFunctions(true, null));
        assertEquals(sortedRows(rawBody(EXAMPLES.resolve("select").resolve("kettle").resolve("select_meta.txt"))),
                sortedRows(rawActual("select", "select_meta")));
    }

    @Test
    void withoutTheFlinkFunctionsTheTextNumberChangeIsRefusedByName() {
        io.github.rmansoor.ktra.ir.PlanException e = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> run("select", "select.ktr"));
        org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("Meta-data of 'num'")
                && e.getMessage().contains("--flink-functions"), e.getMessage());
    }

    /** Generate Rows (datagen) and Add Sequence after Sort Rows, as PDI 10.1 numbers. */
    @Test
    void generatedRowsAndSortedSequencesMatchKettle() throws IOException {
        run("sequence", "sequence.ktr");
        for (String name : List.of("generated", "sorted")) {
            assertEquals(sortedRows(rawBody(EXAMPLES.resolve("sequence").resolve("kettle").resolve(name + ".txt"))),
                    sortedRows(rawActual("sequence", name)), name);
        }
    }

    /** Flink has no order of a file's rows, so a sequence without Sort Rows is refused by name. */
    @Test
    void aSequenceInFileOrderIsRefusedOnFlink() {
        io.github.rmansoor.ktra.ir.PlanException e = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> run("sequence", "sequence_file.ktr"));
        org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("First")
                && e.getMessage().contains("Sort Rows"), e.getMessage());
    }

    /** Stream Lookup after Sort Rows on the lookup rows: the last row of a repeated key is defined. */
    @Test
    void aStreamLookupOnSortedRowsMatchesKettle() throws IOException {
        run("lookup", "stream_lookup_sorted.ktr");
        assertEquals(sortedRows(rawBody(EXAMPLES.resolve("lookup").resolve("kettle").resolve("looked_up_sorted.txt"))),
                sortedRows(rawActual("lookup", "looked_up_sorted")));
    }

    /** Flink has no order of a file's rows: a repeated lookup key stops the run, with the reason in the error. */
    @Test
    void aRepeatedLookupKeyInFileOrderStopsTheRunOnFlink() {
        Throwable e = org.junit.jupiter.api.Assertions.assertThrows(Throwable.class,
                () -> run("lookup", "stream_lookup.ktr"));
        StringBuilder all = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            all.append(t.getMessage()).append('\n');
        }
        org.junit.jupiter.api.Assertions.assertTrue(all.toString().contains("Lookup: a key has more than one lookup "
                + "row"), all.toString());
    }

    /** Merge Join with NULL keys on both sides, for each join type, as PDI 10.1 joins them. */
    @Test
    void mergeJoinsMatchKettleWhenKeysAreNull() throws IOException {
        for (String kind : List.of("inner", "left", "right", "full")) {
            run("joinnull", "joinnull_" + kind + ".ktr");
            assertEquals(sortedRows(rawBody(EXAMPLES.resolve("joinnull").resolve("kettle")
                            .resolve("join_" + kind + ".txt"))), sortedRows(rawActual("joinnull", "join_" + kind)),
                    kind);
        }
    }

    /** Field lengths, precisions and masks, as PDI 10.1 writes them (CWDI-429). */
    @Test
    void lengthsPrecisionsAndMasksAreWrittenAsKettleWritesThem() throws IOException {
        run("formats", "formats.ktr");
        // Compared with the line ends: plain and listed are DOS (CR LF), counts and more UNIX. Flink writes no header.
        for (String name : List.of("plain", "listed", "counts", "more")) {
            assertEquals(sortedRows(rawBody(EXAMPLES.resolve("formats").resolve("kettle").resolve(name + ".txt"))),
                    sortedRows(rawActual("formats", name)), name);
        }
    }

    /** The same with the ktra Flink functions (DecimalFormat), as with --flink-functions true. */
    @Test
    void withTheFlinkFunctionsTheFormatsExampleMatchesKettleToo() throws IOException {
        run("formats", "formats.ktr", io.github.rmansoor.ktra.sql.LowerOptions.batch().withFlinkFunctions(true, null));
        // Compared with the line ends: plain and listed are DOS (CR LF), counts and more UNIX. Flink writes no header.
        for (String name : List.of("plain", "listed", "counts", "more")) {
            assertEquals(sortedRows(rawBody(EXAMPLES.resolve("formats").resolve("kettle").resolve(name + ".txt"))),
                    sortedRows(rawActual("formats", name)), name);
        }
    }

    /** The lines of a file split at LF only, so a CR at the end of a line stays. */
    private static List<String> rawLines(Path file) throws IOException {
        List<String> lines = new java.util.ArrayList<>(List.of(Files.readString(file).split("\n", -1)));
        if (!lines.isEmpty() && lines.get(lines.size() - 1).isEmpty()) {
            lines.remove(lines.size() - 1);
        }
        return lines;
    }

    private static List<String> rawBody(Path kettleFile) throws IOException {
        return rawLines(kettleFile).stream().skip(1).toList();
    }

    private static List<String> rawActual(String example, String dirName) throws IOException {
        List<String> out = new java.util.ArrayList<>();
        try (Stream<Path> s = Files.list(OUT.resolve(example).resolve(dirName))) {
            for (Path p : s.filter(x -> !x.getFileName().toString().startsWith("."))
                    .sorted(Comparator.comparing(x -> x.getFileName().toString())).toList()) {
                out.addAll(rawLines(p));
            }
        }
        return out;
    }
}
