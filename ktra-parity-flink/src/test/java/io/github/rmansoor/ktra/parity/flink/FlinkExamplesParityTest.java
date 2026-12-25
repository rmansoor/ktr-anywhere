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
        Path dir = EXAMPLES.resolve(example);
        SqlProgram program = SqlBackend.lower(KtrCompiler.compile(dir.resolve(ktr), Map.of(
                "INPUT_DIR", dir.toString(), "OUTPUT_DIR", OUT.resolve(example).toString())).planOrThrow(),
                Dialect.FLINK);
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

    private static List<List<String>> rows(List<String> lines) {
        return lines.stream().map(FlinkExamplesParityTest::fields).toList();
    }

    private static List<List<String>> sortedRows(List<String> lines) {
        return rows(lines).stream().sorted(java.util.Comparator.comparing(Object::toString)).toList();
    }

    /**
     * Outputs where real Kettle differs from ktra only by field metadata that ktra does not carry yet (CWDI-429): the
     * date format of the input field, and strings padded to their field length. These are compared with the
     * hand-written files, which equal Kettle's output apart from that. Remove an entry when CWDI-429 is done.
     */
    private static final java.util.Set<String> KNOWN_METADATA_DIFFERENCES = java.util.Set.of(
            "orders/rejected_orders", "clean/clean_people", "route/out_bc", "concat/concat_people");

    private static List<String> expectedBody(String example, String file) throws IOException {
        Path kettle = EXAMPLES.resolve(example).resolve("kettle").resolve(file + ".txt");
        Path path = Files.exists(kettle) && !KNOWN_METADATA_DIFFERENCES.contains(example + "/" + file) ? kettle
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
        assertEquals(rows(expectedBody("orders", "customer_totals")), rows(actual("orders", "customer_totals")));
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
        List<List<String>> exp = expectedBody("concat", "concat_people").stream()
                .map(l -> fields(l, '|', '\'')).sorted(java.util.Comparator.comparing(Object::toString)).toList();
        List<List<String>> act = actual("concat", "concat_people").stream()
                .map(l -> fields(l, '|', '\'')).sorted(java.util.Comparator.comparing(Object::toString)).toList();
        assertEquals(exp, act);
    }
}
