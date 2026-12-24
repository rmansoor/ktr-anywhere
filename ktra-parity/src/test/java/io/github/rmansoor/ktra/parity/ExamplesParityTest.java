package io.github.rmansoor.ktra.parity;

import io.github.rmansoor.ktra.compiler.CompileResult;
import io.github.rmansoor.ktra.compiler.KtrCompiler;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlBackend;
import io.github.rmansoor.ktra.sql.SqlProgram;
import org.junit.jupiter.api.AfterAll;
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
 * Runs the example transformations through the compiler and the Spark SQL backend on a local Spark, and compares the
 * files with the expected output in {@code examples/*}{@code /expected}.
 *
 * <p>Unless examples/NAME/kettle exists, the expected files were worked out by hand from the input data and the
 * Kettle source. Run scripts/kettle-goldens.sh to replace them with real Kettle output.
 */
class ExamplesParityTest {

    private static final Path EXAMPLES = Path.of("..", "examples").toAbsolutePath().normalize();
    private static final Path OUT = Path.of("target", "parity-out").toAbsolutePath();
    private static LocalSpark spark;

    @BeforeAll
    static void start() throws IOException {
        deleteTree(OUT);
        spark = new LocalSpark();
    }

    @AfterAll
    static void stop() {
        spark.close();
    }

    private static void deleteTree(Path p) throws IOException {
        if (Files.exists(p)) {
            try (Stream<Path> s = Files.walk(p)) {
                s.sorted(Comparator.reverseOrder()).forEach(x -> x.toFile().delete());
            }
        }
    }

    private static void run(String example, String ktr) throws IOException {
        Path dir = EXAMPLES.resolve(example);
        CompileResult r = KtrCompiler.compile(dir.resolve(ktr), Map.of(
                "INPUT_DIR", dir.toString(), "OUTPUT_DIR", OUT.resolve(example).toString()));
        Plan plan = r.planOrThrow();
        SqlProgram program = SqlBackend.lower(plan, Dialect.SPARK);
        spark.run(program);
    }

    /**
     * The expected lines. A file written by a real Kettle run (examples/NAME/kettle/FILE.txt, made by
     * scripts/kettle-goldens.sh) wins over the hand-written one in examples/NAME/expected/FILE.csv.
     */
    private static List<String> expected(String example, String file) throws IOException {
        Path kettle = EXAMPLES.resolve(example).resolve("kettle")
                .resolve(file.replaceFirst("\\.csv$", ".txt"));
        if (Files.exists(kettle)) {
            return Files.readAllLines(kettle);
        }
        return Files.readAllLines(EXAMPLES.resolve(example).resolve("expected").resolve(file));
    }

    /** Header from the first part file that has one, then the body lines. Part files each repeat the header. */
    private static List<String> actualBody(String example, String dirName) throws IOException {
        List<String> lines = LocalSpark.readLines(OUT.resolve(example).resolve(dirName));
        String header = lines.get(0);
        return lines.stream().filter(l -> !l.equals(header)).toList();
    }

    @Test
    void ordersTotalsMatchAndKeepTheSortOrder() throws IOException {
        run("orders", "orders.ktr");
        List<String> exp = expected("orders", "customer_totals.csv");
        assertEquals(exp.subList(1, exp.size()), actualBody("orders", "customer_totals"));
    }

    @Test
    void ordersRejectedRowsMatch() throws IOException {
        run("orders", "orders.ktr");
        List<String> exp = expected("orders", "rejected_orders.csv");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                actualBody("orders", "rejected_orders").stream().sorted().toList());
    }

    @Test
    void leftOuterJoinKeepsCustomersWithoutARegion() throws IOException {
        run("join", "join.ktr");
        List<String> exp = expected("join", "customers_with_regions.csv");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                actualBody("join", "customers_with_regions").stream().sorted().toList());
    }

    @Test
    void cleanedPeopleMatch() throws IOException {
        run("clean", "clean.ktr");
        List<String> exp = expected("clean", "clean_people.csv");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                actualBody("clean", "clean_people").stream().sorted().toList());
    }

    @Test
    void routedOutputsMatch() throws IOException {
        run("route", "route.ktr");
        for (String name : List.of("out_a", "out_bc", "out_null", "out_other")) {
            List<String> exp = expected("route", name + ".csv");
            assertEquals(exp.stream().skip(1).sorted().toList(),
                    actualBody("route", name).stream().sorted().toList(), name);
        }
    }

    @Test
    void concatenatedLinesMatch() throws IOException {
        run("concat", "concat.ktr");
        List<String> exp = expected("concat", "concat_people.csv");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                actualBody("concat", "concat_people").stream().sorted().toList());
    }
}
