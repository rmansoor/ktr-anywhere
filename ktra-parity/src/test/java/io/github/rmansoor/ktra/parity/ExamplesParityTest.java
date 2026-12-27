// SPDX-License-Identifier: Apache-2.0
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

    /** Empty, short and long lines and enclosed values, as Kettle 10.1's CSV Input reads them (CWDI-428). */
    @Test
    void csvLinesAreReadAsKettleReadsThem() throws IOException {
        run("lines", "lines.ktr");
        List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("lines").resolve("kettle").resolve("lines.txt"));
        List<String> act = LocalSpark.readRawLines(OUT.resolve("lines").resolve("lines"));
        assertEquals(exp.get(0), act.get(0), "the header");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList());
    }

    /** Select Values: lengths on the Select tab and type changes on the Meta-data tab, as PDI 10.1 converts. */
    @Test
    void selectValuesMetadataChangesMatchKettle() throws IOException {
        run("select", "select.ktr");
        List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("select").resolve("kettle").resolve("select_meta.txt"));
        List<String> act = LocalSpark.readRawLines(OUT.resolve("select").resolve("select_meta"));
        assertEquals(exp.get(0), act.get(0), "the header");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList());
    }

    /**
     * Table Input fields get the length, precision and mask Kettle takes from the database (strings are 255 long, so
     * padded). The expected file is what PDI 10.1 wrote for the same query on Databricks, through JDBC.
     */
    @Test
    void tableInputFieldsHaveTheMetadataKettleTakesFromTheDatabase() throws IOException {
        run("types", "types.ktr");
        List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("types").resolve("kettle").resolve("types.txt"));
        List<String> act = LocalSpark.readRawLines(OUT.resolve("types").resolve("types"));
        assertEquals(exp.get(0), act.get(0), "the header");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList());
    }

    /** Generate Rows and Add Sequence (after Sort Rows, and in the order of the file), as PDI 10.1 numbers. */
    @Test
    void generatedRowsAndSequencesMatchKettle() throws IOException {
        run("sequence", "sequence.ktr");
        run("sequence", "sequence_file.ktr");
        for (String name : List.of("generated", "sorted", "numbered")) {
            List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("sequence").resolve("kettle").resolve(name + ".txt"));
            List<String> act = LocalSpark.readRawLines(OUT.resolve("sequence").resolve(name));
            assertEquals(exp.get(0), act.get(0), name + ": the header");
            assertEquals(exp.stream().skip(1).sorted().toList(),
                    act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList(), name);
        }
    }

    /**
     * Insert/Update as a Delta MERGE. The expected table is what PDI 10.1's Insert/Update left in a Databricks table
     * with the same start rows and changes (through JDBC, row by row).
     */
    @Test
    void insertUpdateLeavesTheTableAsKettleDoes() throws IOException {
        spark.sql("DROP TABLE IF EXISTS default.ktra_upsert");
        spark.sql("CREATE TABLE default.ktra_upsert (id BIGINT, name STRING, qty BIGINT, note STRING) USING delta");
        spark.sql("INSERT INTO default.ktra_upsert VALUES (1,'a',10,'keep'),(2,'b',20,'keep'),(3,'c',30,'keep')");
        run("upsert", "upsert.ktr");
        List<String> exp = Files.readAllLines(EXAMPLES.resolve("upsert").resolve("kettle").resolve("table.txt"));
        assertEquals(exp.subList(1, exp.size()).stream().sorted().toList(), spark.rows("SELECT coalesce(cast(id AS STRING), 'NULL'), name, "
                + "cast(qty AS STRING), note FROM default.ktra_upsert ORDER BY id NULLS FIRST"));
    }

    /** Kettle applies rows with the same key one after another; a MERGE cannot, so the run stops with the step named. */
    @Test
    void insertUpdateWithARepeatedKeyStopsWithTheStepNamed(@org.junit.jupiter.api.io.TempDir Path dir)
            throws IOException {
        spark.sql("DROP TABLE IF EXISTS default.ktra_upsert");
        spark.sql("CREATE TABLE default.ktra_upsert (id BIGINT, name STRING, qty BIGINT, note STRING) USING delta");
        Files.writeString(dir.resolve("changes.csv"), "id,name,qty,note\n7,x,1,a\n7,y,2,b\n");
        Path ktr = dir.resolve("upsert.ktr");
        Files.copy(EXAMPLES.resolve("upsert").resolve("upsert.ktr"), ktr);
        SqlProgram program = SqlBackend.lower(KtrCompiler.compile(ktr, Map.of("INPUT_DIR", dir.toString()))
                .planOrThrow(), Dialect.SPARK);
        Exception e = org.junit.jupiter.api.Assertions.assertThrows(Exception.class, () -> spark.run(program));
        org.junit.jupiter.api.Assertions.assertTrue(String.valueOf(e.getMessage()).contains("Upsert: Insert/Update "
                + "got more than one row with the same key"), String.valueOf(e.getMessage()));
        assertEquals(List.of(), spark.rows("SELECT id FROM default.ktra_upsert"));
    }

    /** Stream Lookup, straight from a file (the order of the file) and after Sort Rows, as PDI 10.1 looks up. */
    @Test
    void streamLookupsMatchKettle() throws IOException {
        run("lookup", "stream_lookup.ktr");
        run("lookup", "stream_lookup_sorted.ktr");
        for (String name : List.of("looked_up", "looked_up_sorted")) {
            List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("lookup").resolve("kettle").resolve(name + ".txt"));
            List<String> act = LocalSpark.readRawLines(OUT.resolve("lookup").resolve(name));
            assertEquals(exp.get(0), act.get(0), name + ": the header");
            assertEquals(exp.stream().skip(1).sorted().toList(),
                    act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList(), name);
        }
    }

    /**
     * Database Lookup. The expected file is what PDI 10.1's Database Lookup wrote for the same table on Databricks,
     * through JDBC: the first row by seq DESC, defaults when nothing is found, a NULL key finds nothing.
     */
    @Test
    void databaseLookupMatchesKettle() throws IOException {
        spark.sql("DROP TABLE IF EXISTS default.ktra_dbl2");
        spark.sql("CREATE TABLE default.ktra_dbl2 USING delta AS SELECT *, CAST(score * 1.25 AS DOUBLE) AS price, "
                + "CAST(score * 1.25 AS DECIMAL(10,2)) AS amount, CAST(score * 1.25 AS DECIMAL(30,2)) AS big, "
                + "DATE'2024-01-15' AS d FROM VALUES (1L,'one',10L,1L), (2L,'two',20L,1L), (2L,'TWO',22L,2L), "
                + "(CAST(NULL AS BIGINT),'nul',0L,1L), (5L,'five',50L,1L), (6L,CAST(NULL AS STRING),CAST(NULL AS BIGINT),1L) "
                + "AS v(code, label, score, seq)");
        run("dblookup", "dblookup.ktr");
        List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("dblookup").resolve("kettle").resolve("looked_up.txt"));
        List<String> act = LocalSpark.readRawLines(OUT.resolve("dblookup").resolve("looked_up"));
        assertEquals(exp.get(0), act.get(0), "the header");
        assertEquals(exp.stream().skip(1).sorted().toList(),
                act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList());
    }

    /** Merge Join with NULL keys on both sides, for each join type: Kettle joins NULL with NULL (Pan, PDI 10.1). */
    @Test
    void mergeJoinsMatchKettleWhenKeysAreNull() throws IOException {
        for (String kind : List.of("inner", "left", "right", "full")) {
            run("joinnull", "joinnull_" + kind + ".ktr");
            List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("joinnull").resolve("kettle")
                    .resolve("join_" + kind + ".txt"));
            List<String> act = LocalSpark.readRawLines(OUT.resolve("joinnull").resolve("join_" + kind));
            assertEquals(exp.get(0), act.get(0), kind + ": the header");
            assertEquals(exp.stream().skip(1).sorted().toList(),
                    act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList(), kind);
        }
    }

    @Test
    void tableInputAndOutputReadAndWriteTables() throws IOException {
        spark.sql("DROP TABLE IF EXISTS default.ktra_orders");
        spark.sql("DROP TABLE IF EXISTS default.ktra_totals");
        spark.sql("CREATE TABLE default.ktra_orders (order_id BIGINT, customer STRING, qty BIGINT, price DOUBLE, "
                + "order_date DATE) USING parquet");
        spark.sql("INSERT INTO default.ktra_orders VALUES (1,'Acme',2,10.5,DATE'2024-01-15'),"
                + "(2,'Globex',1,99.0,DATE'2024-02-01'),(3,'Acme',3,4.0,DATE'2024-03-20'),"
                + "(4,'Initech',0,15.0,DATE'2024-03-21'),(5,'Globex',5,2.0,DATE'2023-12-31'),"
                + "(7,'Initech',2,20.0,DATE'2024-06-30'),(8,'Acme',-1,10.0,DATE'2024-07-01')");
        spark.sql("CREATE TABLE default.ktra_totals (customer STRING, units BIGINT, orders BIGINT) USING parquet");
        spark.sql("INSERT INTO default.ktra_totals VALUES ('Stale', 9, 9)");
        Path dir = EXAMPLES.resolve("table");
        SqlProgram program = SqlBackend.lower(KtrCompiler.compile(dir.resolve("table.ktr"), Map.of()).planOrThrow(),
                Dialect.SPARK);
        spark.run(program);
        assertEquals(List.of("Acme|5|2", "Globex|6|2", "Initech|2|1"),
                spark.rows("SELECT customer, units, orders FROM default.ktra_totals"));
    }

    /**
     * Field lengths, precisions and masks, written as PDI 10.1 writes them (CWDI-429). The expected files were made by
     * running examples/formats in Pan.
     */
    @Test
    void lengthsPrecisionsAndMasksAreWrittenAsKettleWritesThem() throws IOException {
        run("formats", "formats.ktr");
        // Compared with the line ends: plain and listed are DOS (CR LF, Kettle's default), counts and more UNIX.
        for (String name : List.of("plain", "listed", "counts", "more")) {
            List<String> exp = LocalSpark.rawLines(EXAMPLES.resolve("formats").resolve("kettle").resolve(name + ".txt"));
            List<String> act = LocalSpark.readRawLines(OUT.resolve("formats").resolve(name));
            assertEquals(exp.get(0), act.get(0), name + ": the header");
            assertEquals(exp.stream().skip(1).sorted().toList(),
                    act.stream().filter(l -> !l.equals(exp.get(0))).sorted().toList(), name);
        }
    }
}
