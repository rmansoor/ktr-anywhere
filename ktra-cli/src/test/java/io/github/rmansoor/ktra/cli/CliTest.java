// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CliTest {

    private static final String ORDERS = "../examples/orders/orders.ktr";

    private record Result(int code, String out, String err) {
    }

    private static Result run(String... args) {
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        ByteArrayOutputStream e = new ByteArrayOutputStream();
        int code = new Cli(new PrintStream(o, true, StandardCharsets.UTF_8),
                new PrintStream(e, true, StandardCharsets.UTF_8)).run(args);
        return new Result(code, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8));
    }

    @Test
    void stopAndJobsTakeTheGatewayFromASavedFlinkTargetAndRefuseOtherTargets(@org.junit.jupiter.api.io.TempDir
                                                                              java.nio.file.Path dir) {
        String targets = dir.resolve("targets.json").toString();
        assertEquals(0, run("target", "add", "dbx", "--kind", "databricks", "--host", "https://dbc-1.cloud.databricks.com",
                "--warehouse", "w1", "--targets", targets).code());
        assertEquals(0, run("target", "add", "fl", "--kind", "flink", "--gateway", "http://127.0.0.1:1",
                "--targets", targets).code());
        Result databricks = run("stop", "job1", "--target-name", "dbx", "--targets", targets);
        assertEquals(2, databricks.code());
        assertTrue(databricks.err().contains("works on Flink targets"), databricks.err());
        Result unknown = run("jobs", "--target-name", "nope", "--targets", targets);
        assertEquals(2, unknown.code());
        assertTrue(unknown.err().contains("no target named 'nope'"), unknown.err());
        // The Flink target supplies the gateway: the command gets as far as connecting (to a closed port).
        Result flink = run("jobs", "--target-name", "fl", "--targets", targets);
        assertTrue(!flink.err().contains("needs --gateway"), flink.err());
    }

    @Test
    void checkReportsTheStepCount() {
        Result r = run("check", ORDERS);
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().startsWith("OK: 7 steps, 2 output(s)"), r.out());
    }

    @Test
    void sqlPrintsOneStatementPerSink() {
        Result r = run("sql", ORDERS, "-P", "INPUT_DIR=/Volumes/c/s/v/in", "-P", "OUTPUT_DIR=/Volumes/c/s/v/out");
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().contains("-- sink: Out"), r.out());
        assertTrue(r.out().contains("-- sink: Rejected"), r.out());
        assertTrue(r.out().contains("read_files('/Volumes/c/s/v/in/orders.csv'"), r.out());
    }

    @Test
    void planPrintsJson() {
        Result r = run("plan", ORDERS);
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().contains("\"type\" : \"csvSource\""), r.out());
    }

    @Test
    void aTokenValueIsRefusedAsAReference() {
        Result r = run("run", ORDERS, "--host", "https://example.cloud.databricks.com", "--warehouse", "w",
                "--token-ref", "dapi0123456789");
        assertEquals(1, r.code());
        assertTrue(r.err().contains("must start with 'env:' or 'file:'"), r.err());
        assertTrue(!r.err().contains("dapi0123456789"), r.err());
    }

    @Test
    void usageIsShownForMissingArguments() {
        Result r = run("check");
        assertEquals(2, r.code());
        assertTrue(r.err().contains("usage: ktra"), r.err());
    }

    @Test
    void checkUsesTheSavedSchemaOfTheTableExample() {
        Result r = run("check", "../examples/table/table.ktr");
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().startsWith("OK: 4 steps, 1 output(s)"), r.out());
    }

    @Test
    void schemaOnAFileWithoutTableInputDoesNothing() {
        Result r = run("schema", "../examples/orders/orders.ktr");
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().contains("no Table Input step") || r.out().contains("There is no Table Input"), r.out());
    }

    @Test
    void schemaNeedsAWorkspace() {
        Result r = run("schema", "../examples/table/table.ktr");
        assertEquals(2, r.code());
        assertTrue(r.err().contains("--host"), r.err());
    }

    @Test
    void streamingCheckExplainsWhatCannotStream() {
        Result bad = run("check", ORDERS, "--mode", "streaming");
        assertEquals(1, bad.code());
        assertTrue(bad.err().contains("[Sort]") && bad.err().contains("[Totals]"), bad.err());
        Result ok = run("check", "../examples/stream/stream.ktr", "--mode", "streaming");
        assertEquals(0, ok.code(), ok.err());
    }

    @Test
    void stopNeedsAGatewayAndAValidJobId() {
        assertEquals(2, run("stop", "abc").code());
        assertEquals(2, run("jobs").code());
    }

    @Test
    void theFlinkFunctionsJarIsAddedAndUsedForNumbers() {
        Result r = run("sql", "../examples/formats/formats.ktr", "--dialect", "flink", "--flink-functions-jar",
                "/opt/ktra/ktra-flink-functions.jar");
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().startsWith("ADD JAR '/opt/ktra/ktra-flink-functions.jar';"), r.out());
        assertTrue(r.out().contains("CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS ktra_format_number AS "
                + "'io.github.rmansoor.ktra.flink.functions.FormatNumber' LANGUAGE JAVA"), r.out());
        assertTrue(r.out().contains("ktra_format_number(CAST(s.`i_mask` AS BIGINT), '#,##0')"), r.out());
        Result without = run("sql", "../examples/formats/formats.ktr", "--dialect", "flink");
        assertTrue(!without.out().contains("ktra_format_number") && !without.out().contains("ADD JAR"));
        assertEquals(1, run("sql", "../examples/formats/formats.ktr", "--dialect", "flink", "--flink-functions",
                "yes").code());
    }

    @Test
    void windowsAreSavedNextToTheFileForSpoonAndUsedByEveryRun(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws java.io.IOException {
        java.nio.file.Path ktr = dir.resolve("window.ktr");
        java.nio.file.Files.copy(java.nio.file.Path.of("../examples/window/window.ktr"), ktr);
        assertEquals(1, run("check", ktr.toString(), "--mode", "streaming").code(),
                "without a window the Group By cannot stream");
        Result save = run("window", ktr.toString(), "Totals=10 s,time=at,delay=2 s");
        assertEquals(0, save.code(), save.err());
        assertTrue(java.nio.file.Files.readString(dir.resolve("window.ktra.json")).contains(
                "\"Totals\" : \"10 s,time=at,delay=2 s\""));
        assertEquals(0, run("check", ktr.toString(), "--mode", "streaming").code(), "the saved window is used");
        assertTrue(run("window", ktr.toString()).out().contains("Totals=10 s,time=at,delay=2 s"));
        assertEquals(1, run("window", ktr.toString(), "Positive=1 min").code(), "not a Group By");
        assertEquals(2, run("window", ktr.toString(), "Totals=whenever").code(), "not a window");
        assertEquals(0, run("window", ktr.toString(), "Totals=").code());
        assertTrue(run("window", ktr.toString()).out().contains("No windows"));
    }
}
