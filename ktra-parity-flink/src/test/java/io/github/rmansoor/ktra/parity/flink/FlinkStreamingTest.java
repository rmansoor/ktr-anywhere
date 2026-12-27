// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.parity.flink;

import io.github.rmansoor.ktra.compiler.CompileResult;
import io.github.rmansoor.ktra.compiler.KtrCompiler;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.LowerOptions;
import io.github.rmansoor.ktra.sql.SqlBackend;
import io.github.rmansoor.ktra.sql.SqlProgram;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/** A streaming job on a local Flink reads files that appear while it runs. */
class FlinkStreamingTest {

    private static final Path EXAMPLES = Path.of("..", "examples").toAbsolutePath().normalize();

    /** The committed rows of the output directory. Files that are still being written start with a dot. */
    private static List<List<String>> committed(Path out) throws IOException {
        List<List<String>> rows = new ArrayList<>();
        if (!Files.isDirectory(out)) {
            return rows;
        }
        try (Stream<Path> files = Files.list(out)) {
            for (Path p : files.filter(f -> !f.getFileName().toString().startsWith(".")).toList()) {
                for (String line : Files.readAllLines(p)) {
                    if (!line.isBlank()) {
                        rows.add(FlinkExamplesParityTest.fields(line));
                    }
                }
            }
        }
        rows.sort(Comparator.comparing(Object::toString));
        return rows;
    }

    private static List<List<String>> await(Path out, int count) throws Exception {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(90).toNanos();
        List<List<String>> rows = committed(out);
        while (rows.size() < count && System.nanoTime() < deadline) {
            Thread.sleep(500);
            rows = committed(out);
        }
        return rows;
    }

    @Test
    void newFilesAreReadWhileTheJobRuns(@TempDir Path dir) throws Exception {
        Path in = Files.createDirectories(dir.resolve("in"));
        Path out = dir.resolve("out");
        Files.writeString(in.resolve("file1.csv"), "id,kind,amount\n1,A,5\n2,B,15\n3,C,7.5\n4,A,100\n5,Z,20\n");
        SqlProgram program = SqlBackend.lower(KtrCompiler.compile(EXAMPLES.resolve("stream/stream.ktr"),
                Map.of("INPUT_DIR", in.toString(), "OUTPUT_DIR", out.toString())).planOrThrow(), Dialect.FLINK,
                LowerOptions.streaming("1 s", "2 s"));

        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.getConfig().set("execution.checkpointing.interval", "1 s");
        env.getConfig().set("parallelism.default", "1");
        program.setup().forEach(env::executeSql);
        JobClient job = env.executeSql(program.statements().get(0).sql()).getJobClient().orElseThrow();
        try {
            assertEquals(List.of(List.of("2", "B", "15.0", "Beta "), List.of("4", "A", "100.0", "Alpha"),
                    List.of("5", "Z", "20.0", "Other")), await(out, 3));

            Files.writeString(in.resolve("file2.csv"), "id,kind,amount\n6,B,50\n7,B,1\n8,Q,11\n");
            List<List<String>> rows = await(out, 5);
            assertEquals(List.of(List.of("2", "B", "15.0", "Beta "), List.of("4", "A", "100.0", "Alpha"),
                    List.of("5", "Z", "20.0", "Other"), List.of("6", "B", "50.0", "Beta "),
                    List.of("8", "Q", "11.0", "Other")), rows);
        } catch (AssertionError | Exception e) {
            fail("Streaming run failed: " + e, e);
        } finally {
            job.cancel().get();
        }
    }

    /**
     * Generate Rows in streaming mode: the generator is bounded, so the job ends after its rows. The text is what Pan
     * wrote for the same fields (examples/sequence/kettle/generated.txt, without the sequence column).
     */
    @Test
    void generatedRowsAreWrittenInStreamingModeAndTheJobEnds(@TempDir Path dir) throws Exception {
        Path ktr = dir.resolve("gen.ktr");
        Path out = dir.resolve("out");
        String gen = Files.readString(EXAMPLES.resolve("sequence/sequence.ktr"));
        String step = gen.substring(gen.indexOf("  <step>\n    <name>Gen</name>"), gen.indexOf("  <step>\n    <name>Up</name>"));
        Files.writeString(ktr, "<transformation><info><name>gen</name></info><order><hop><from>Gen</from><to>Out</to>"
                + "<enabled>Y</enabled></hop></order>" + step + "<step><name>Out</name><type>TextFileOutput</type>"
                + "<separator>|</separator><enclosure/><header>N</header><file><name>" + out + "</name></file>"
                + "<fields/><format>UNIX</format></step></transformation>");
        SqlProgram program = SqlBackend.lower(KtrCompiler.compile(ktr, Map.of()).planOrThrow(), Dialect.FLINK,
                LowerOptions.streaming("1 s", "2 s"));
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.getConfig().set("execution.checkpointing.interval", "1 s");
        env.getConfig().set("parallelism.default", "1");
        program.setup().forEach(env::executeSql);
        env.executeSql(program.statements().get(0).sql()).await(90, java.util.concurrent.TimeUnit.SECONDS);
        List<String> lines = new ArrayList<>();
        try (Stream<Path> files = Files.list(out)) {
            for (Path p : files.filter(f -> !f.getFileName().toString().startsWith(".")).toList()) {
                lines.addAll(Files.readAllLines(p));
            }
        }
        List<String> kettle = Files.readAllLines(EXAMPLES.resolve("sequence/kettle/generated.txt")).stream().skip(1)
                .map(l -> l.substring(0, l.lastIndexOf('|'))).toList();
        assertEquals(kettle, lines);
    }

    private static JobClient startWindow(Path in, Path out, String window) throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("window/window.ktr"),
                Map.of("INPUT_DIR", in.toString(), "OUTPUT_DIR", out.toString()),
                new io.github.rmansoor.ktra.compiler.CompileOptions(null, false, Map.of("Totals", window)));
        SqlProgram program = SqlBackend.lower(r.planOrThrow(), Dialect.FLINK, LowerOptions.streaming("1 s", "2 s"));
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.getConfig().set("execution.checkpointing.interval", "1 s");
        env.getConfig().set("parallelism.default", "1");
        program.setup().forEach(env::executeSql);
        return env.executeSql(program.statements().get(0).sql()).getJobClient().orElseThrow();
    }

    /**
     * Event time from the CSV field 'at', windows of 10 seconds, a delay of 2 seconds (CWDI-426). A window is written
     * once the watermark (the latest time seen minus the delay) passes its end. A row that comes after its window was
     * written is dropped, as Flink does.
     */
    @Test
    void eventTimeWindowsGiveOneRowPerKindAndWindowAndDropLateRows(@TempDir Path dir) throws Exception {
        Path in = Files.createDirectories(dir.resolve("in"));
        Path out = dir.resolve("out");
        Files.writeString(in.resolve("file1.csv"), "at,kind,amount\n"
                + "2024-03-01 10:00:01,a,5\n2024-03-01 10:00:03,a,7\n2024-03-01 10:00:04,b,1\n"
                + "2024-03-01 10:00:06,c,-4\n2024-03-01 10:00:12,a,2\n");
        JobClient job = startWindow(in, out, "10 s,time=at,delay=2 s");
        try {
            List<List<String>> first = List.of(
                    List.of("a", "2024/03/01 10:00:00.000", "2024/03/01 10:00:10.000", "12.0", "2"),
                    List.of("b", "2024/03/01 10:00:00.000", "2024/03/01 10:00:10.000", "1.0", "1"));
            assertEquals(first, await(out, 2), "the first window, when the watermark passes 10:00:10");

            // 10:00:05 is late: its window is written. 10:00:25 moves the watermark past 10:00:20.
            Files.writeString(in.resolve("file2.csv"), "at,kind,amount\n"
                    + "2024-03-01 10:00:05,a,100\n2024-03-01 10:00:25,b,3\n");
            List<List<String>> all = new java.util.ArrayList<>(first);
            all.add(List.of("a", "2024/03/01 10:00:10.000", "2024/03/01 10:00:20.000", "2.0", "1"));
            all.sort(Comparator.comparing(Object::toString));
            assertEquals(all, await(out, 3), "the late row is dropped; the second window has only 10:00:12");
        } catch (AssertionError | Exception e) {
            fail("Streaming run failed: " + e, e);
        } finally {
            job.cancel().get();
        }
    }

    /** Processing time: windows by the clock of the machine, so only the sums and the window length are checked. */
    @Test
    void processingTimeWindowsAddUpToTheInput(@TempDir Path dir) throws Exception {
        Path in = Files.createDirectories(dir.resolve("in"));
        Path out = dir.resolve("out");
        Files.writeString(in.resolve("file1.csv"), "at,kind,amount\n"
                + "2024-03-01 10:00:01,a,5\n2024-03-01 10:00:03,a,7\n2024-03-01 10:00:04,b,1\n");
        JobClient job = startWindow(in, out, "2 s");
        try {
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
            List<List<String>> rows = committed(out);
            while (total(rows) < 13.0 && System.nanoTime() < deadline) {
                Thread.sleep(500);
                rows = committed(out);
            }
            assertEquals(13.0, total(rows), "all amounts arrive: " + rows);
            for (List<String> row : rows) {
                java.time.format.DateTimeFormatter f = java.time.format.DateTimeFormatter.ofPattern(
                        "yyyy/MM/dd HH:mm:ss.SSS");
                long ms = java.time.Duration.between(java.time.LocalDateTime.parse(row.get(1), f),
                        java.time.LocalDateTime.parse(row.get(2), f)).toMillis();
                assertEquals(2000, ms, "a window is 2 seconds: " + row);
            }
        } catch (AssertionError | Exception e) {
            fail("Streaming run failed: " + e, e);
        } finally {
            job.cancel().get();
        }
    }

    private static double total(List<List<String>> rows) {
        return rows.stream().mapToDouble(r -> Double.parseDouble(r.get(3))).sum();
    }
}
