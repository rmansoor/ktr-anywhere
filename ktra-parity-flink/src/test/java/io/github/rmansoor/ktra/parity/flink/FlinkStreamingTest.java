package io.github.rmansoor.ktra.parity.flink;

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
}
