// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LoggingBuffer;
import org.pentaho.di.trans.TransMeta;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The launcher starts the real ktra command line with the saved target and the parameters file. */
class RunLauncherTest {

    @BeforeAll
    static void logs() {
        KettleLogStore.init();
    }

    @Test
    void parametersAreWrittenToAPrivateFile() throws Exception {
        Path f = RunLauncher.writeParameters(Map.of("A", "1", "PASSWORD", "s3cret=x"));
        try {
            String text = Files.readString(f, StandardCharsets.UTF_8);
            assertTrue(text.contains("A=1") && text.contains("PASSWORD=s3cret\\=x"), text);
            if (Files.getFileStore(f).supportsFileAttributeView("posix")) {
                assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
                        Files.getPosixFilePermissions(f));
            }
        } finally {
            Files.deleteIfExists(f);
        }
    }

    @Test
    void aRunStartsKtraWithTheTargetAndReportsTheResult(@TempDir Path dir) throws Exception {
        // A Flink target on a port where nothing listens: ktra starts, reads the target, compiles, and fails to
        // connect. That is enough to show the whole chain from Spoon to the command line.
        Path targets = dir.resolve("targets.json");
        Files.writeString(targets, "{\"version\":1,\"targets\":{\"Flink nowhere\":{\"kind\":\"flink\","
                + "\"options\":{\"gateway\":\"http://127.0.0.1:1\"}}}}");
        System.setProperty("KTRA_TARGETS", targets.toString());
        try {
            Path examples = Path.of(System.getProperty("ktra.examples"));
            TransMeta tm = new TransMeta();
            tm.setFilename(examples.resolve("orders/orders.ktr").toString());
            tm.setName("orders");
            LogChannel log = new LogChannel("ktra-test");
            new RunLauncher().launch(tm, new Targets.Target("Flink nowhere", Targets.Kind.FLINK, Map.of()),
                    Map.of("OUTPUT_DIR", dir.resolve("out").toString()), log);
            int exit = RunLauncher.lastRun.get(120, TimeUnit.SECONDS);
            assertEquals(1, exit, "it cannot reach the gateway");
            LoggingBuffer buffer = KettleLogStore.getAppender();
            String text = buffer.getBuffer(log.getLogChannelId(), false).toString();
            assertTrue(text.contains("Running " + tm.getFilename() + " on Flink target 'Flink nowhere'"), text);
            assertTrue(text.contains("ktra: failed (exit code 1)"), text);
            assertTrue(text.contains("Cannot connect to http://127.0.0.1:1"), "the reason is shown: " + text);
            assertTrue(text.contains("/out/customer_totals"), "the parameter from the file was used: " + text);
            try (var tmp = Files.list(Path.of(System.getProperty("java.io.tmpdir")))) {
                assertFalse(tmp.anyMatch(p -> p.getFileName().toString().startsWith("ktra-params")
                        && p.toFile().lastModified() > System.currentTimeMillis() - 60_000),
                        "the parameters file is deleted after the run");
            }
        } finally {
            System.clearProperty("KTRA_TARGETS");
        }
    }
}
