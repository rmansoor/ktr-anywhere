// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TargetStoreTest {

    private record Result(int code, String out, String err) {
    }

    private static Result cli(String... args) {
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        ByteArrayOutputStream e = new ByteArrayOutputStream();
        int code = new Cli(new PrintStream(o, true, StandardCharsets.UTF_8),
                new PrintStream(e, true, StandardCharsets.UTF_8)).run(args);
        return new Result(code, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8));
    }

    private static TargetStore.Target databricks(String name, Map<String, String> extra) {
        Map<String, String> o = new java.util.HashMap<>(Map.of("host", "https://dbc-1.cloud.databricks.com",
                "warehouse", "wh1", "token-ref", "file:/secure/token"));
        o.putAll(extra);
        return new TargetStore.Target(name, TargetStore.Kind.DATABRICKS, o);
    }

    @Test
    void targetsSurviveAFileRoundTripAndTheFileIsPrivate(@TempDir Path dir) throws Exception {
        TargetStore store = new TargetStore(dir.resolve("t.json"));
        store.put(databricks("Databricks prod", Map.of()), false);
        store.put(new TargetStore.Target("Flink local", TargetStore.Kind.FLINK,
                Map.of("gateway", "http://127.0.0.1:8083", "mode", "streaming", "checkpoint-interval", "30 s")), false);
        Map<String, TargetStore.Target> all = new TargetStore(dir.resolve("t.json")).load();
        assertEquals(Set.of("Databricks prod", "Flink local"), all.keySet());
        assertEquals("wh1", all.get("Databricks prod").options().get("warehouse"));
        assertEquals(TargetStore.Kind.FLINK, all.get("Flink local").kind());
        if (Files.getFileStore(dir).supportsFileAttributeView("posix")) {
            assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
                    Files.getPosixFilePermissions(dir.resolve("t.json")));
        }
        assertTrue(store.remove("Flink local"));
        assertFalse(store.remove("Flink local"));
        assertEquals(Set.of("Databricks prod"), store.load().keySet());
    }

    @Test
    void badTargetsAreRefusedWithTheReason(@TempDir Path dir) {
        TargetStore store = new TargetStore(dir.resolve("t.json"));
        assertThrows(IllegalArgumentException.class, () -> store.put(databricks("a/b", Map.of()), false));
        assertThrows(IllegalArgumentException.class, () -> store.put(databricks(" lead", Map.of()), false));
        IllegalArgumentException secret = assertThrows(IllegalArgumentException.class,
                () -> store.put(databricks("x", Map.of("token-ref", "dapi12345")), false));
        assertFalse(secret.getMessage().contains("dapi12345"), secret.getMessage());
        assertThrows(IllegalArgumentException.class,
                () -> store.put(databricks("x", Map.of("host", "http://plain.example.com")), false));
        IllegalArgumentException unknown = assertThrows(IllegalArgumentException.class,
                () -> store.put(databricks("x", Map.of("gateway", "https://g")), false));
        assertTrue(unknown.getMessage().contains("--gateway") && unknown.getMessage().contains("host"),
                unknown.getMessage());
        assertThrows(IllegalArgumentException.class, () -> store.put(new TargetStore.Target("f",
                TargetStore.Kind.FLINK, Map.of("gateway", "https://g.example.com", "mode", "fast")), false));
        assertThrows(IllegalArgumentException.class, () -> store.put(new TargetStore.Target("f",
                TargetStore.Kind.FLINK, Map.of("gateway", "https://g.example.com", "checkpoint-interval", "soon")),
                false));
        assertThrows(IllegalArgumentException.class, () -> store.put(databricks("x",
                Map.of("timeout-minutes", "0")), false));
        assertFalse(Files.exists(dir.resolve("t.json")), "nothing is written when a target is refused");
    }

    @Test
    void anExistingTargetIsReplacedOnlyOnRequest(@TempDir Path dir) throws Exception {
        TargetStore store = new TargetStore(dir.resolve("t.json"));
        store.put(databricks("p", Map.of()), false);
        assertThrows(IllegalArgumentException.class, () -> store.put(databricks("p", Map.of()), false));
        store.put(databricks("p", Map.of("warehouse", "wh2")), true);
        assertEquals("wh2", store.load().get("p").options().get("warehouse"));
    }

    @Test
    void theFileLocationFollowsTheEnvironment() {
        assertEquals(Path.of("/x/y.json"), TargetStore.resolve("/x/y.json", Map.of("KTRA_TARGETS", "/z.json")));
        assertEquals(Path.of("/z.json"), TargetStore.resolve(null, Map.of("KTRA_TARGETS", "/z.json")));
        assertEquals(Path.of("/kh/.kettle/ktra-targets.json"), TargetStore.resolve(null, Map.of("KETTLE_HOME", "/kh")));
    }

    @Test
    void theTargetCommandsAddListShowAndRemove(@TempDir Path dir) {
        String f = dir.resolve("t.json").toString();
        Result add = cli("target", "add", "Databricks prod", "--kind", "databricks", "--host",
                "https://dbc-1.cloud.databricks.com", "--warehouse", "wh1", "--token-ref", "env:TOKEN", "--targets", f);
        assertEquals(0, add.code(), add.err());
        assertEquals(1, cli("target", "add", "Databricks prod", "--kind", "databricks", "--host",
                "https://dbc-1.cloud.databricks.com", "--warehouse", "wh1", "--targets", f).code());
        Result list = cli("target", "list", "--targets", f);
        assertTrue(list.out().contains("Databricks prod  databricks  https://dbc-1.cloud.databricks.com"), list.out());
        Result json = cli("target", "list", "--json", "true", "--targets", f);
        assertTrue(json.out().contains("\"name\":\"Databricks prod\"") && json.out().contains("\"kind\":\"databricks\""),
                json.out());
        Result show = cli("target", "show", "Databricks prod", "--targets", f);
        assertTrue(show.out().contains("--warehouse wh1"), show.out());
        assertEquals(2, cli("target", "add", "x", "--targets", f).code(), "the kind is required");
        assertEquals(0, cli("target", "remove", "Databricks prod", "--targets", f).code());
        assertEquals(1, cli("target", "remove", "Databricks prod", "--targets", f).code());
    }

    @Test
    void runUsesTheSavedTargetAndTheParametersFile(@TempDir Path dir) throws Exception {
        String f = dir.resolve("t.json").toString();
        assertEquals(0, cli("target", "add", "F", "--kind", "flink", "--gateway", "https://flink.example.com:8083",
                "--mode", "streaming", "--targets", f).code());
        // A Sort cannot stream, so the run stops before it connects. That shows the saved mode was used.
        Result r = cli("run", "../examples/orders/orders.ktr", "--target-name", "F", "--targets", f);
        assertEquals(1, r.code());
        assertTrue(r.err().contains("cannot run in streaming mode") && r.err().contains("[Sort]"), r.err());
        // An option on the command line wins over the saved one.
        Result missing = cli("run", "../examples/orders/orders.ktr", "--target-name", "nope", "--targets", f);
        assertEquals(2, missing.code());
        assertTrue(missing.err().contains("no target named 'nope'"), missing.err());
        Result wrongKind = cli("run", "../examples/orders/orders.ktr", "--target-name", "F", "--targets", f,
                "--target", "databricks");
        assertEquals(2, wrongKind.code());
        // Parameters come from the file, and -P wins.
        Path params = dir.resolve("p.properties");
        Files.writeString(params, "OUTPUT_DIR=/Volumes/c/s/v/from-file\nINPUT_DIR=/Volumes/c/s/v/in\n");
        Result sql = cli("sql", "../examples/orders/orders.ktr", "--params-file", params.toString(), "-P",
                "INPUT_DIR=/Volumes/c/s/v/from-p");
        assertEquals(0, sql.code(), sql.err());
        assertTrue(sql.out().contains("/Volumes/c/s/v/from-file/customer_totals"), sql.out());
        assertTrue(sql.out().contains("/Volumes/c/s/v/from-p/orders.csv"), sql.out());
    }
}
