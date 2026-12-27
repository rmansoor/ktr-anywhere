// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink;

import io.github.rmansoor.ktra.secret.Secret;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlProgram;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GatewayTest {

    private static SqlProgram program() {
        return new SqlProgram(Dialect.FLINK, List.of("CREATE TEMPORARY TABLE a (x INT)"),
                List.of(new SqlProgram.SinkStatement("out1", "INSERT OVERWRITE a SELECT 1"),
                        new SqlProgram.SinkStatement("out2", "INSERT OVERWRITE a SELECT 2")), List.of());
    }

    private static GatewayRunner runner(FakeGateway gw, Duration timeout) {
        return new GatewayRunner(new GatewayClient(gw.uri(), null, false), Map.of("parallelism.default", "2"),
                Duration.ofMillis(5), timeout);
    }

    @Test
    void runsSetupAndEverySinkInOneBatchSession() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            List<String> events = new ArrayList<>();
            GatewayRunner.Result r = runner(gw, Duration.ofSeconds(10)).run(program(), new GatewayRunner.Listener() {
                @Override
                public void state(String sinkId, GatewayClient.State state) {
                    events.add(sinkId + " " + state);
                }
            });
            assertTrue(r.succeeded());
            assertEquals(List.of("(setup) RUNNING", "(setup) FINISHED", "out1 RUNNING", "out1 FINISHED",
                    "out2 RUNNING", "out2 FINISHED"), events);
            FakeGateway.Call open = gw.calls.get(0);
            assertEquals("/v3/sessions", open.path());
            assertTrue(open.body().contains("\"execution.runtime-mode\":\"batch\""), open.body());
            assertTrue(open.body().contains("\"table.dml-sync\":\"true\""), open.body());
            assertTrue(open.body().contains("\"parallelism.default\":\"2\""), open.body());
            assertEquals(1, gw.calls.stream().filter(c -> c.path().equals("/v3/sessions")).count());
            assertTrue(gw.calls.get(gw.calls.size() - 1).method().equals("DELETE"), "the session must be closed");
        }
    }

    @Test
    void aFailedStatementStopsTheRunReportsTheCauseAndClosesTheSession() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            gw.script = sql -> n -> sql.contains("SELECT 1") ? "ERROR" : n == 0 ? "RUNNING" : "FINISHED";
            GatewayRunner.Result r = runner(gw, Duration.ofSeconds(10)).run(program(), new GatewayRunner.Listener() { });
            assertFalse(r.succeeded());
            assertEquals(1, r.sinks().size(), "the second sink must not run");
            assertEquals(GatewayClient.State.ERROR, r.sinks().get(0).state());
            assertEquals("Column 'nope' not found", r.sinks().get(0).error());
            assertEquals("DELETE", gw.calls.get(gw.calls.size() - 1).method());
        }
    }

    @Test
    void aStatementThatRunsTooLongIsCancelled() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            gw.script = sql -> n -> "RUNNING";
            GatewayRunner.Result r = runner(gw, Duration.ofMillis(60)).run(program(), new GatewayRunner.Listener() { });
            assertFalse(r.succeeded());
            assertEquals(GatewayClient.State.CANCELED, r.sinks().get(0).state());
            assertTrue(gw.calls.stream().anyMatch(c -> c.path().endsWith("/cancel")));
        }
    }

    @Test
    void theBearerTokenIsSentOnlyWhenGivenAndNeverShown() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            GatewayRunner withToken = new GatewayRunner(
                    new GatewayClient(gw.uri(), () -> Secret.of("tok-xyz"), false), Map.of(), Duration.ofMillis(5),
                    Duration.ofSeconds(10));
            assertTrue(withToken.run(program(), new GatewayRunner.Listener() { }).succeeded());
            assertTrue(gw.calls.stream().allMatch(c -> "Bearer tok-xyz".equals(c.authorization())));
        }
        try (FakeGateway gw = new FakeGateway()) {
            assertTrue(runner(gw, Duration.ofSeconds(10)).run(program(), new GatewayRunner.Listener() { }).succeeded());
            assertTrue(gw.calls.stream().allMatch(c -> c.authorization() == null));
        }
    }

    @Test
    void theGatewayUrlRulesProtectAgainstPlainTextAndOddUrls() {
        new GatewayClient(URI.create("https://flink.example.com:8083"), null, false);
        new GatewayClient(URI.create("http://127.0.0.1:8083"), null, false);
        new GatewayClient(URI.create("http://flink.internal:8083"), null, true);
        assertThrows(IllegalArgumentException.class,
                () -> new GatewayClient(URI.create("http://flink.example.com:8083"), null, false));
        assertThrows(IllegalArgumentException.class,
                () -> new GatewayClient(URI.create("https://user:pw@flink.example.com"), null, false));
        assertThrows(IllegalArgumentException.class,
                () -> new GatewayClient(URI.create("https://flink.example.com/path?x=1"), null, false));
    }

    @Test
    void theDeepestCauseIsTheErrorText() {
        assertEquals("Column 'a' not found", GatewayClient.shorten(
                "Exception on server side:\nx.Y: outer\n\tat a.B(B.java:1)\nCaused by: p.Q: Column 'a' not found\n"));
        assertEquals("plain message", GatewayClient.shorten("plain message\nmore"));
    }

    @Test
    void theSparkDialectIsRefused() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            SqlProgram spark = new SqlProgram(Dialect.SPARK, List.of(), List.of(), List.of());
            assertThrows(IllegalArgumentException.class,
                    () -> runner(gw, Duration.ofSeconds(1)).run(spark, new GatewayRunner.Listener() { }));
        }
    }

    @Test
    void aStreamingRunDoesNotWaitAndReportsTheJobIds() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            GatewayRunner streaming = new GatewayRunner(new GatewayClient(gw.uri(), null, false), Map.of(),
                    Duration.ofMillis(5), Duration.ofSeconds(10), "30 s");
            GatewayRunner.Result r = streaming.run(program(), new GatewayRunner.Listener() { });
            assertTrue(r.succeeded());
            assertEquals(List.of("0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdef"),
                    r.sinks().stream().map(GatewayRunner.SinkResult::jobId).toList());
            String open = gw.calls.get(0).body();
            assertTrue(open.contains("\"execution.runtime-mode\":\"streaming\""), open);
            assertTrue(open.contains("\"execution.checkpointing.interval\":\"30 s\""), open);
            assertFalse(open.contains("dml-sync"), "a streaming job must not be waited for: " + open);
        }
    }

    @Test
    void jobsAreListedAndStoppedWithAValidatedId() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            gw.resultRows = List.of(List.of("0123456789abcdef0123456789abcdef", "insert-into_x", "RUNNING", "t0"));
            JobControl control = new JobControl(new GatewayClient(gw.uri(), null, false));
            assertEquals(List.of(List.of("0123456789abcdef0123456789abcdef", "insert-into_x", "RUNNING", "t0")),
                    control.jobs());
            assertTrue(gw.calls.stream().anyMatch(c -> c.body().contains("SHOW JOBS")));
            control.stop("0123456789abcdef0123456789abcdef", true);
            assertTrue(gw.calls.stream().anyMatch(c -> c.body().contains(
                    "STOP JOB '0123456789abcdef0123456789abcdef' WITH SAVEPOINT")));
            assertThrows(IllegalArgumentException.class, () -> control.stop("1'; DROP TABLE x --", false));
        }
    }

    @Test
    void cancelStopsTheOperationInFlightAndSkipsTheRest() throws Exception {
        try (FakeGateway gw = new FakeGateway()) {
            gw.script = sql -> n -> sql.contains("SELECT 1") ? "RUNNING" : n == 0 ? "RUNNING" : "FINISHED";
            GatewayRunner r = runner(gw, Duration.ofSeconds(30));
            Thread t = new Thread(() -> {
                try {
                    Thread.sleep(150);
                } catch (InterruptedException ignored) {
                    // ignored
                }
                r.cancel();
            });
            t.start();
            gw.script = sql -> n -> sql.contains("SELECT 1") && n < 1000 && !gw.calls.stream()
                    .anyMatch(c -> c.path().endsWith("/cancel")) ? "RUNNING" : sql.contains("SELECT 1") ? "CANCELED"
                    : n == 0 ? "RUNNING" : "FINISHED";
            GatewayRunner.Result res = r.run(program(), new GatewayRunner.Listener() { });
            t.join();
            assertFalse(res.succeeded());
            assertTrue(gw.calls.stream().anyMatch(c -> c.path().endsWith("/cancel")));
            assertEquals(1, res.sinks().size(), "the second sink must not run after a cancel");
        }
    }

    @Test
    void anUnreachableGatewayIsNamedInTheError() {
        GatewayClient c = new GatewayClient(URI.create("http://127.0.0.1:1"), null, false);
        java.io.IOException e = assertThrows(java.io.IOException.class, () -> c.openSession(Map.of()));
        assertTrue(e.getMessage().startsWith("Cannot connect to http://127.0.0.1:1"), e.getMessage());
    }
}
