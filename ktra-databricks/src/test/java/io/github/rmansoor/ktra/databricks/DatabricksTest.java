// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

import io.github.rmansoor.ktra.secret.Secret;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlProgram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabricksTest {

    private static SqlProgram program(String... sinks) {
        List<SqlProgram.SinkStatement> st = new ArrayList<>();
        for (String s : sinks) {
            st.add(new SqlProgram.SinkStatement(s, "INSERT OVERWRITE DIRECTORY '/Volumes/c/s/v/" + s + "' ..."));
        }
        return new SqlProgram(Dialect.DATABRICKS, List.of(), st, List.of());
    }

    private static StatementClient client(FakeWorkspace ws, Auth auth) {
        return new StatementClient(ws.uri(), auth, "wh-123");
    }

    @Test
    void runsEachSinkAndSendsTheBearerToken() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ProgramRunner runner = new ProgramRunner(client(ws, () -> Secret.of("tok-abc")),
                    Duration.ofMillis(5), Duration.ofSeconds(10));
            List<String> events = new ArrayList<>();
            ProgramRunner.Result r = runner.run(program("a", "b"), new ProgramRunner.Listener() {
                @Override
                public void submitted(String sinkId, String statementId) {
                    events.add("submitted " + sinkId + " " + statementId);
                }

                @Override
                public void state(String sinkId, StatementClient.State state) {
                    events.add(sinkId + " " + state);
                }
            });
            assertTrue(r.succeeded());
            assertEquals(2, r.sinks().size());
            assertEquals(List.of("submitted a st1", "a RUNNING", "a SUCCEEDED", "submitted b st2", "b RUNNING",
                    "b SUCCEEDED"), events);
            assertTrue(ws.calls.stream().allMatch(c -> "Bearer tok-abc".equals(c.authorization())));
            FakeWorkspace.Call submit = ws.calls.get(0);
            assertEquals("POST", submit.method());
            assertTrue(submit.body().contains("\"warehouse_id\":\"wh-123\""), submit.body());
            assertTrue(submit.body().contains("\"wait_timeout\":\"0s\""), submit.body());
        }
    }

    @Test
    void aFailedStatementStopsTheRunAndReportsTheError() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ws.states = n -> n == 0 ? "PENDING" : "FAILED";
            ProgramRunner runner = new ProgramRunner(client(ws, () -> Secret.of("t")), Duration.ofMillis(5),
                    Duration.ofSeconds(10));
            ProgramRunner.Result r = runner.run(program("a", "b"), new ProgramRunner.Listener() { });
            assertFalse(r.succeeded());
            assertEquals(1, r.sinks().size(), "the second sink must not run after a failure");
            assertEquals(StatementClient.State.FAILED, r.sinks().get(0).state());
            assertTrue(r.sinks().get(0).error().contains("syntax error"), r.sinks().get(0).error());
        }
    }

    @Test
    void aStatementThatRunsTooLongIsCancelled() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ws.states = n -> "RUNNING";
            ProgramRunner runner = new ProgramRunner(client(ws, () -> Secret.of("t")), Duration.ofMillis(5),
                    Duration.ofMillis(60));
            ProgramRunner.Result r = runner.run(program("a"), new ProgramRunner.Listener() { });
            assertFalse(r.succeeded());
            assertEquals(StatementClient.State.CANCELED, r.sinks().get(0).state());
            assertTrue(ws.calls.stream().anyMatch(c -> c.path().endsWith("/cancel")));
        }
    }

    @Test
    void oauthExchangesTheClientSecretForATokenAndCachesIt(@TempDir Path dir) throws Exception {
        Path secret = dir.resolve("secret");
        Files.writeString(secret, "client-secret-value\n");
        try (FakeWorkspace ws = new FakeWorkspace()) {
            Auth auth = Auth.oauthM2m(ws.uri(), "app-id", new Secret.Ref("file:" + secret));
            ProgramRunner runner = new ProgramRunner(client(ws, auth), Duration.ofMillis(5), Duration.ofSeconds(10));
            assertTrue(runner.run(program("a"), new ProgramRunner.Listener() { }).succeeded());
            assertEquals(1, ws.calls.stream().filter(c -> c.path().equals("/oidc/v1/token")).count());
            assertTrue(ws.calls.stream().filter(c -> c.path().startsWith("/api/"))
                    .allMatch(c -> "Bearer oauth-token-1".equals(c.authorization())));
        }
    }

    @Test
    void credentialsDoNotAppearInStringForms(@TempDir Path dir) throws Exception {
        Secret s = Secret.of("super-secret");
        assertFalse(s.toString().contains("super-secret"));
        try (FakeWorkspace ws = new FakeWorkspace()) {
            StatementClient c = client(ws, () -> s);
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> c.status("bad id!"));
            assertFalse(String.valueOf(e.getMessage()).contains("super-secret"));
        }
        IllegalArgumentException bad = assertThrows(IllegalArgumentException.class,
                () -> new Secret.Ref("dapi-literal-token-123"));
        assertFalse(bad.getMessage().contains("dapi-literal-token-123"));
    }

    @Test
    void onlyHttpsWorkspacesAreAccepted() {
        assertThrows(IllegalArgumentException.class,
                () -> new StatementClient(URI.create("http://example.com"), () -> Secret.of("t"), "w"));
        assertThrows(IllegalArgumentException.class,
                () -> new StatementClient(URI.create("https://user:pw@example.com"), () -> Secret.of("t"), "w"));
        assertThrows(IllegalArgumentException.class,
                () -> new StatementClient(URI.create("https://example.com/path?x=1"), () -> Secret.of("t"), "w"));
        new StatementClient(URI.create("https://dbc-1234.cloud.databricks.com"), () -> Secret.of("t"), "w");
    }

    @Test
    void theSparkDialectIsRefused() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ProgramRunner runner = new ProgramRunner(client(ws, () -> Secret.of("t")), Duration.ofMillis(5),
                    Duration.ofSeconds(1));
            SqlProgram oss = new SqlProgram(Dialect.SPARK, List.of("CREATE VIEW x"), List.of(), List.of());
            assertThrows(IllegalArgumentException.class, () -> runner.run(oss, new ProgramRunner.Listener() { }));
        }
    }
}
