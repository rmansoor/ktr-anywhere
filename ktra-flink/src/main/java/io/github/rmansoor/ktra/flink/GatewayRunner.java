// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink;

import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlProgram;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs a Flink {@link SqlProgram} in one gateway session: the setup statements, then one insert for each sink. In
 * batch mode each insert waits for its job to finish, so a failure is reported for the sink that caused it.
 */
public final class GatewayRunner {

    /** Receives progress. All methods have empty defaults. */
    public interface Listener {
        default void submitted(String sinkId, String operation) {
        }

        default void state(String sinkId, GatewayClient.State state) {
        }
    }

    /** {@code jobId} is set for a streaming run, where the job goes on after the call returns. */
    public record SinkResult(String sinkId, GatewayClient.State state, String error, String jobId) {
    }

    public record Result(boolean succeeded, List<SinkResult> sinks) {
    }

    private final GatewayClient client;
    private final Map<String, String> sessionProperties = new LinkedHashMap<>();
    private final Duration pollInterval;
    private final Duration timeout;
    private final boolean streaming;
    private final java.util.concurrent.atomic.AtomicBoolean cancelRequested =
            new java.util.concurrent.atomic.AtomicBoolean();
    /** The session and operation in flight, as {session, operation}, or null. */
    private final java.util.concurrent.atomic.AtomicReference<String[]> current =
            new java.util.concurrent.atomic.AtomicReference<>();

    /**
     * @param extraProperties Flink options for the session, such as {@code parallelism.default}. They are applied after
     *                        the batch settings, so they can change them
     */
    public GatewayRunner(GatewayClient client, Map<String, String> extraProperties, Duration pollInterval,
                         Duration timeout) {
        this(client, extraProperties, pollInterval, timeout, null);
    }

    /**
     * @param checkpointInterval null for a batch run. For a streaming run, how often Flink checkpoints, such as
     *                           {@code 30 s}. Files written by the job become visible when a checkpoint completes
     */
    public GatewayRunner(GatewayClient client, Map<String, String> extraProperties, Duration pollInterval,
                         Duration timeout, String checkpointInterval) {
        this.client = client;
        this.streaming = checkpointInterval != null;
        if (streaming) {
            this.sessionProperties.put("execution.runtime-mode", "streaming");
            this.sessionProperties.put("execution.checkpointing.interval", checkpointInterval);
        } else {
            this.sessionProperties.put("execution.runtime-mode", "batch");
            this.sessionProperties.put("table.dml-sync", "true");
        }
        this.sessionProperties.putAll(extraProperties);
        this.pollInterval = pollInterval;
        this.timeout = timeout;
    }

    /**
     * Cancels the statement in flight and skips the rest. Safe to call from another thread. A streaming job that has
     * already been submitted keeps running: stop it with {@link JobControl#stop}.
     */
    public void cancel() {
        cancelRequested.set(true);
        String[] c = current.get();
        if (c != null) {
            try {
                client.cancel(c[0], c[1]);
            } catch (IOException ignored) {
                // Best effort.
            }
        }
    }

    public Result run(SqlProgram program, Listener listener) throws IOException, InterruptedException {
        if (program.dialect() != Dialect.FLINK) {
            throw new IllegalArgumentException("Only the FLINK dialect can run on a Flink cluster");
        }
        String session = client.openSession(sessionProperties);
        List<SinkResult> results = new ArrayList<>();
        try {
            for (String setup : program.setup()) {
                SinkResult r = execute("(setup)", session, setup, listener);
                if (r.state() != GatewayClient.State.FINISHED) {
                    return new Result(false, List.of(r));
                }
            }
            for (SqlProgram.SinkStatement st : program.statements()) {
                if (cancelRequested.get()) {
                    return new Result(false, results);
                }
                SinkResult r = execute(st.sinkId(), session, st.sql(), listener);
                results.add(r);
                if (r.state() != GatewayClient.State.FINISHED) {
                    return new Result(false, results);
                }
            }
            return new Result(true, results);
        } finally {
            try {
                client.closeSession(session);
            } catch (IOException ignored) {
                // The session ends by itself after its idle timeout.
            }
        }
    }

    private SinkResult execute(String sinkId, String session, String sql, Listener listener)
            throws IOException, InterruptedException {
        String op = client.submit(session, sql);
        current.set(new String[] {session, op});
        listener.submitted(sinkId, op);
        long deadline = System.nanoTime() + timeout.toNanos();
        GatewayClient.State last = null;
        while (true) {
            GatewayClient.State s = client.status(session, op);
            if (s != last) {
                last = s;
                listener.state(sinkId, s);
            }
            if (s.isTerminal()) {
                current.set(null);
                String job = streaming && s == GatewayClient.State.FINISHED && !sinkId.equals("(setup)")
                        ? client.jobId(session, op) : null;
                return new SinkResult(sinkId, s, s == GatewayClient.State.ERROR ? client.errorOf(session, op) : null,
                        job);
            }
            if (System.nanoTime() > deadline) {
                client.cancel(session, op);
                listener.state(sinkId, GatewayClient.State.CANCELED);
                return new SinkResult(sinkId, GatewayClient.State.CANCELED, "Timed out after " + timeout, null);
            }
            Thread.sleep(pollInterval.toMillis());
        }
    }
}
