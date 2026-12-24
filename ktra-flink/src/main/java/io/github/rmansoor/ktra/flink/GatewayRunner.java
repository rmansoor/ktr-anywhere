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

    public record SinkResult(String sinkId, GatewayClient.State state, String error) {
    }

    public record Result(boolean succeeded, List<SinkResult> sinks) {
    }

    private final GatewayClient client;
    private final Map<String, String> sessionProperties = new LinkedHashMap<>();
    private final Duration pollInterval;
    private final Duration timeout;

    /**
     * @param extraProperties Flink options for the session, such as {@code parallelism.default}. They are applied after
     *                        the batch settings, so they can change them
     */
    public GatewayRunner(GatewayClient client, Map<String, String> extraProperties, Duration pollInterval,
                         Duration timeout) {
        this.client = client;
        this.sessionProperties.put("execution.runtime-mode", "batch");
        this.sessionProperties.put("table.dml-sync", "true");
        this.sessionProperties.putAll(extraProperties);
        this.pollInterval = pollInterval;
        this.timeout = timeout;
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
                return new SinkResult(sinkId, s, s == GatewayClient.State.ERROR ? client.errorOf(session, op) : null);
            }
            if (System.nanoTime() > deadline) {
                client.cancel(session, op);
                listener.state(sinkId, GatewayClient.State.CANCELED);
                return new SinkResult(sinkId, GatewayClient.State.CANCELED, "Timed out after " + timeout);
            }
            Thread.sleep(pollInterval.toMillis());
        }
    }
}
