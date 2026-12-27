// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlProgram;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Runs the statements of a program on a SQL warehouse, one after the other, and follows each to its end. */
public final class ProgramRunner {

    /** Receives progress. All methods have empty defaults. */
    public interface Listener {
        default void submitted(String sinkId, String statementId) {
        }

        default void state(String sinkId, StatementClient.State state) {
        }
    }

    public record SinkResult(String sinkId, String statementId, StatementClient.State state, String error) {
    }

    public record Result(boolean succeeded, List<SinkResult> sinks) {
    }

    private final StatementClient client;
    private final Duration pollInterval;
    private final Duration timeout;
    private final AtomicBoolean cancelRequested = new AtomicBoolean();
    private final AtomicReference<String> current = new AtomicReference<>();

    public ProgramRunner(StatementClient client, Duration pollInterval, Duration timeout) {
        this.client = client;
        this.pollInterval = pollInterval;
        this.timeout = timeout;
    }

    /** Stops the running statement and skips the rest. Safe to call from another thread. */
    public void cancel() throws IOException {
        cancelRequested.set(true);
        String id = current.get();
        if (id != null) {
            client.cancel(id);
        }
    }

    public Result run(SqlProgram program, Listener listener) throws IOException, InterruptedException {
        if (program.dialect() != Dialect.DATABRICKS || !program.setup().isEmpty()) {
            throw new IllegalArgumentException("Only the DATABRICKS dialect can run on a SQL warehouse");
        }
        List<SinkResult> results = new ArrayList<>();
        boolean ok = true;
        for (SqlProgram.SinkStatement st : program.statements()) {
            if (cancelRequested.get()) {
                break;
            }
            StatementClient.Status s = client.submit(st.sql());
            current.set(s.statementId());
            listener.submitted(st.sinkId(), s.statementId());
            long deadline = System.nanoTime() + timeout.toNanos();
            StatementClient.State last = null;
            while (true) {
                if (s.state() != last) {
                    last = s.state();
                    listener.state(st.sinkId(), last);
                }
                if (s.state().isTerminal()) {
                    break;
                }
                if (System.nanoTime() > deadline) {
                    client.cancel(s.statementId());
                    s = new StatementClient.Status(s.statementId(), StatementClient.State.CANCELED,
                            "Timed out after " + timeout);
                    listener.state(st.sinkId(), s.state());
                    break;
                }
                Thread.sleep(pollInterval.toMillis());
                s = client.status(s.statementId());
            }
            current.set(null);
            results.add(new SinkResult(st.sinkId(), s.statementId(), s.state(), s.error()));
            if (s.state() != StatementClient.State.SUCCEEDED) {
                ok = false;
                break;
            }
        }
        return new Result(ok && !cancelRequested.get(), results);
    }
}
