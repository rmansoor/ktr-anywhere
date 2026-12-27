// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Lists and stops the jobs of a streaming run, through the same gateway. */
public final class JobControl {

    private final GatewayClient client;

    public JobControl(GatewayClient client) {
        this.client = client;
    }

    /** One row per job: id, name, status, start time. */
    public List<List<String>> jobs() throws IOException, InterruptedException {
        return statement("SHOW JOBS");
    }

    /** Stops a job. With a savepoint, Flink writes its state first. That needs state.savepoints.dir on the cluster. */
    public List<List<String>> stop(String jobId, boolean withSavepoint) throws IOException, InterruptedException {
        if (jobId == null || !jobId.matches("[0-9a-fA-F]{32}")) {
            throw new IllegalArgumentException("A job id is 32 hexadecimal characters");
        }
        return statement("STOP JOB '" + jobId + "'" + (withSavepoint ? " WITH SAVEPOINT" : ""));
    }

    private List<List<String>> statement(String sql) throws IOException, InterruptedException {
        String session = client.openSession(Map.of());
        try {
            String op = client.submit(session, sql);
            long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
            GatewayClient.State s;
            while (!(s = client.status(session, op)).isTerminal()) {
                if (System.nanoTime() > deadline) {
                    throw new IOException("The gateway did not answer in time");
                }
                Thread.sleep(300);
            }
            if (s != GatewayClient.State.FINISHED) {
                throw new IOException(client.errorOf(session, op));
            }
            return client.rows(session, op);
        } finally {
            try {
                client.closeSession(session);
            } catch (IOException ignored) {
                // The session ends by itself after its idle timeout.
            }
        }
    }
}
