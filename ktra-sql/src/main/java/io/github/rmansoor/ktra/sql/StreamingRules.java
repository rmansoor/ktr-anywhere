// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;

import java.util.ArrayList;
import java.util.List;

/**
 * Decides which steps can run on an input that never ends. The first release streams row by row: a step that needs to
 * see all rows, or that has to keep changing an earlier result, is refused with the reason.
 */
public final class StreamingRules {

    private StreamingRules() {
    }

    /** ERROR diagnostics for steps that cannot stream, and notes for things to know. */
    public static List<Diagnostic> check(Plan plan) {
        List<Diagnostic> out = new ArrayList<>();
        for (Node n : plan.nodes()) {
            switch (n) {
                case Node.Sort s -> out.add(Diagnostic.error(n.id(), "Sort needs all rows before it can write the "
                        + "first one, and a stream has no end. Remove it, or run in batch mode"));
                case Node.Distinct d -> out.add(Diagnostic.error(n.id(), "Unique Rows has to remember every row it "
                        + "has seen, which never ends on a stream. Not supported in streaming mode"));
                case Node.GroupBy g -> out.add(g.window() == null
                        ? Diagnostic.error(n.id(), "Group By on a stream needs a window to know when a group is "
                        + "complete, and Kettle has no window setting. Give one with --window \"" + n.id()
                        + "=1 min\" (processing time) or --window \"" + n.id() + "=1 min,time=FIELD,delay=5 s\" "
                        + "(event time), or in the transformation's .ktra.json file")
                        : Diagnostic.info(n.id(), "Groups per tumbling window of " + g.window().size() + " by "
                        + (g.window().timeField() == null ? "processing time"
                        : "event time '" + g.window().timeField() + "', rows later than " + g.window().delay()
                        + " are dropped") + ". The output has " + g.window().startField() + " and "
                        + g.window().endField()));
                case Node.Join j -> {
                    if (j.joinType() == Node.JoinType.INNER) {
                        out.add(Diagnostic.warn(n.id(), "A join on two streams keeps the rows of both inputs in "
                                + "memory for as long as the job runs. Set table.exec.state.ttl on the cluster to "
                                + "limit it"));
                    } else {
                        out.add(Diagnostic.error(n.id(), "An outer join on streams changes rows it already sent, "
                                + "which an append-only file cannot hold. Use an inner join, or run in batch mode"));
                    }
                }
                case Node.CsvSource c -> out.add(Diagnostic.info(n.id(), "The file name '" + c.path() + "' is the "
                        + "directory that is watched. Each new file is read once, from its first line"));
                case Node.TableSource t -> out.add(Diagnostic.error(n.id(), "Table Input is not supported on Flink"));
                case Node.Sequence q -> out.add(Diagnostic.error(n.id(), "Add Sequence numbers rows in the order they "
                        + "arrive, which a stream spread over parallel tasks does not keep. Not supported in streaming "
                        + "mode"));
                case Node.TableSink t -> out.add(Diagnostic.error(n.id(), "Table Output is not supported on Flink"));
                case Node.UpsertSink u -> out.add(Diagnostic.error(n.id(), "Insert/Update is not supported on Flink"));
                case Node.DbLookup d -> out.add(Diagnostic.error(n.id(), "Database Lookup is not supported on Flink"));
                case Node.StreamLookup l -> out.add(Diagnostic.error(n.id(), "Stream Lookup reads all lookup rows "
                        + "before the first main row, and a stream has no end. Not supported in streaming mode"));
                case Node.KafkaSource k -> out.add(Diagnostic.info(n.id(), "Reads " + k.topics() + " as group '"
                        + k.groupId() + "'. Offsets are committed when a checkpoint completes, so after a restart a "
                        + "message can be read twice (at least once)"));
                case Node.KafkaSink k -> out.add(Diagnostic.info(n.id(), "Sends to topic '" + k.topic() + "'. With "
                        + "--kafka-delivery at-least-once (the default) a message can be sent twice after a restart. "
                        + "With exactly-once, a reader with isolation.level=read_committed sees each message once, "
                        + "after the checkpoint that commits it"));
                case Node.TextSink t -> out.add(Diagnostic.info(n.id(), "New part files are added to '" + t.path()
                        + "'. Nothing is overwritten, and a file appears once a checkpoint has completed"));
                default -> {
                }
            }
        }
        return out;
    }
}
