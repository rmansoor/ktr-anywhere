// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.ir.PlanException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Event time for windowed Group By steps on Flink. The source table gets a watermark on its time column, and that
 * column travels, under the name {@link #COLUMN}, through the steps between the source and the Group By. Those steps
 * may only work row by row, so the column stays a time attribute. Text outputs and Concat Fields leave it out.
 *
 * @param field the source field the time comes from (a date field of a CSV source, or the Kafka timestamp field)
 * @param delay how late a row may come, such as {@code 5 s}
 */
record EventTime(String field, String delay) {

    /** The time column as it travels through the steps. */
    static final String COLUMN = "__ktra_rt";

    /** True for a column ktra adds for its own use, which is never written. */
    static boolean hidden(String name) {
        return name.startsWith("__ktra_");
    }

    /** What the event-time windows of a plan need. */
    record Setup(Map<String, EventTime> sources, Map<String, List<Field>> schemas) {
    }

    /**
     * The watermark for each source that feeds an event-time window, and the schemas with the time column added to the
     * source and to every step on the way to the Group By. Refuses what cannot work, by name.
     */
    static Setup of(Plan plan, Map<String, List<Field>> schemas) {
        Map<String, EventTime> sources = new LinkedHashMap<>();
        Map<String, List<Field>> out = new LinkedHashMap<>(schemas);
        Set<String> carrying = new HashSet<>();
        for (Node n : plan.nodes()) {
            if (!(n instanceof Node.GroupBy g) || g.window() == null || g.window().timeField() == null) {
                continue;
            }
            String time = g.window().timeField();
            Set<String> path = upstream(plan, g.id());
            List<Node> found = path.stream().map(plan::node)
                    .filter(x -> x instanceof Node.CsvSource || x instanceof Node.KafkaSource
                            || x instanceof Node.TableSource).toList();
            if (found.size() != 1) {
                throw new PlanException(g.id() + ": an event-time window needs exactly one input step before it, "
                        + "found " + found.size());
            }
            Node source = found.get(0);
            boolean ok = switch (source) {
                case Node.CsvSource c -> c.fields().stream()
                        .anyMatch(f -> f.name().equals(time) && f.type() == DataType.DATE);
                case Node.KafkaSource k -> k.fields().stream()
                        .anyMatch(f -> f.name().equals(time) && f.column() == Node.KafkaColumn.TIMESTAMP);
                default -> false;
            };
            if (!ok) {
                throw new PlanException(g.id() + ": the window's time field '" + time + "' must be a date field of the "
                        + "CSV or text file input '" + source.id() + "', or the timestamp field of a Kafka Consumer");
            }
            for (String id : path) {
                Node step = plan.node(id);
                if (step == source) {
                    continue;
                }
                boolean rowByRow = step instanceof Node.Filter || step instanceof Node.Select
                        || step instanceof Node.Calculator || step instanceof Node.Rewrite
                        || step instanceof Node.Switch || step instanceof Node.Concat;
                if (!rowByRow) {
                    throw new PlanException(g.id() + ": between the input and an event-time window only row-by-row "
                            + "steps are supported (filter, select, calculations, string and value steps, switch, "
                            + "concat). '" + id + "' is not one");
                }
            }
            EventTime et = new EventTime(time, g.window().delay());
            EventTime before = sources.putIfAbsent(source.id(), et);
            if (before != null && !before.equals(et)) {
                throw new PlanException(source.id() + ": two event-time windows read it with different time fields "
                        + "or delays. A source has one watermark");
            }
            carrying.add(source.id());
            carrying.addAll(path);
        }
        for (String id : carrying) {
            List<Field> fields = new ArrayList<>(out.get(id));
            fields.add(new Field(COLUMN, DataType.DATE));
            out.put(id, fields);
        }
        return new Setup(sources, out);
    }

    /** The steps a node reads from, directly or not, without the node itself. */
    private static Set<String> upstream(Plan plan, String nodeId) {
        Set<String> seen = new HashSet<>();
        Deque<String> todo = new ArrayDeque<>();
        plan.edges().stream().filter(e -> e.to().equals(nodeId)).forEach(e -> todo.add(e.from()));
        while (!todo.isEmpty()) {
            String id = todo.poll();
            if (seen.add(id)) {
                plan.edges().stream().filter(e -> e.to().equals(id)).forEach(e -> todo.add(e.from()));
            }
        }
        return seen;
    }

    /** A Flink interval for a duration such as {@code 10 s}, {@code 1 min} or {@code 2 h}. */
    static String interval(String duration) {
        String d = duration.trim();
        String unit = d.endsWith("min") ? "MINUTE" : d.endsWith("h") ? "HOUR" : "SECOND";
        String number = d.replaceAll("[^0-9]", "");
        return "INTERVAL '" + number + "' " + unit;
    }
}
