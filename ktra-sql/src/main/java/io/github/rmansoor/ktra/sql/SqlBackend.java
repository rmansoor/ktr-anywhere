// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.ir.SchemaInference;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Lowers a {@link Plan} to Spark SQL.
 *
 * <p>Each sink becomes one self-contained statement: {@code INSERT OVERWRITE DIRECTORY ... WITH <ctes> SELECT ...}.
 * A node that feeds several sinks is computed once for each sink. This keeps every statement independent, which is
 * what a serverless SQL warehouse needs, because temporary views do not outlive a statement there.
 */
public final class SqlBackend {

    private SqlBackend() {
    }

    public static SqlProgram lower(Plan plan, Dialect dialect) {
        return lower(plan, dialect, LowerOptions.batch());
    }

    public static SqlProgram lower(Plan plan, Dialect dialect, LowerOptions options) {
        Map<String, List<Field>> schemas = SchemaInference.infer(plan);
        List<String> setup = new ArrayList<>();
        List<Diagnostic> diags = new ArrayList<>();
        if (options.mode() == Mode.STREAMING) {
            if (dialect != Dialect.FLINK) {
                throw new io.github.rmansoor.ktra.ir.PlanException("Streaming runs on Flink only");
            }
            List<Diagnostic> rules = StreamingRules.check(plan);
            List<String> errors = rules.stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR)
                    .map(Diagnostic::toString).toList();
            if (!errors.isEmpty()) {
                throw new io.github.rmansoor.ktra.ir.PlanException("The transformation cannot run in streaming mode:\n  "
                        + String.join("\n  ", errors));
            }
            diags.addAll(rules);
        }
        if (dialect == Dialect.FLINK && options.flinkFunctions()) {
            if (options.flinkFunctionsJar() != null) {
                setup.add("ADD JAR '" + options.flinkFunctionsJar() + "'");
            }
            setup.add(FlinkFlavor.CREATE_FORMAT_FUNCTION);
        }
        EventTime.Setup eventTime = EventTime.of(plan, schemas);
        schemas = eventTime.schemas();
        Flavor flavor = dialect == Dialect.FLINK ? new FlinkFlavor(options, plan.name(), eventTime.sources())
                : new SparkFlavor(dialect);
        Lowering lowering = new Lowering(plan, flavor, schemas, setup);

        List<SqlProgram.SinkStatement> statements = new ArrayList<>();
        for (Node.Sink sink : plan.sinks()) {
            Set<String> needed = ancestors(plan, sink.id());
            List<String> ctes = new ArrayList<>();
            for (Node n : plan.topologicalOrder()) {
                if (needed.contains(n.id()) && !n.id().equals(sink.id())) {
                    for (Lowering.Cte cte : lowering.ctes(n)) {
                        ctes.add(Sql.q(cte.name()) + " AS (" + cte.sql() + ")");
                    }
                }
            }
            Edge in = plan.inputEdge(sink.id(), Edge.IN).orElseThrow();
            Node feeder = plan.node(in.from());
            List<Field> inSchema = schemas.get(in.from());
            List<Node.SortKey> order = lowering.ordering(feeder);
            boolean sortedUpstream = plan.nodes().stream()
                    .anyMatch(n -> n instanceof Node.Sort && needed.contains(n.id()));
            if (order.isEmpty() && sortedUpstream) {
                diags.add(Diagnostic.warn(sink.id(), "Rows are sorted upstream, but a later step (a join, an "
                        + "aggregation on other keys, or a calculation that overwrites a sort field) does not keep "
                        + "the order. The output is not sorted"));
            }
            String withClause = String.join(",\n     ", ctes);
            String sql = switch (sink) {
                case Node.TextSink text -> flavor.sinkStatement(text, lowering.name(sink), withClause,
                        lowering.ref(in), inSchema, order, setup, diags);
                case Node.KafkaSink kafka -> flavor.kafkaSinkStatement(kafka, lowering.name(sink), withClause,
                        lowering.ref(in), inSchema, setup);
                case Node.TableSink table -> {
                    if (!flavor.supportsTables()) {
                        throw new io.github.rmansoor.ktra.ir.PlanException(sink.id()
                                + ": Table Output needs the Spark SQL or Databricks dialect");
                    }
                    yield flavor.tableSinkStatement(table, withClause, lowering.ref(in), inSchema);
                }
                case Node.UpsertSink upsert -> {
                    if (!flavor.supportsTables()) {
                        throw new io.github.rmansoor.ktra.ir.PlanException(sink.id()
                                + ": Insert/Update needs the Spark SQL or Databricks dialect");
                    }
                    yield flavor.upsertStatement(upsert, withClause, lowering.ref(in));
                }
            };
            statements.add(new SqlProgram.SinkStatement(sink.id(), sql));
        }
        checkPaths(plan, dialect, diags);
        if (options.mode() == Mode.STREAMING && statements.size() > 1) {
            statements = List.of(oneJob(statements));
        }
        return new SqlProgram(dialect, dedupe(setup), statements, diags);
    }

    /**
     * All outputs of a streaming program as one Flink job. Separate jobs would each read the sources on their own, and
     * several jobs that read one Kafka topic with the same group would overwrite each other's committed offsets.
     */
    private static SqlProgram.SinkStatement oneJob(List<SqlProgram.SinkStatement> statements) {
        String ids = statements.stream().map(SqlProgram.SinkStatement::sinkId)
                .collect(java.util.stream.Collectors.joining(", "));
        String body = statements.stream().map(s -> s.sql() + ";")
                .collect(java.util.stream.Collectors.joining("\n", "EXECUTE STATEMENT SET\nBEGIN\n", "\nEND"));
        return new SqlProgram.SinkStatement(ids, body);
    }

    private static List<String> dedupe(List<String> setup) {
        return setup.stream().distinct().collect(Collectors.toList());
    }

    /** Ids of the node and everything that feeds it. */
    private static Set<String> ancestors(Plan plan, String nodeId) {
        Set<String> seen = new HashSet<>();
        Deque<String> todo = new ArrayDeque<>();
        todo.add(nodeId);
        while (!todo.isEmpty()) {
            String id = todo.poll();
            if (seen.add(id)) {
                plan.edges().stream().filter(e -> e.to().equals(id)).forEach(e -> todo.add(e.from()));
            }
        }
        return seen;
    }

    private static void checkPaths(Plan plan, Dialect dialect, List<Diagnostic> diags) {
        for (Node n : plan.nodes()) {
            String path = switch (n) {
                case Node.CsvSource s -> s.path();
                case Node.TextSink t -> t.path();
                default -> null;
            };
            if (path == null) {
                continue;
            }
            boolean relative = !(path.startsWith("/") || path.contains("://"));
            if (dialect == Dialect.DATABRICKS && !isServerlessPath(path)) {
                diags.add(Diagnostic.warn(n.id(), "Serverless compute reads and writes Unity Catalog volumes "
                        + "(/Volumes/...) and cloud storage URIs (s3://, abfss://, gs://). '" + path
                        + "' is neither. If the path comes from a parameter, set it to a volume path, such as "
                        + "/Volumes/CATALOG/SCHEMA/VOLUME/folder"));
            } else if (dialect == Dialect.FLINK && relative) {
                diags.add(Diagnostic.warn(n.id(), "'" + path + "' is a relative path. Flink resolves it in the "
                        + "working folder of the Flink process, not next to the transformation. Use a full path "
                        + "on the machine where Flink runs"));
            }
        }
    }

    private static boolean isServerlessPath(String p) {
        String l = p.toLowerCase(Locale.ROOT);
        return l.startsWith("/volumes/") || l.startsWith("s3://") || l.startsWith("s3a://")
                || l.startsWith("abfss://") || l.startsWith("gs://");
    }
}
