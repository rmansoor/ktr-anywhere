// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

import io.github.rmansoor.ktra.compiler.KettleJdbcTypes;
import io.github.rmansoor.ktra.compiler.SchemaSidecar;
import io.github.rmansoor.ktra.compiler.TableInputRef;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Finds the columns of Table Input queries by asking the warehouse ({@code DESCRIBE QUERY}, which does not run the
 * query), maps the Spark types to Kettle types, and compares the result with a saved schema.
 */
public final class SchemaResolver {

    private static final Duration TIMEOUT = Duration.ofMinutes(5);

    private final StatementClient client;

    public SchemaResolver(StatementClient client) {
        this.client = client;
    }

    /** The columns of a query, with Kettle type names. */
    public List<SchemaSidecar.Column> describe(String sql) throws IOException, InterruptedException {
        List<SchemaSidecar.Column> cols = new ArrayList<>();
        for (List<String> row : client.query("DESCRIBE QUERY " + sql, TIMEOUT)) {
            String name = row.get(0);
            String type = row.size() > 1 ? row.get(1) : null;
            if (name == null || name.isBlank() || name.startsWith("#") || type == null) {
                continue;
            }
            cols.add(new SchemaSidecar.Column(name, kettleType(name, type), type));
        }
        if (cols.isEmpty()) {
            throw new IOException("The query returned no columns");
        }
        return cols;
    }

    /** Maps a Spark SQL type name to the Kettle type that Table Input gives it in PDI 10.1 ({@link KettleJdbcTypes}). */
    public static String kettleType(String column, String sparkType) {
        return KettleJdbcTypes.field(column, sparkType).type().kettleName();
    }

    /** The schema entry for a step: the described columns and the hash of the query as written. */
    public SchemaSidecar.Entry capture(TableInputRef ref) throws IOException, InterruptedException {
        return new SchemaSidecar.Entry(SchemaSidecar.hash(ref.templateSql()), SchemaSidecar.DESCRIBED,
                describe(ref.resolvedSql()));
    }

    /** What differs between the saved schemas and the warehouse now. Empty when nothing changed. */
    public List<String> drift(List<TableInputRef> refs, SchemaSidecar saved)
            throws IOException, InterruptedException {
        List<String> problems = new ArrayList<>();
        for (TableInputRef ref : refs) {
            SchemaSidecar.Entry entry = saved.steps().get(ref.step());
            if (entry == null) {
                problems.add("[" + ref.step() + "] no saved schema. Run: ktra schema <file>");
                continue;
            }
            List<SchemaSidecar.Column> now;
            try {
                now = describe(ref.resolvedSql());
            } catch (IllegalArgumentException e) {
                problems.add("[" + ref.step() + "] " + e.getMessage());
                continue;
            }
            problems.addAll(compare(ref.step(), entry.fields(), now));
        }
        return problems;
    }

    public static List<String> compare(String step, List<SchemaSidecar.Column> saved, List<SchemaSidecar.Column> now) {
        List<String> out = new ArrayList<>();
        for (SchemaSidecar.Column s : saved) {
            SchemaSidecar.Column n = now.stream().filter(x -> x.name().equals(s.name())).findFirst().orElse(null);
            if (n == null) {
                out.add("[" + step + "] column '" + s.name() + "' is gone");
            } else if (!n.type().equals(s.type())) {
                out.add("[" + step + "] " + s.name() + ": " + s.source() + " -> " + n.source() + " (" + s.type()
                        + " -> " + n.type() + ")");
            }
        }
        for (SchemaSidecar.Column n : now) {
            if (saved.stream().noneMatch(x -> x.name().equals(n.name()))) {
                out.add("[" + step + "] new column '" + n.name() + "' (" + n.source() + ")");
            }
        }
        if (out.isEmpty() && !saved.stream().map(SchemaSidecar.Column::name).toList()
                .equals(now.stream().map(SchemaSidecar.Column::name).toList())) {
            out.add("[" + step + "] the columns are in a different order");
        }
        return out;
    }

    /** A message when a connection's host is not the workspace that is about to be used, else null. */
    public static String hostMismatch(List<TableInputRef> refs, URI workspace) {
        String want = workspace.getHost() == null ? "" : workspace.getHost().toLowerCase(Locale.ROOT);
        for (TableInputRef ref : refs) {
            if (ref.server().contains("${") || ref.server().contains("%%")) {
                return "[" + ref.step() + "] the connection '" + ref.connection() + "' points at " + ref.server()
                        + ", a variable with no value, so it cannot be compared with the workspace " + want
                        + ". Give it a value with -P";
            }
            String server = ref.server().toLowerCase(Locale.ROOT).replaceFirst("^https?://", "").replaceAll("[/:].*$", "");
            if (!server.isEmpty() && !server.equals(want)) {
                return "[" + ref.step() + "] the connection '" + ref.connection() + "' points at " + server
                        + ", but the workspace is " + want + ". Check that this is the right environment";
            }
        }
        return null;
    }
}
