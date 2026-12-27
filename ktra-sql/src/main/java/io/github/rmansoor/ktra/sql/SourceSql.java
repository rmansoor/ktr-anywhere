// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.Node;

import java.util.List;
import java.util.stream.Collectors;

/** Lowers a CSV source. Columns are read as text and converted with Kettle's rules. */
final class SourceSql {

    private SourceSql() {
    }

    static String csv(Node.CsvSource s, String viewName, Flavor f, List<String> setup) {
        String from = f.csvFrom(s, viewName, setup);
        String select = s.fields().stream().map(c -> convert(c, f) + " AS " + Sql.q(c.name()))
                .collect(Collectors.joining(", "));
        if (f.hasEventTime(s.id())) {
            // The event-time column of the source table, read as it is so it stays a time attribute.
            select += ", " + Sql.q(EventTime.COLUMN);
        }
        return "SELECT " + select + " FROM " + from;
    }

    /** Text to typed value. An empty cell is NULL for every type, as in Kettle. */
    private static String convert(Node.CsvField field, Flavor f) {
        String col = Sql.q(field.name());
        String v = "NULLIF(" + f.trim(field.trim(), col) + ", '')";
        return switch (field.type()) {
            case STRING -> v;
            case BOOLEAN -> "CASE WHEN " + v + " IS NULL THEN NULL ELSE upper(" + v
                    + ") IN ('Y', 'YES', 'TRUE', '1') END";
            case DATE -> field.format() == null ? "CAST(" + v + " AS " + f.type(field.type()) + ")"
                    : f.toTimestamp(v, field.format());
            default -> "CAST(" + v + " AS " + f.type(field.type()) + ")";
        };
    }
}
