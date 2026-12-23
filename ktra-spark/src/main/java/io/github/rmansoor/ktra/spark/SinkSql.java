package io.github.rmansoor.ktra.spark;

import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** Lowers a text sink. Values are rendered as Kettle renders them: dates with its default mask, booleans as Y or N. */
final class SinkSql {

    static final String KETTLE_DATE_MASK = "yyyy/MM/dd HH:mm:ss.SSS";

    private SinkSql() {
    }

    /**
     * The final part of a sink statement.
     *
     * @param ctes     the WITH clause, without the keyword, or empty
     * @param input    name of the CTE that feeds the sink
     * @param inSchema columns of the input
     * @param order    ordering to keep, or empty
     */
    static String statement(Node.TextSink sink, String ctes, String input, List<Field> inSchema,
                            List<Node.SortKey> order) {
        List<String> names = sink.fields().isEmpty()
                ? inSchema.stream().map(Field::name).toList() : sink.fields();
        List<String> select = new ArrayList<>();
        for (String name : names) {
            Field f = inSchema.stream().filter(x -> x.name().equals(name)).findFirst().orElseThrow();
            String col = "s." + Sql.q(name);
            String expr = switch (f.type()) {
                case DATE -> "date_format(" + col + ", " + Sql.str(KETTLE_DATE_MASK) + ")";
                case BOOLEAN -> "CASE WHEN " + col + " IS NULL THEN NULL WHEN " + col + " THEN 'Y' ELSE 'N' END";
                default -> col;
            };
            select.add(expr + " AS " + Sql.q(name));
        }
        String enclosure = sink.enclosure() == null ? "" : sink.enclosure();
        List<String> opts = new ArrayList<>();
        opts.add("header '" + sink.header() + "'");
        opts.add("sep " + Sql.str(sink.delimiter()));
        opts.add("quote " + Sql.str(enclosure));
        if (!enclosure.isEmpty()) {
            opts.add("escape " + Sql.str(enclosure));
        }
        opts.add("emptyValue ''");
        opts.add("nullValue ''");
        String orderBy = order.isEmpty() ? "" : " ORDER BY " + order.stream()
                .map(k -> orderKey(k, inSchema)).collect(Collectors.joining(", "));
        return "INSERT OVERWRITE DIRECTORY " + Sql.str(sink.path()) + " USING csv OPTIONS ("
                + String.join(", ", opts) + ")\n"
                + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                + "SELECT " + String.join(", ", select) + " FROM " + Sql.q(input) + " s" + orderBy;
    }

    /** One ORDER BY key. Kettle sorts NULL as the smallest value. */
    static String orderKey(Node.SortKey k, List<Field> schema) {
        String col = "s." + Sql.q(k.field());
        boolean isText = schema.stream().anyMatch(f -> f.name().equals(k.field())
                && f.type() == io.github.rmansoor.ktra.ir.DataType.STRING);
        String e = isText && !k.caseSensitive() ? "lower(" + col + ")" : col;
        return e + (k.ascending() ? " ASC NULLS FIRST" : " DESC NULLS LAST");
    }
}
