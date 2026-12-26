package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** Pieces of a text sink that are the same on every engine. Values are rendered as Kettle renders them. */
final class SinkSql {

    private SinkSql() {
    }

    /** Names of the columns that are written, in order. */
    static List<String> columns(Node.TextSink sink, List<Field> inSchema) {
        return sink.fields().isEmpty() ? inSchema.stream().map(Field::name).toList() : sink.fields();
    }

    static Field field(List<Field> schema, String name) {
        return schema.stream().filter(x -> x.name().equals(name)).findFirst().orElseThrow();
    }

    /** How a column is written: with the stream's metadata, or with the options of the listed field. */
    static ValueText.Meta meta(Node.TextSink sink, List<Field> inSchema, String name) {
        Field fld = field(inSchema, name);
        return sink.fields().isEmpty() ? ValueText.Meta.stream(fld) : ValueText.Meta.listed(fld, sink.option(name));
    }

    /**
     * The SELECT list. Values are rendered as Kettle renders them, with the field's length, precision and mask, so
     * those columns become text. All columns are read from the alias {@code s}.
     */
    static List<String> selectList(Node.TextSink sink, List<Field> inSchema, Flavor f) {
        List<String> select = new ArrayList<>();
        for (String name : columns(sink, inSchema)) {
            String col = "s." + Sql.q(name);
            ValueText.Meta m = meta(sink, inSchema, name);
            String expr = ValueText.needsRendering(m) ? ValueText.of(col, m, f) : col;
            select.add(expr + " AS " + Sql.q(name));
        }
        return select;
    }

    /**
     * A SELECT of finished text, enclosed as Kettle's Text File Output encloses: a value that contains the separator or
     * the enclosure is put in enclosures, with enclosures inside it doubled; an empty value is written bare. For a
     * writer whose own quoting is off (Flink's CSV writer quotes far more than Kettle does).
     *
     * <p>Each value is rendered once in an inner query, and the outer query encloses it, so no expression is repeated.
     * The sort keys are carried as their own columns of the inner query.
     */
    static String textSelect(Node.TextSink sink, List<Field> inSchema, String input, List<Node.SortKey> order,
                             Flavor f) {
        List<String> inner = new ArrayList<>();
        List<String> outer = new ArrayList<>();
        String enc = sink.enclosure() == null ? "" : sink.enclosure();
        for (String name : columns(sink, inSchema)) {
            String col = "s." + Sql.q(name);
            ValueText.Meta m = meta(sink, inSchema, name);
            String text = ValueText.needsRendering(m) ? ValueText.of(col, m, f)
                    : m.type() == DataType.STRING ? col : "CAST(" + col + " AS STRING)";
            inner.add(text + " AS " + Sql.q(name));
            String t = "t." + Sql.q(name);
            if (enc.isEmpty()) {
                outer.add(t + " AS " + Sql.q(name));
            } else {
                String needed = "COALESCE(" + f.contains(t, f.str(sink.delimiter())) + ", FALSE) OR COALESCE("
                        + f.contains(t, f.str(enc)) + ", FALSE)";
                String quoted = "CONCAT(" + f.str(enc) + ", REPLACE(" + t + ", " + f.str(enc) + ", " + f.str(enc + enc)
                        + "), " + f.str(enc) + ")";
                outer.add("CASE WHEN CHAR_LENGTH(" + t + ") > 0 AND (" + needed + ") THEN " + quoted + " ELSE " + t
                        + " END AS " + Sql.q(name));
            }
        }
        List<String> orderBy = new ArrayList<>();
        for (int i = 0; i < order.size(); i++) {
            Node.SortKey k = order.get(i);
            String col = "s." + Sql.q(k.field());
            boolean isText = inSchema.stream().anyMatch(x -> x.name().equals(k.field()) && x.type() == DataType.STRING);
            String alias = Sql.q("__ktra_order_" + i);
            inner.add((isText && !k.caseSensitive() ? "lower(" + col + ")" : col) + " AS " + alias);
            orderBy.add("t." + alias + (k.ascending() ? " ASC NULLS FIRST" : " DESC NULLS LAST"));
        }
        return "SELECT " + String.join(", ", outer) + " FROM (SELECT " + String.join(", ", inner) + " FROM "
                + Sql.q(input) + " s) t" + (orderBy.isEmpty() ? "" : " ORDER BY " + String.join(", ", orderBy));
    }

    static String orderBy(List<Node.SortKey> order, List<Field> schema) {
        return order.isEmpty() ? "" : " ORDER BY " + order.stream()
                .map(k -> orderKey(k, schema)).collect(Collectors.joining(", "));
    }

    /** One ORDER BY key. Kettle sorts NULL as the smallest value. */
    static String orderKey(Node.SortKey k, List<Field> schema) {
        String col = "s." + Sql.q(k.field());
        boolean isText = schema.stream().anyMatch(f -> f.name().equals(k.field()) && f.type() == DataType.STRING);
        String e = isText && !k.caseSensitive() ? "lower(" + col + ")" : col;
        return e + (k.ascending() ? " ASC NULLS FIRST" : " DESC NULLS LAST");
    }
}
