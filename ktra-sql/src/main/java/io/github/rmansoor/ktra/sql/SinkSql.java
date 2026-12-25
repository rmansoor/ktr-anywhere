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

    /** The type a column has in the written text table: a rendered column is already text. */
    static DataType writtenType(Node.TextSink sink, List<Field> inSchema, String name) {
        ValueText.Meta m = meta(sink, inSchema, name);
        return ValueText.needsRendering(m) ? DataType.STRING : m.type();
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
