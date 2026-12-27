// SPDX-License-Identifier: Apache-2.0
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
        return sink.fields().isEmpty()
                ? inSchema.stream().map(Field::name).filter(n -> !EventTime.hidden(n)).toList() : sink.fields();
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
     * The pieces of a text sink's SELECT. {@code inner} is the inner query: every value rendered once, and the sort
     * keys as their own columns. {@code text} holds, for each column, its finished text read from the inner query
     * (alias {@code t}), enclosed as Kettle's Text File Output encloses: a value that contains the separator or the
     * enclosure is put in enclosures, with enclosures inside it doubled; an empty value is bare. {@code orderBy} sorts
     * on the keys of the inner query.
     */
    private record Pieces(List<String> names, String inner, List<String> text, List<String> keyNames,
                          List<String> orderBy) {
    }

    private static Pieces pieces(Node.TextSink sink, List<Field> inSchema, String input, List<Node.SortKey> order,
                                 Flavor f) {
        List<String> names = columns(sink, inSchema);
        List<String> inner = new ArrayList<>();
        List<String> text = new ArrayList<>();
        String enc = sink.enclosure() == null ? "" : sink.enclosure();
        for (String name : names) {
            String col = "s." + Sql.q(name);
            ValueText.Meta m = meta(sink, inSchema, name);
            String rendered = ValueText.needsRendering(m) ? ValueText.of(col, m, f)
                    : m.type() == DataType.STRING ? col : "CAST(" + col + " AS STRING)";
            inner.add(rendered + " AS " + Sql.q(name));
            String t = "t." + Sql.q(name);
            if (enc.isEmpty()) {
                text.add(t);
            } else {
                String needed = "COALESCE(" + f.contains(t, f.str(sink.delimiter())) + ", FALSE) OR COALESCE("
                        + f.contains(t, f.str(enc)) + ", FALSE)";
                String quoted = "CONCAT(" + f.str(enc) + ", REPLACE(" + t + ", " + f.str(enc) + ", " + f.str(enc + enc)
                        + "), " + f.str(enc) + ")";
                text.add("CASE WHEN CHAR_LENGTH(" + t + ") > 0 AND (" + needed + ") THEN " + quoted + " ELSE " + t
                        + " END");
            }
        }
        List<String> keyNames = new ArrayList<>();
        List<String> orderBy = new ArrayList<>();
        for (int i = 0; i < order.size(); i++) {
            Node.SortKey k = order.get(i);
            String col = "s." + Sql.q(k.field());
            boolean isText = inSchema.stream().anyMatch(x -> x.name().equals(k.field()) && x.type() == DataType.STRING);
            String key = Sql.q("__ktra_order_" + i);
            keyNames.add(key);
            inner.add((isText && !k.caseSensitive() ? "lower(" + col + ")" : col) + " AS " + key);
            orderBy.add(key + (k.ascending() ? " ASC NULLS FIRST" : " DESC NULLS LAST"));
        }
        return new Pieces(names, "SELECT " + String.join(", ", inner) + " FROM " + Sql.q(input) + " s", text, keyNames,
                orderBy);
    }

    /**
     * A SELECT of finished text, one column per field, for a writer whose own quoting is off (Flink's CSV writer
     * quotes far more than Kettle does; Spark's for LF line ends). With {@code crlf}, the last value ends with a CR, so
     * the writer's LF makes CR LF (Flink, which writes no header).
     */
    static String textSelect(Node.TextSink sink, List<Field> inSchema, String input, List<Node.SortKey> order,
                             Flavor f) {
        Pieces p = pieces(sink, inSchema, input, order, f);
        List<String> out = new ArrayList<>();
        for (int i = 0; i < p.names().size(); i++) {
            String e = p.text().get(i);
            if (sink.crlf() && i == p.names().size() - 1) {
                e = "CONCAT(COALESCE(" + e + ", ''), " + f.str("\r") + ")";
            }
            out.add(e + " AS " + Sql.q(p.names().get(i)));
        }
        return "SELECT " + String.join(", ", out) + " FROM (" + p.inner() + ") t"
                + (p.orderBy().isEmpty() ? "" : " ORDER BY " + p.orderBy().stream().map(o -> "t." + o)
                .collect(Collectors.joining(", ")));
    }

    /**
     * A SELECT of whole lines, one column {@code line}: the values joined with the separator, NULL as empty. For a
     * writer that writes one text column per line with its own line end (Spark's text format, for CR LF). A header line
     * comes first: it has part 0, the rows part 1, and the output's own order follows within the rows.
     */
    static String lineSelect(Node.TextSink sink, List<Field> inSchema, String input, List<Node.SortKey> order,
                             Flavor f) {
        Pieces p = pieces(sink, inSchema, input, order, f);
        String line = "CONCAT_WS(" + f.str(sink.delimiter()) + ", " + p.text().stream()
                .map(t -> "COALESCE(" + t + ", '')").collect(Collectors.joining(", ")) + ")";
        String keys = p.keyNames().stream().map(k -> ", t." + k).collect(Collectors.joining());
        String rows = "SELECT 1 AS `__ktra_part`, " + line + " AS `line`" + keys + " FROM (" + p.inner() + ") t";
        if (!sink.header() && p.orderBy().isEmpty()) {
            return "SELECT `line` FROM (" + rows + ") l";
        }
        String all = rows;
        if (sink.header()) {
            String headerLine = p.names().stream().map(n -> headerText(n, sink))
                    .collect(Collectors.joining(sink.delimiter()));
            String nulls = p.keyNames().stream().map(k -> ", NULL AS " + k).collect(Collectors.joining());
            all = "SELECT 0 AS `__ktra_part`, " + f.str(headerLine) + " AS `line`" + nulls + " UNION ALL " + rows;
        }
        return "SELECT l.`line` FROM (" + all + ") l ORDER BY l.`__ktra_part`"
                + p.orderBy().stream().map(o -> ", l." + o).collect(Collectors.joining());
    }

    /** A header name, enclosed when it contains the separator or the enclosure, as a value would be. */
    private static String headerText(String name, Node.TextSink sink) {
        String enc = sink.enclosure() == null ? "" : sink.enclosure();
        if (!enc.isEmpty() && (name.contains(sink.delimiter()) || name.contains(enc))) {
            return enc + name.replace(enc, enc + enc) + enc;
        }
        return name;
    }
}
