// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Lowers Concat Fields. The rules follow the way Kettle's Text File Output writes a row: a value is enclosed when it
 * contains the separator or the enclosure, enclosures inside it are doubled, and an empty value is written bare.
 */
final class ConcatSql {

    private ConcatSql() {
    }

    /** {@code SELECT <kept columns>, <concatenation> AS target}, without the FROM clause. */
    static String select(Node.Concat c, List<Field> in, Flavor f) {
        List<Field> used = new ArrayList<>();
        if (c.fields().isEmpty()) {
            in.stream().filter(x -> !EventTime.hidden(x.name())).forEach(used::add);
        } else {
            for (Node.ConcatField cf : c.fields()) {
                used.add(in.stream().filter(x -> x.name().equals(cf.name())).findFirst().orElseThrow());
            }
        }
        List<String> pieces = new ArrayList<>();
        for (int i = 0; i < used.size(); i++) {
            Field field = used.get(i);
            String nullText = c.fields().isEmpty() || c.fields().get(i).nullString() == null ? ""
                    : c.fields().get(i).nullString();
            // As in Text File Output: listed fields use their own options (ktra allows none, so no length and the
            // stream's mask); with no fields listed, the stream's metadata applies.
            ValueText.Meta m = c.fields().isEmpty() ? ValueText.Meta.stream(field)
                    : ValueText.Meta.listed(field, new Node.OutputField(field.name(), null, null, null));
            pieces.add(c.fastDump() ? fastPiece(c, field, nullText, f) : piece(c, field, m, nullText, f));
        }
        String sep = f.str(c.separator());
        String joined = pieces.size() == 1 ? pieces.get(0)
                : "CONCAT(" + String.join(", " + sep + ", ", pieces) + ")";
        List<Field> keep = in.stream().filter(x -> !c.removeSelected()
                || used.stream().noneMatch(u -> u.name().equals(x.name()))).toList();
        String cols = keep.stream().map(x -> Sql.q(x.name())).collect(Collectors.joining(", "));
        return "SELECT " + (cols.isEmpty() ? "" : cols + ", ") + "NULLIF(" + joined + ", '') AS "
                + Sql.q(c.target());
    }

    /** Fast data dump: the value as plain text, enclosed only when the enclosure is forced. */
    private static String fastPiece(Node.Concat c, Field field, String nullText, Flavor f) {
        String col = Sql.q(field.name());
        String text = switch (field.type()) {
            case BOOLEAN -> "CASE WHEN " + col + " IS NULL THEN NULL WHEN " + col + " THEN 'true' ELSE 'false' END";
            case INTEGER -> "CAST(" + col + " AS STRING)";
            default -> col;
        };
        String s = "COALESCE(" + text + ", " + f.str(nullText) + ")";
        if (c.enclosureForced() && !c.enclosure().isEmpty()) {
            return "CONCAT(" + f.str(c.enclosure()) + ", " + s + ", " + f.str(c.enclosure()) + ")";
        }
        return s;
    }

    /** Formatted value, enclosed as Text File Output encloses it. */
    private static String piece(Node.Concat c, Field field, ValueText.Meta m, String nullText, Flavor f) {
        String s = "COALESCE(" + ValueText.of(Sql.q(field.name()), m, f) + ", " + f.str(nullText) + ")";
        String enc = c.enclosure();
        if (enc.isEmpty()) {
            return s;
        }
        List<String> reasons = new ArrayList<>();
        if (c.enclosureForced()) {
            reasons.add("TRUE");
        }
        if (!c.enclosureFixDisabled()) {
            if (!c.separator().isEmpty()) {
                reasons.add(f.contains(s, f.str(c.separator())));
            }
            reasons.add(f.contains(s, f.str(enc)));
        }
        if (reasons.isEmpty()) {
            return s;
        }
        String needed = reasons.stream().map(r -> "COALESCE(" + r + ", FALSE)").collect(Collectors.joining(" OR "));
        String quoted = "CONCAT(" + f.str(enc) + ", REPLACE(" + s + ", " + f.str(enc) + ", "
                + f.str(enc + enc) + "), " + f.str(enc) + ")";
        return "CASE WHEN CHAR_LENGTH(" + s + ") > 0 AND (" + needed + ") THEN " + quoted + " ELSE " + s + " END";
    }
}
