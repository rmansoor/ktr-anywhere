// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.PlanException;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Lowers the operations of a {@link Node.Rewrite} node. */
final class RewriteSql {

    private RewriteSql() {
    }

    /** The SELECT list of the node: unchanged columns, changed columns in place, then new columns. */
    static String selectList(Node.Rewrite r, List<Field> in, Flavor f) {
        Map<String, Node.RewriteOp> inPlace = new LinkedHashMap<>();
        for (Node.RewriteOp op : r.ops()) {
            if (op.target() == null || op.target().isEmpty()) {
                inPlace.put(op.field(), op);
            }
        }
        StringBuilder sb = new StringBuilder();
        for (Field col : in) {
            if (sb.length() > 0) {
                sb.append(", ");
            }
            Node.RewriteOp op = inPlace.get(col.name());
            sb.append(op == null ? Sql.q(col.name()) : valueOf(op, col.type(), f) + " AS " + Sql.q(col.name()));
        }
        for (Node.RewriteOp op : r.ops()) {
            if (op.target() != null && !op.target().isEmpty()) {
                Field col = in.stream().filter(x -> x.name().equals(op.field())).findFirst().orElseThrow();
                sb.append(", ").append(valueOf(op, col.type(), f)).append(" AS ").append(Sql.q(op.target()));
            }
        }
        return sb.toString();
    }

    private static String valueOf(Node.RewriteOp op, DataType type, Flavor f) {
        String c = Sql.q(op.field());
        return switch (op) {
            case Node.MapValues m -> mapValues(m, c, type, f);
            case Node.FillNull n -> "COALESCE(" + c + ", " + fillValue(n, type, f) + ")";
            case Node.StringFn s -> {
                String e = f.trim(s.trim(), c);
                e = switch (s.caseMode()) {
                    case LOWER -> "lower(" + e + ")";
                    case UPPER -> "upper(" + e + ")";
                    case NONE -> e;
                };
                yield emptyIsNull(e);
            }
            case Node.NumberRange nr -> numberRange(nr, c, f);
            case Node.ReplaceText t -> {
                if (!t.caseInsensitive() && !t.unicode()) {
                    yield emptyIsNull((t.regex() ? "regexp_replace(" : "replace(") + c + ", "
                            + f.str(t.search()) + ", " + f.str(t.replacement()) + ")");
                }
                // Kettle's pattern flags as inline flags: (?i) ignores ASCII case only, (?U) is Unicode classes.
                String flags = "(?" + (t.caseInsensitive() ? "i" : "") + (t.unicode() ? "U" : "") + ")";
                String pattern = flags + (t.regex() ? t.search() : java.util.regex.Pattern.quote(t.search()));
                yield emptyIsNull("regexp_replace(" + c + ", " + f.str(pattern) + ", " + f.str(t.replacement()) + ")");
            }
        };
    }

    /**
     * Values of all matching rules joined with a comma, or the fallback. CONCAT_WS skips NULL, so a value that is
     * NULL matches nothing and gives the fallback, as in Kettle.
     */
    private static String numberRange(Node.NumberRange nr, String c, Flavor f) {
        String x = "CAST(" + c + " AS " + f.type(DataType.NUMBER) + ")";
        String parts = nr.rules().stream().filter(rule -> rule.value() != null)
                .map(rule -> "CASE WHEN " + x + " >= CAST(" + f.str(Double.toString(rule.lower())) + " AS "
                        + f.type(DataType.NUMBER) + ") AND " + x + " < CAST(" + f.str(Double.toString(rule.upper()))
                        + " AS " + f.type(DataType.NUMBER) + ") THEN " + f.str(rule.value()) + " END")
                .collect(Collectors.joining(", "));
        String joined = parts.isEmpty() ? "''" : "CONCAT_WS(',', " + parts + ")";
        String fallback = nr.fallback() == null || nr.fallback().isEmpty() ? "NULL" : f.str(nr.fallback());
        return "COALESCE(NULLIF(" + joined + ", ''), " + fallback + ")";
    }

    /** Kettle treats an empty string as NULL. */
    private static String emptyIsNull(String e) {
        return "NULLIF(" + e + ", '')";
    }

    private static String fillValue(Node.FillNull n, DataType type, Flavor f) {
        return switch (type) {
            case STRING -> f.str(n.text());
            case BOOLEAN -> {
                String u = n.text().trim().toUpperCase(java.util.Locale.ROOT);
                yield u.equals("Y") || u.equals("YES") || u.equals("TRUE") || u.equals("1") ? "TRUE" : "FALSE";
            }
            case INTEGER, NUMBER, BIGNUMBER -> {
                try {
                    new java.math.BigDecimal(n.text().trim());
                } catch (NumberFormatException e) {
                    throw new PlanException("'" + n.text() + "' is not a valid " + type + " value for field '"
                            + n.field() + "'");
                }
                yield "CAST(" + f.str(n.text().trim()) + " AS " + f.type(type) + ")";
            }
            default -> throw new PlanException("If Null does not support " + type + " fields");
        };
    }

    /** The mapped text, or NULL when the row has no mapping, following the Kettle Value Mapper rules. */
    private static String mapValues(Node.MapValues m, String c, DataType type, Flavor f) {
        String src = type == DataType.STRING ? c : "CAST(" + c + " AS STRING)";
        // The last mapping for a source value wins, as in the Kettle hash table.
        Map<String, String> byValue = new LinkedHashMap<>();
        String emptyResult = null;
        boolean hasEmpty = false;
        for (Node.ValueMapping vm : m.mappings()) {
            if (vm.source() == null || vm.source().isEmpty()) {
                if (hasEmpty) {
                    throw new PlanException("Only one empty source value is allowed in a value mapping");
                }
                hasEmpty = true;
                emptyResult = vm.result() == null ? "" : vm.result();
            } else {
                byValue.put(vm.source(), vm.result() == null ? "" : vm.result());
            }
        }
        String noMatch = m.nonMatchDefault() == null || m.nonMatchDefault().isEmpty() ? "NULL"
                : f.str(m.nonMatchDefault());
        String whens = byValue.entrySet().stream()
                .map(e -> "WHEN " + f.str(e.getKey()) + " THEN " + f.str(e.getValue()))
                .collect(Collectors.joining(" "));
        String lookup = byValue.isEmpty() ? noMatch : "CASE " + src + " " + whens + " ELSE " + noMatch + " END";
        String t = "CASE WHEN " + src + " IS NULL OR " + src + " = '' THEN "
                + (hasEmpty ? f.str(emptyResult) : "NULL") + " ELSE " + lookup + " END";
        if (m.target() != null && !m.target().isEmpty()) {
            return "NULLIF(" + t + ", '')";
        }
        String mapped = type == DataType.STRING ? "NULLIF(" + t + ", '')"
                : "CAST(NULLIF(" + t + ", '') AS " + f.type(type) + ")";
        return "CASE WHEN " + t + " IS NULL THEN " + c + " ELSE " + mapped + " END";
    }
}
