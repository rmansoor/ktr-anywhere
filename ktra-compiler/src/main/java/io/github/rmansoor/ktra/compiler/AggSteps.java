// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Node;
import org.w3c.dom.Element;

import java.util.ArrayList;
import java.util.List;

/** Group By and Merge Join. */
final class AggSteps {

    private AggSteps() {
    }

    static Node groupBy(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = true;
        if (Xml.yes(el, "all_rows")) {
            c.error(s.name(), "'Include all rows' is not supported");
            ok = false;
        }
        if (Xml.yes(el, "add_linenr") || Xml.yes(el, "give_back_row")) {
            c.error(s.name(), "'Add line number' and 'Always give back a result row' are not supported");
            ok = false;
        }
        List<String> groups = new ArrayList<>();
        for (Element g : Xml.children(Xml.child(el, "group"), "field")) {
            groups.add(Xml.text(g, "name", "").trim());
        }
        List<Node.Agg> aggs = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            String name = Xml.text(f, "aggregate", "").trim();
            String subject = Xml.text(f, "subject", "").trim();
            String type = Xml.text(f, "type", "").trim();
            Node.AggFn fn = switch (type) {
                case "SUM" -> Node.AggFn.SUM;
                case "AVERAGE" -> Node.AggFn.AVERAGE;
                case "MIN" -> Node.AggFn.MIN;
                case "MAX" -> Node.AggFn.MAX;
                case "COUNT_ALL" -> Node.AggFn.COUNT_NON_NULL;
                case "COUNT_ANY" -> Node.AggFn.COUNT_ROWS;
                case "COUNT_DISTINCT" -> Node.AggFn.COUNT_DISTINCT;
                default -> null;
            };
            if (fn == null) {
                c.error(s.name(), "Aggregate '" + name + "': type '" + type + "' is not supported yet");
                ok = false;
                continue;
            }
            aggs.add(new Node.Agg(name, subject.isEmpty() ? null : subject, fn));
        }
        if (aggs.isEmpty() && groups.isEmpty()) {
            c.error(s.name(), "No group fields and no aggregates");
            ok = false;
        }
        if (!"SortRows".equals(c.upstreamType(s.name()))) {
            c.warn(s.name(), "Kettle groups only rows that are next to each other, so it needs sorted input. This "
                    + "engine groups all rows with equal keys. Results differ when the input is not sorted on the "
                    + "group fields");
        }
        Node.Window window = null;
        String spec = c.options.windows().get(s.name());
        if (spec != null) {
            try {
                window = WindowSpec.parse(spec);
            } catch (IllegalArgumentException e) {
                c.error(s.name(), "Window: " + e.getMessage());
                ok = false;
            }
        }
        return ok ? new Node.GroupBy(s.name(), groups, aggs, window) : null;
    }

    static Node mergeJoin(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        String type = Xml.text(el, "join_type", "").trim().toUpperCase();
        Node.JoinType jt = switch (type) {
            case "INNER" -> Node.JoinType.INNER;
            case "LEFT OUTER" -> Node.JoinType.LEFT_OUTER;
            case "RIGHT OUTER" -> Node.JoinType.RIGHT_OUTER;
            case "FULL OUTER" -> Node.JoinType.FULL_OUTER;
            default -> null;
        };
        if (jt == null) {
            c.error(s.name(), "Join type '" + type + "' is not supported");
            return null;
        }
        List<String> left = keys(Xml.child(el, "keys_1"));
        List<String> right = keys(Xml.child(el, "keys_2"));
        String s1 = Xml.text(el, "step1", "").trim();
        String s2 = Xml.text(el, "step2", "").trim();
        for (String side : new String[] {s1, s2}) {
            if (!side.isEmpty() && !"SortRows".equals(c.upstreamType(s.name(), side))) {
                c.warn(s.name(), "Kettle's merge join needs both inputs sorted on the keys. Input '" + side
                        + "' does not come from a Sort Rows step. This engine joins unsorted data correctly, so "
                        + "results can differ from a Kettle run that had unsorted input");
            }
        }
        return new Node.Join(s.name(), jt, left, right);
    }

    private static List<String> keys(Element parent) {
        List<String> out = new ArrayList<>();
        for (Element k : Xml.children(parent, "key")) {
            out.add(k.getTextContent().trim());
        }
        return out;
    }
}
