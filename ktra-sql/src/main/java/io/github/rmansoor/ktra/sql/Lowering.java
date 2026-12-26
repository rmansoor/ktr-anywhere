package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Builds the common table expression (CTE) of every node of a plan. */
final class Lowering {

    record Cte(String name, String sql) {
    }

    private final Plan plan;
    private final Flavor flavor;
    private final Map<String, List<Field>> schemas;
    final List<String> setup;
    private final Map<String, List<Node.SortKey>> orderings = new HashMap<>();

    Lowering(Plan plan, Flavor flavor, Map<String, List<Field>> schemas, List<String> setup) {
        this.plan = plan;
        this.flavor = flavor;
        this.schemas = schemas;
        this.setup = setup;
    }

    String name(Node n) {
        return "n" + plan.nodes().indexOf(n);
    }

    /** Name of the CTE that carries the data of an edge. */
    String ref(Edge e) {
        Node from = plan.node(e.from());
        String base = name(from);
        if (from instanceof Node.Filter) {
            return base + (e.fromPort().equals(Edge.TRUE) ? "_t" : "_f");
        }
        if (from instanceof Node.Switch) {
            return base + "_p" + Plan.outputPorts(from).indexOf(e.fromPort());
        }
        return base;
    }

    private String in(Node n, String port) {
        return Sql.q(ref(plan.inputEdge(n.id(), port).orElseThrow()));
    }

    /**
     * The fields a node reads. The event-time column ({@link EventTime#COLUMN}) is only passed to the steps that carry
     * it to a window; any other step does not see it.
     */
    private List<Field> inSchema(Node n, String port) {
        List<Field> in = schemas.get(plan.inputEdge(n.id(), port).orElseThrow().from());
        boolean carries = schemas.getOrDefault(n.id(), List.of()).stream().anyMatch(f -> EventTime.hidden(f.name()));
        return carries ? in : in.stream().filter(f -> !EventTime.hidden(f.name())).toList();
    }

    private static String cols(List<Field> fields) {
        return fields.stream().map(f -> Sql.q(f.name())).collect(Collectors.joining(", "));
    }

    /** The CTEs of a node, in order. The last one is the node's output (for a filter, one per used port). */
    List<Cte> ctes(Node n) {
        String name = name(n);
        switch (n) {
            case Node.CsvSource s -> {
                return List.of(new Cte(name, SourceSql.csv(s, name, flavor, setup)));
            }
            case Node.Filter f -> {
                List<Field> sc = inSchema(n, Edge.IN);
                String cond = "COALESCE(" + new ExprSql(sc, n.id(), flavor).sql(f.condition()) + ", FALSE)";
                List<Cte> out = new ArrayList<>();
                for (String port : List.of(Edge.TRUE, Edge.FALSE)) {
                    boolean used = plan.outgoing(n.id()).stream().anyMatch(e -> e.fromPort().equals(port));
                    if (used) {
                        String where = port.equals(Edge.TRUE) ? cond : "NOT " + cond;
                        out.add(new Cte(name + (port.equals(Edge.TRUE) ? "_t" : "_f"),
                                "SELECT " + cols(sc) + " FROM " + in(n, Edge.IN) + " WHERE " + where));
                    }
                }
                return out;
            }
            case Node.Select s -> {
                Map<String, String> source = new LinkedHashMap<>();
                Map<String, Node.Selection> selected = new HashMap<>();
                for (Node.Selection sel : s.selections()) {
                    source.put(sel.outputName(), sel.name());
                    selected.put(sel.outputName(), sel);
                }
                Map<String, Node.MetaChange> metas = new HashMap<>();
                for (Node.MetaChange m : s.metas()) {
                    metas.put(m.outputName(), m);
                }
                List<Field> in = inSchema(n, Edge.IN);
                List<String> list = new ArrayList<>();
                for (Field f : schemas.get(n.id())) {
                    Node.MetaChange m = metas.get(f.name());
                    String before = m == null ? f.name() : m.name();
                    String src = source.getOrDefault(before, before);
                    String expr = Sql.q(src);
                    if (m != null) {
                        // The field as the Select tab left it: its own metadata, with the length and precision given
                        // there.
                        Field orig = in.stream().filter(x -> x.name().equals(src)).findFirst().orElseThrow();
                        Node.Selection sel = selected.get(before);
                        Field from = new Field(before, orig.type(),
                                sel != null && sel.length() != null ? sel.length() : orig.length(),
                                sel != null && sel.precision() != null ? sel.precision() : orig.precision(),
                                orig.mask(), orig.text());
                        expr = SelectMetaSql.convert(n.id(), expr, from, m, flavor);
                    }
                    list.add(expr + " AS " + Sql.q(f.name()));
                }
                return List.of(new Cte(name, "SELECT " + String.join(", ", list) + " FROM " + in(n, Edge.IN)));
            }
            case Node.Calculator c -> {
                return calculator(c, name);
            }
            case Node.Sort s -> {
                return List.of(new Cte(name, "SELECT " + cols(inSchema(n, Edge.IN)) + " FROM " + in(n, Edge.IN)));
            }
            case Node.GroupBy g -> {
                if (g.window() == null) {
                    return List.of(new Cte(name, groupBy(g, in(g, Edge.IN), "", "")));
                }
                if (!flavor.supportsWindows()) {
                    throw new io.github.rmansoor.ktra.ir.PlanException(g.id() + ": a window needs a streaming run on "
                            + "Flink (--target flink --mode streaming)");
                }
                Node.Window w = g.window();
                String time;
                List<Cte> out = new ArrayList<>();
                String table;
                if (w.timeField() == null) {
                    // Processing time, added just before the window (Flink takes PROCTIME() from a query).
                    String withTime = name + "_pt";
                    out.add(new Cte(withTime, "SELECT *, PROCTIME() AS `__ktra_pt` FROM " + in(g, Edge.IN)));
                    table = Sql.q(withTime);
                    time = "`__ktra_pt`";
                } else {
                    table = in(g, Edge.IN);
                    time = Sql.q(EventTime.COLUMN);
                }
                String from = "TABLE(TUMBLE(TABLE " + table + ", DESCRIPTOR(" + time + "), "
                        + EventTime.interval(w.size()) + "))";
                out.add(new Cte(name, groupBy(g, from, "window_start AS " + Sql.q(w.startField())
                        + ", window_end AS " + Sql.q(w.endField()), "window_start, window_end")));
                return out;
            }
            case Node.Join j -> {
                return List.of(new Cte(name, join(j)));
            }
            case Node.Switch sw -> {
                return switchCtes(sw, name);
            }
            case Node.Concat cc -> {
                return List.of(new Cte(name, ConcatSql.select(cc, inSchema(n, Edge.IN), flavor) + " FROM "
                        + in(n, Edge.IN)));
            }
            case Node.Distinct d -> {
                List<Field> sc = inSchema(n, Edge.IN);
                if (!d.compareFields().isEmpty() && !new java.util.HashSet<>(d.compareFields())
                        .equals(sc.stream().map(Field::name).collect(Collectors.toSet()))) {
                    throw new io.github.rmansoor.ktra.ir.PlanException(n.id() + ": comparing only some fields "
                            + d.compareFields() + " is not supported. Kettle keeps the first row of each run, and SQL "
                            + "has no first row. List all fields of the input, or none, to compare whole rows");
                }
                String sql = d.countField() == null || d.countField().isEmpty()
                        ? "SELECT DISTINCT " + cols(sc) + " FROM " + in(n, Edge.IN)
                        : "SELECT " + cols(sc) + ", CAST(COUNT(*) AS " + flavor.type(DataType.INTEGER) + ") AS "
                        + Sql.q(d.countField()) + " FROM " + in(n, Edge.IN) + " GROUP BY " + cols(sc);
                return List.of(new Cte(name, sql));
            }
            case Node.Rewrite r -> {
                return List.of(new Cte(name, "SELECT " + RewriteSql.selectList(r, inSchema(n, Edge.IN), flavor)
                        + " FROM " + in(n, Edge.IN)));
            }
            case Node.Append a -> {
                String cols = cols(schemas.get(n.id()));
                return List.of(new Cte(name, "SELECT " + cols + " FROM " + in(n, Edge.HEAD) + " UNION ALL SELECT "
                        + cols + " FROM " + in(n, Edge.TAIL)));
            }
            case Node.KafkaSource k -> {
                return List.of(new Cte(name, flavor.kafkaSource(k, name, setup)));
            }
            case Node.TableSource t -> {
                if (!flavor.supportsTables()) {
                    throw new io.github.rmansoor.ktra.ir.PlanException(n.id() + ": Table Input needs the Spark SQL "
                            + "or Databricks dialect. Flink cannot query catalog tables yet");
                }
                String select = t.fields().stream().map(x -> "CAST(" + Sql.q(x.name()) + " AS "
                        + flavor.type(x.type()) + ") AS " + Sql.q(x.name())).collect(Collectors.joining(", "));
                return List.of(new Cte(name, "SELECT " + select + " FROM (" + t.sql() + ") AS q"
                        + (t.limit() > 0 ? " LIMIT " + t.limit() : "")));
            }
            case Node.Sink s -> {
                return List.of();
            }
        }
    }

    /** One CTE for each used output port of a switch. A row goes to every case it matches, else to the default. */
    private List<Cte> switchCtes(Node.Switch sw, String name) {
        List<Field> sc = inSchema(sw, Edge.IN);
        String col = Sql.q(sw.field());
        ExprSql lit = new ExprSql(sc, sw.id(), flavor);
        java.util.function.Function<Node.SwitchCase, String> matches = c -> {
            if (c.value() == null || c.value().isEmpty()) {
                return "(" + col + " IS NULL)";
            }
            String v = lit.literal(new Expr.Lit(sw.valueType(), c.value()));
            return "COALESCE(" + col + " = " + v + ", FALSE)";
        };
        List<String> ports = Plan.outputPorts(sw);
        List<Cte> out = new ArrayList<>();
        for (int i = 0; i < ports.size(); i++) {
            String port = ports.get(i);
            boolean used = plan.outgoing(sw.id()).stream().anyMatch(e -> e.fromPort().equals(port));
            if (!used) {
                continue;
            }
            String where;
            if (port.equals(Edge.DEFAULT)) {
                String any = sw.cases().stream().map(matches).collect(Collectors.joining(" OR "));
                where = any.isEmpty() ? "TRUE" : "NOT (" + any + ")";
            } else {
                String target = port.substring(Edge.CASE_PREFIX.length());
                where = sw.cases().stream().filter(c -> c.target().equals(target)).map(matches)
                        .collect(Collectors.joining(" OR "));
            }
            out.add(new Cte(name + "_p" + i, "SELECT " + cols(sc) + " FROM " + in(sw, Edge.IN) + " WHERE " + where));
        }
        return out;
    }

    private List<Cte> calculator(Node.Calculator c, String name) {
        List<Field> cur = new ArrayList<>(inSchema(c, Edge.IN));
        String prev = in(c, Edge.IN);
        List<Cte> out = new ArrayList<>();
        for (int i = 0; i < c.calcs().size(); i++) {
            Node.Calc calc = c.calcs().get(i);
            String value = new ExprSql(cur, c.id(), flavor).sql(calc.expr());
            List<Field> keep = cur.stream().filter(f -> !f.name().equals(calc.field())).toList();
            String list = (keep.isEmpty() ? "" : cols(keep) + ", ")
                    + "CAST(" + value + " AS " + flavor.type(calc.type()) + ") AS " + Sql.q(calc.field());
            String cte = name + "_c" + i;
            out.add(new Cte(cte, "SELECT " + list + " FROM " + prev));
            prev = Sql.q(cte);
            cur = new ArrayList<>(keep);
            cur.add(new Field(calc.field(), calc.type()));
        }
        List<Field> fin = schemas.get(c.id());
        out.add(new Cte(name, "SELECT " + cols(fin) + " FROM " + prev));
        return out;
    }

    /**
     * The aggregation of a Group By over {@code from}. A window adds its start and end after the group fields
     * ({@code windowSelect}) and to the grouping ({@code windowGroup}).
     */
    private String groupBy(Node.GroupBy g, String from, String windowSelect, String windowGroup) {
        List<Field> in = inSchema(g, Edge.IN);
        List<String> select = new ArrayList<>();
        for (String f : g.groupFields()) {
            select.add(Sql.q(f));
        }
        if (!windowSelect.isEmpty()) {
            select.add(windowSelect);
        }
        int offset = g.groupFields().size() + (g.window() == null ? 0 : 2);
        List<Field> out = schemas.get(g.id());
        for (int i = 0; i < g.aggs().size(); i++) {
            Node.Agg a = g.aggs().get(i);
            String subject = a.subject() == null ? "" : Sql.q(a.subject());
            String agg = switch (a.fn()) {
                case SUM -> "SUM(" + subject + ")";
                case AVERAGE -> "AVG(" + subject + ")";
                case MIN -> "MIN(" + subject + ")";
                case MAX -> "MAX(" + subject + ")";
                case COUNT_NON_NULL -> "COUNT(" + subject + ")";
                case COUNT_ROWS -> "COUNT(*)";
                case COUNT_DISTINCT -> "COUNT(DISTINCT " + subject + ")";
            };
            DataType type = out.get(offset + i).type();
            select.add("CAST(" + agg + " AS " + flavor.type(type) + ") AS " + Sql.q(a.name()));
        }
        List<String> grouping = new ArrayList<>();
        if (!windowGroup.isEmpty()) {
            grouping.add(windowGroup);
        }
        g.groupFields().forEach(f -> grouping.add(Sql.q(f)));
        String groupClause = grouping.isEmpty() ? "" : " GROUP BY " + String.join(", ", grouping);
        return "SELECT " + String.join(", ", select) + " FROM " + from + groupClause;
    }

    private String join(Node.Join j) {
        List<Field> left = inSchema(j, Edge.LEFT);
        List<Field> right = inSchema(j, Edge.RIGHT);
        String list = left.stream().map(f -> "l." + Sql.q(f.name()) + " AS " + Sql.q(f.name()))
                .collect(Collectors.joining(", ")) + ", "
                + right.stream().map(f -> "r." + Sql.q(f.name()) + " AS " + Sql.q(f.name()))
                .collect(Collectors.joining(", "));
        List<String> on = new ArrayList<>();
        for (int i = 0; i < j.leftKeys().size(); i++) {
            on.add("l." + Sql.q(j.leftKeys().get(i)) + " = r." + Sql.q(j.rightKeys().get(i)));
        }
        String kind = switch (j.joinType()) {
            case INNER -> "INNER JOIN";
            case LEFT_OUTER -> "LEFT OUTER JOIN";
            case RIGHT_OUTER -> "RIGHT OUTER JOIN";
            case FULL_OUTER -> "FULL OUTER JOIN";
        };
        return "SELECT " + list + " FROM " + in(j, Edge.LEFT) + " l " + kind + " " + in(j, Edge.RIGHT) + " r ON "
                + String.join(" AND ", on);
    }

    /**
     * The order in which the rows of a node's output are known to be sorted. A CTE does not keep its order, so the
     * sink applies this order itself.
     */
    List<Node.SortKey> ordering(Node n) {
        List<Node.SortKey> cached = orderings.get(n.id());
        if (cached != null) {
            return cached;
        }
        List<Node.SortKey> res = computeOrdering(n);
        orderings.put(n.id(), res);
        return res;
    }

    private List<Node.SortKey> upstream(Node n) {
        return ordering(plan.node(plan.inputEdge(n.id(), Edge.IN).orElseThrow().from()));
    }

    private List<Node.SortKey> computeOrdering(Node n) {
        switch (n) {
            case Node.Sort s -> {
                return s.keys();
            }
            case Node.Filter f -> {
                return upstream(n);
            }
            case Node.Switch sw -> {
                return upstream(n);
            }
            case Node.Concat cc -> {
                Set<String> removed = new java.util.HashSet<>();
                if (cc.removeSelected()) {
                    if (cc.fields().isEmpty()) {
                        return List.of();
                    }
                    cc.fields().forEach(f -> removed.add(f.name()));
                }
                List<Node.SortKey> out = new ArrayList<>();
                for (Node.SortKey k : upstream(n)) {
                    if (removed.contains(k.field())) {
                        break;
                    }
                    out.add(k);
                }
                return out;
            }
            case Node.Calculator c -> {
                Set<String> written = c.calcs().stream().map(Node.Calc::field).collect(Collectors.toSet());
                List<Node.SortKey> out = new ArrayList<>();
                for (Node.SortKey k : upstream(n)) {
                    if (written.contains(k.field())) {
                        break;
                    }
                    out.add(k);
                }
                return out;
            }
            case Node.Select s -> {
                Map<String, String> renamed = new HashMap<>();
                Set<String> present = new TreeSet<>(schemas.get(n.id()).stream().map(Field::name).toList());
                for (Node.Selection sel : s.selections()) {
                    renamed.put(sel.name(), sel.outputName());
                }
                List<Node.SortKey> out = new ArrayList<>();
                for (Node.SortKey k : upstream(n)) {
                    String target = renamed.getOrDefault(k.field(), s.selections().isEmpty() || s.keepUnspecified()
                            ? k.field() : null);
                    for (Node.MetaChange m : s.metas()) {
                        if (target != null && m.name().equals(target)) {
                            // A new type orders differently; a rename keeps the order under the new name.
                            target = m.type() == null ? m.outputName() : null;
                        }
                    }
                    if (target == null || !present.contains(target)) {
                        break;
                    }
                    out.add(new Node.SortKey(target, k.ascending(), k.caseSensitive()));
                }
                return out;
            }
            case Node.Rewrite r -> {
                Set<String> changed = r.ops().stream().filter(o -> o.target() == null || o.target().isEmpty())
                        .map(Node.RewriteOp::field).collect(Collectors.toSet());
                List<Node.SortKey> out = new ArrayList<>();
                for (Node.SortKey k : upstream(n)) {
                    if (changed.contains(k.field())) {
                        break;
                    }
                    out.add(k);
                }
                return out;
            }
            case Node.GroupBy g -> {
                List<Node.SortKey> in = upstream(n);
                int k = g.groupFields().size();
                if (in.size() >= k && k > 0) {
                    for (int i = 0; i < k; i++) {
                        if (!in.get(i).field().equals(g.groupFields().get(i))) {
                            return List.of();
                        }
                    }
                    return in.subList(0, k);
                }
                return List.of();
            }
            default -> {
                return List.of();
            }
        }
    }
}
