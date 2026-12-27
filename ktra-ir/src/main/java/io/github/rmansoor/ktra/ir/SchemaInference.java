// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Computes the output columns of every node and checks that the columns a node uses exist. */
public final class SchemaInference {

    private SchemaInference() {
    }

    /** Output schema by node id. A sink maps to the schema it receives. */
    public static Map<String, List<Field>> infer(Plan plan) {
        plan.validate();
        Map<String, List<Field>> out = new LinkedHashMap<>();
        for (Node node : plan.topologicalOrder()) {
            out.put(node.id(), outputOf(plan, node, out));
        }
        return out;
    }

    private static List<Field> input(Plan plan, Node node, String port, Map<String, List<Field>> done) {
        Edge e = plan.inputEdge(node.id(), port).orElseThrow();
        return done.get(e.from());
    }

    private static List<Field> outputOf(Plan plan, Node node, Map<String, List<Field>> done) {
        switch (node) {
            case Node.CsvSource s -> {
                List<Field> fields = new ArrayList<>();
                for (Node.CsvField f : s.fields()) {
                    fields.add(new Field(f.name(), f.type(), f.length(), f.precision(), f.format(), true));
                }
                requireDistinct(node.id(), fields);
                return fields;
            }
            case Node.TableSource t -> {
                List<Field> fields = new ArrayList<>(t.fields());
                if (fields.isEmpty()) {
                    throw new PlanException(node.id() + ": the query has no columns");
                }
                requireDistinct(node.id(), fields);
                return fields;
            }
            case Node.KafkaSource k -> {
                if (k.topics().isEmpty()) {
                    throw new PlanException(node.id() + ": no topic");
                }
                List<Field> fields = new ArrayList<>();
                for (Node.KafkaField f : k.fields()) {
                    boolean ok = switch (f.column()) {
                        case KEY, MESSAGE -> f.type() == DataType.STRING || f.type() == DataType.INTEGER;
                        case TOPIC -> f.type() == DataType.STRING;
                        case PARTITION, OFFSET, TIMESTAMP -> f.type() == DataType.INTEGER;
                    };
                    if (!ok) {
                        throw new PlanException(node.id() + ": the " + f.column() + " field '" + f.name()
                                + "' cannot be " + f.type());
                    }
                    fields.add(new Field(f.name(), f.type()));
                }
                if (fields.isEmpty()) {
                    throw new PlanException(node.id() + ": no output fields");
                }
                requireDistinct(node.id(), fields);
                return fields;
            }
            case Node.KafkaSink k -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                for (String name : new String[] {k.keyField(), k.messageField()}) {
                    if (name == null || name.isEmpty()) {
                        continue;
                    }
                    DataType t = find(in, name, node.id()).type();
                    if (t != DataType.STRING && t != DataType.INTEGER) {
                        throw new PlanException(node.id() + ": the field '" + name + "' is " + t
                                + ". Kafka messages and keys can be sent from text or integer fields");
                    }
                }
                if (k.messageField().isEmpty()) {
                    throw new PlanException(node.id() + ": no message field");
                }
                return in;
            }
            case Node.UpsertSink u -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                if (u.keys().isEmpty() || u.values().isEmpty()) {
                    throw new PlanException(node.id() + ": Insert/Update needs at least one key and one value");
                }
                u.keys().forEach(k -> find(in, k.stream(), node.id()));
                u.values().forEach(v -> find(in, v.stream(), node.id()));
                return in;
            }
            case Node.TableSink t -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                for (Node.ColumnMapping m : t.columns()) {
                    find(in, m.stream(), node.id());
                }
                return in;
            }
            case Node.Filter f -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                typeOf(f.condition(), in, node.id());
                return in;
            }
            case Node.Select s -> {
                return selectOutput(s, input(plan, node, Edge.IN, done));
            }
            case Node.RowGenerator g -> {
                List<Field> fields = new ArrayList<>();
                for (Node.Calc calc : g.fields()) {
                    fields.add(new Field(calc.field(), calc.type(), calc.length(), calc.precision(), calc.mask()));
                }
                requireDistinct(node.id(), fields);
                return fields;
            }
            case Node.Sequence q -> {
                List<Field> cur = new ArrayList<>(input(plan, node, Edge.IN, done));
                if (cur.stream().anyMatch(f -> f.name().equals(q.field()))) {
                    throw new PlanException(node.id() + ": the field '" + q.field() + "' already exists");
                }
                // PDI 10.1 gives the value an Integer with the Integer mask and no length.
                cur.add(new Field(q.field(), DataType.INTEGER, null, 0, "####0;-####0"));
                return cur;
            }
            case Node.Calculator c -> {
                List<Field> cur = new ArrayList<>(input(plan, node, Edge.IN, done));
                for (Node.Calc calc : c.calcs()) {
                    typeOf(calc.expr(), cur, node.id());
                    if (cur.stream().anyMatch(f -> f.name().equals(calc.field()))) {
                        throw new PlanException(node.id() + ": the field '" + calc.field() + "' already exists. "
                                + "Kettle would rename the result to '" + calc.field() + "_1'. Use a new name");
                    }
                    cur.add(new Field(calc.field(), calc.type(), calc.length(), calc.precision(), calc.mask()));
                }
                List<String> drop = c.calcs().stream().filter(Node.Calc::remove).map(Node.Calc::field).toList();
                cur.removeIf(f -> drop.contains(f.name()));
                return cur;
            }
            case Node.Sort s -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                for (Node.SortKey k : s.keys()) {
                    find(in, k.field(), node.id());
                }
                return in;
            }
            case Node.GroupBy g -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                List<Field> res = new ArrayList<>();
                for (String name : g.groupFields()) {
                    res.add(find(in, name, node.id()));
                }
                if (g.window() != null) {
                    res.add(new Field(g.window().startField(), DataType.DATE));
                    res.add(new Field(g.window().endField(), DataType.DATE));
                }
                for (Node.Agg a : g.aggs()) {
                    DataType t = aggType(a, in, node.id());
                    // As Kettle's Group By runs: MIN and MAX copy the subject's metadata; sums, averages and counts
                    // have none (checked with PDI 10.1, examples/formats).
                    boolean copies = a.fn() == Node.AggFn.MIN || a.fn() == Node.AggFn.MAX;
                    res.add(copies ? find(in, a.subject(), node.id()).named(a.name()) : new Field(a.name(), t));
                }
                requireDistinct(node.id(), res);
                return res;
            }
            case Node.DbLookup d -> {
                List<Field> main = input(plan, node, Edge.IN, done);
                for (Node.DbKey k : d.keys()) {
                    if (k.stream() != null && !k.stream().isEmpty()) {
                        find(main, k.stream(), node.id());
                    }
                    if (k.stream2() != null && !k.stream2().isEmpty()) {
                        find(main, k.stream2(), node.id());
                    }
                }
                List<Field> res = new ArrayList<>(main);
                res.addAll(d.fields());
                requireDistinct(node.id(), res);
                return res;
            }
            case Node.StreamLookup l -> {
                List<Field> main = input(plan, node, Edge.IN, done);
                List<Field> look = input(plan, node, Edge.LOOKUP, done);
                if (l.keys().isEmpty() || l.keys().size() != l.lookupKeys().size()) {
                    throw new PlanException(node.id() + ": Stream Lookup needs at least one key, with a field on "
                            + "both sides");
                }
                for (int i = 0; i < l.keys().size(); i++) {
                    Field a = find(main, l.keys().get(i), node.id());
                    Field b = find(look, l.lookupKeys().get(i), node.id());
                    if (a.type() != b.type()) {
                        throw new PlanException(node.id() + ": key '" + a.name() + "' is " + a.type() + " but '"
                                + b.name() + "' is " + b.type());
                    }
                }
                List<Field> res = new ArrayList<>(main);
                for (Node.LookupValue v : l.values()) {
                    res.add(find(look, v.field(), node.id()).named(v.outputName()));
                }
                requireDistinct(node.id(), res);
                return res;
            }
            case Node.Join j -> {
                List<Field> left = input(plan, node, Edge.LEFT, done);
                List<Field> right = input(plan, node, Edge.RIGHT, done);
                if (j.leftKeys().isEmpty() || j.leftKeys().size() != j.rightKeys().size()) {
                    throw new PlanException(node.id() + ": join needs the same, non-zero number of keys on both sides");
                }
                for (String k : j.leftKeys()) {
                    find(left, k, node.id());
                }
                for (String k : j.rightKeys()) {
                    find(right, k, node.id());
                }
                List<Field> res = new ArrayList<>(left);
                res.addAll(right);
                requireDistinct(node.id(), res);
                return res;
            }
            case Node.Rewrite r -> {
                return rewriteOutput(r, input(plan, node, Edge.IN, done));
            }
            case Node.Switch sw -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                Field f = find(in, sw.field(), node.id());
                if (f.type() != sw.valueType()) {
                    throw new PlanException(node.id() + ": the case values are " + sw.valueType() + " but field '"
                            + f.name() + "' is " + f.type());
                }
                if (sw.valueType() != DataType.STRING && sw.valueType() != DataType.INTEGER) {
                    throw new PlanException(node.id() + ": switching on " + sw.valueType() + " is not supported");
                }
                if (sw.valueType() == DataType.INTEGER) {
                    for (Node.SwitchCase c : sw.cases()) {
                        if (c.value() != null) {
                            try {
                                Long.parseLong(c.value().trim());
                            } catch (NumberFormatException e) {
                                throw new PlanException(node.id() + ": '" + c.value() + "' is not an integer");
                            }
                        }
                    }
                }
                return in;
            }
            case Node.Concat cc -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                List<Field> used = new ArrayList<>();
                if (cc.fields().isEmpty()) {
                    used.addAll(in);
                } else {
                    for (Node.ConcatField cf : cc.fields()) {
                        used.add(find(in, cf.name(), node.id()));
                    }
                }
                for (Field f : used) {
                    boolean ok = cc.fastDump()
                            ? f.type() == DataType.STRING || f.type() == DataType.INTEGER
                                    || f.type() == DataType.BOOLEAN
                            : true;
                    if (!ok) {
                        throw new PlanException(node.id() + ": field '" + f.name() + "' is " + f.type()
                                + ". With 'fast data dump' only text, integer and boolean fields are supported, "
                                + "because Kettle then writes the raw Java value");
                    }
                }
                List<Field> res = new ArrayList<>(in);
                if (cc.removeSelected()) {
                    res.removeIf(f -> used.stream().anyMatch(u -> u.name().equals(f.name())));
                }
                if (res.stream().anyMatch(f -> f.name().equals(cc.target()))) {
                    throw new PlanException(node.id() + ": the field '" + cc.target() + "' already exists. Kettle "
                            + "would rename it to '" + cc.target() + "_1'. Use a new name");
                }
                res.add(new Field(cc.target(), DataType.STRING, cc.targetLength(), null, null));
                return res;
            }
            case Node.Distinct d -> {
                List<Field> res = new ArrayList<>(input(plan, node, Edge.IN, done));
                if (d.countField() != null && !d.countField().isEmpty()) {
                    if (res.stream().anyMatch(x -> x.name().equals(d.countField()))) {
                        throw new PlanException(node.id() + ": the field '" + d.countField() + "' already exists. "
                                + "Kettle would rename it to '" + d.countField() + "_1'. Use a new name");
                    }
                    res.add(new Field(d.countField(), DataType.INTEGER));
                }
                return res;
            }
            case Node.Append a -> {
                List<Field> head = input(plan, node, Edge.HEAD, done);
                List<Field> tail = input(plan, node, Edge.TAIL, done);
                boolean same = head.size() == tail.size();
                for (int i = 0; same && i < head.size(); i++) {
                    same = head.get(i).sameLayout(tail.get(i));
                }
                if (!same) {
                    throw new PlanException(node.id() + ": both inputs must have the same fields in the same "
                            + "order and with the same types. Head: " + head + ", tail: " + tail);
                }
                return head;
            }
            case Node.TextSink t -> {
                List<Field> in = input(plan, node, Edge.IN, done);
                for (String name : t.fields()) {
                    find(in, name, node.id());
                }
                return in;
            }
        }
    }

    private static List<Field> selectOutput(Node.Select s, List<Field> in) {
        List<Field> res = new ArrayList<>();
        if (s.selections().isEmpty()) {
            res.addAll(in);
        } else {
            Set<String> selected = new HashSet<>();
            for (Node.Selection sel : s.selections()) {
                Field f = find(in, sel.name(), s.id());
                selected.add(sel.name());
                res.add(new Field(sel.outputName(), f.type(), sel.length() != null ? sel.length() : f.length(),
                        sel.precision() != null ? sel.precision() : f.precision(), f.mask(), f.text()));
            }
            if (s.keepUnspecified()) {
                TreeSet<String> extra = new TreeSet<>();
                for (Field f : in) {
                    if (!selected.contains(f.name())) {
                        extra.add(f.name());
                    }
                }
                for (String name : extra) {
                    res.add(find(in, name, s.id()));
                }
            }
        }
        for (String name : s.removes()) {
            if (res.stream().noneMatch(f -> f.name().equals(name))) {
                throw new PlanException(s.id() + ": cannot remove unknown field '" + name + "'");
            }
            res.removeIf(f -> f.name().equals(name));
        }
        // The Meta-data tab, on the fields as selected and renamed: a copy of the field with the new type, and the
        // length, precision and conversion mask given (PDI 10.1 SelectValuesMeta.getMetadataFields).
        for (Node.MetaChange m : s.metas()) {
            int at = -1;
            for (int i = 0; i < res.size(); i++) {
                if (res.get(i).name().equals(m.name())) {
                    at = i;
                }
            }
            if (at < 0) {
                throw new PlanException(s.id() + ": the Meta-data tab names the unknown field '" + m.name() + "'");
            }
            Field f = res.get(at);
            res.set(at, new Field(m.outputName(), m.type() != null ? m.type() : f.type(),
                    m.length() != null ? m.length() : f.length(), m.precision() != null ? m.precision() : f.precision(),
                    m.mask() != null ? m.mask() : f.mask(), m.type() == null || m.type() == f.type() ? f.text() : null));
        }
        requireDistinct(s.id(), res);
        return res;
    }

    private static List<Field> rewriteOutput(Node.Rewrite r, List<Field> in) {
        List<Field> res = new ArrayList<>(in);
        Set<String> used = new HashSet<>();
        List<Field> appended = new ArrayList<>();
        for (Node.RewriteOp op : r.ops()) {
            Field f = find(in, op.field(), r.id());
            if (!used.add(op.field())) {
                throw new PlanException(r.id() + ": field '" + op.field() + "' is used by two operations");
            }
            List<DataType> allowed = switch (op) {
                case Node.MapValues m -> List.of(DataType.STRING, DataType.INTEGER);
                case Node.FillNull n -> List.of(DataType.STRING, DataType.INTEGER, DataType.NUMBER,
                        DataType.BIGNUMBER, DataType.BOOLEAN);
                case Node.StringFn s -> List.of(DataType.STRING);
                case Node.ReplaceText t -> List.of(DataType.STRING);
                case Node.NumberRange n -> List.of(DataType.INTEGER, DataType.NUMBER, DataType.BIGNUMBER);
            };
            if (!allowed.contains(f.type())) {
                throw new PlanException(r.id() + ": field '" + f.name() + "' is " + f.type()
                        + ", this operation works on " + allowed);
            }
            if (op.target() != null && !op.target().isEmpty()) {
                if (in.stream().anyMatch(x -> x.name().equals(op.target()))
                        || appended.stream().anyMatch(x -> x.name().equals(op.target()))) {
                    throw new PlanException(r.id() + ": the field '" + op.target() + "' already exists. Kettle "
                            + "would rename the result to '" + op.target() + "_1'. Use a new name");
                }
                appended.add(targetField(op));
            }
        }
        res.addAll(appended);
        return res;
    }

    /**
     * The new field a rewrite writes to, with the length Kettle gives it: Value Mapper the longest result or default,
     * String Operations 100, Number Ranges 255, Replace in String none.
     */
    private static Field targetField(Node.RewriteOp op) {
        Integer length = switch (op) {
            case Node.MapValues m -> {
                int max = m.nonMatchDefault() == null ? -1 : m.nonMatchDefault().length();
                for (Node.ValueMapping v : m.mappings()) {
                    if (v.result() != null) {
                        max = Math.max(max, v.result().length());
                    }
                }
                yield max;
            }
            case Node.StringFn s -> 100;
            case Node.NumberRange n -> 255;
            case Node.ReplaceText t -> null;
            case Node.FillNull n -> null;
        };
        return new Field(op.target(), DataType.STRING, length, null, null);
    }

    private static DataType aggType(Node.Agg a, List<Field> in, String nodeId) {
        switch (a.fn()) {
            case COUNT_NON_NULL, COUNT_DISTINCT -> {
                find(in, require(a), nodeId);
                return DataType.INTEGER;
            }
            case COUNT_ROWS -> {
                return DataType.INTEGER;
            }
            case SUM, MIN, MAX -> {
                DataType t = find(in, require(a), nodeId).type();
                if (a.fn() == Node.AggFn.SUM && !t.isNumeric()) {
                    throw new PlanException(nodeId + ": SUM needs a numeric field, '" + a.subject() + "' is " + t);
                }
                return t;
            }
            case AVERAGE -> {
                DataType t = find(in, require(a), nodeId).type();
                if (!t.isNumeric()) {
                    throw new PlanException(nodeId + ": AVERAGE needs a numeric field, '" + a.subject() + "' is " + t);
                }
                return t == DataType.BIGNUMBER ? DataType.BIGNUMBER : DataType.NUMBER;
            }
        }
        throw new PlanException("Unknown aggregate " + a.fn());
    }

    private static String require(Node.Agg a) {
        if (a.subject() == null || a.subject().isEmpty()) {
            throw new PlanException("Aggregate '" + a.name() + "' (" + a.fn() + ") needs a subject field");
        }
        return a.subject();
    }

    private static Field find(List<Field> fields, String name, String nodeId) {
        for (Field f : fields) {
            if (f.name().equals(name)) {
                return f;
            }
        }
        throw new PlanException(nodeId + ": unknown field '" + name + "', available: "
                + fields.stream().map(Field::name).toList());
    }

    private static void requireDistinct(String nodeId, List<Field> fields) {
        Set<String> seen = new HashSet<>();
        for (Field f : fields) {
            if (!seen.add(f.name())) {
                throw new PlanException(nodeId + ": duplicate output field '" + f.name() + "'");
            }
        }
    }

    /** Type of an expression over the given columns. Checks that the columns exist. */
    public static DataType typeOf(Expr e, List<Field> columns, String nodeId) {
        return switch (e) {
            case Expr.Col c -> find(columns, c.name(), nodeId).type();
            case Expr.Lit l -> l.type();
            case Expr.Bin b -> {
                DataType l = typeOf(b.left(), columns, nodeId);
                typeOf(b.right(), columns, nodeId);
                yield b.op().isArithmetic() ? l : DataType.BOOLEAN;
            }
            case Expr.Not n -> {
                typeOf(n.operand(), columns, nodeId);
                yield DataType.BOOLEAN;
            }
            case Expr.IsNull n -> {
                typeOf(n.operand(), columns, nodeId);
                yield DataType.BOOLEAN;
            }
            case Expr.StrTest t -> {
                typeOf(t.left(), columns, nodeId);
                typeOf(t.right(), columns, nodeId);
                yield DataType.BOOLEAN;
            }
            case Expr.InList i -> {
                typeOf(i.operand(), columns, nodeId);
                yield DataType.BOOLEAN;
            }
            case Expr.Cast c -> {
                typeOf(c.operand(), columns, nodeId);
                yield c.to();
            }
            case Expr.Call c -> {
                List<DataType> args = new ArrayList<>();
                for (Expr a : c.args()) {
                    args.add(typeOf(a, columns, nodeId));
                }
                yield switch (c.fn()) {
                    case ABS -> args.get(0);
                    case YEAR, MONTH, DAY_OF_MONTH, DAY_OF_YEAR -> DataType.INTEGER;
                    case ADD_DAYS -> DataType.DATE;
                };
            }
        };
    }
}
