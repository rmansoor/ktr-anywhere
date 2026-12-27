// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlanTest {

    private static Node.CsvSource source(String id) {
        return new Node.CsvSource(id, "/data/" + id + ".csv", ";", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("name", DataType.STRING, null, Node.Trim.NONE),
                new Node.CsvField("amount", DataType.NUMBER, null, Node.Trim.NONE)));
    }

    private static Plan samplePlan() {
        Node filter = new Node.Filter("f", new Expr.Bin(Expr.BinOp.GT, new Expr.Col("amount"),
                new Expr.Lit(DataType.NUMBER, "10")));
        Node group = new Node.GroupBy("g", List.of("name"),
                List.of(new Node.Agg("total", "amount", Node.AggFn.SUM),
                        new Node.Agg("n", null, Node.AggFn.COUNT_ROWS)));
        Node sink = new Node.TextSink("out", "/out/x", ";", "\"", true, List.of());
        return new Plan(Plan.CURRENT_VERSION, "t", List.of(source("src"), filter, group, sink),
                List.of(Edge.of("src", "f"),
                        new Edge("f", Edge.TRUE, "g", Edge.IN),
                        Edge.of("g", "out")));
    }

    @Test
    void jsonRoundTripKeepsThePlan() {
        Plan plan = samplePlan();
        Plan back = PlanJson.fromJson(PlanJson.toJson(plan));
        assertEquals(plan, back);
    }

    @Test
    void inferredSchemasFollowTheNodes() {
        Map<String, List<Field>> schemas = SchemaInference.infer(samplePlan());
        // A group field is the CSV field itself, still as the file input read it; the results are new values.
        assertEquals(List.of(new Field("name", DataType.STRING, null, null, null, true),
                new Field("total", DataType.NUMBER), new Field("n", DataType.INTEGER)), schemas.get("g"));
        assertEquals(schemas.get("g"), schemas.get("out"));
    }

    @Test
    void selectOrdersSelectedFieldsThenSortedExtrasAndDropsRemoves() {
        Node select = new Node.Select("s",
                List.of(new Node.Selection("name", "customer")), List.of("id"), true);
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(source("src"), select, new Node.TextSink("out", "/o", ",", null, false, List.of())),
                List.of(Edge.of("src", "s"), Edge.of("s", "out")));
        assertEquals(List.of(new Field("customer", DataType.STRING, null, null, null, true),
                new Field("amount", DataType.NUMBER, null, null, null, true)), SchemaInference.infer(plan).get("s"));
    }

    @Test
    void unknownFieldIsRejected() {
        Node filter = new Node.Filter("f", new Expr.IsNull(new Expr.Col("nope"), false));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(source("src"), filter, new Node.TextSink("out", "/o", ",", null, false, List.of())),
                List.of(Edge.of("src", "f"), new Edge("f", Edge.TRUE, "out", Edge.IN)));
        PlanException e = assertThrows(PlanException.class, () -> SchemaInference.infer(plan));
        assertTrue(e.getMessage().contains("unknown field 'nope'"), e.getMessage());
    }

    @Test
    void joinWithClashingNamesIsRejected() {
        Node join = new Node.Join("j", Node.JoinType.INNER, List.of("id"), List.of("id"));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(source("a"), source("b"), join,
                        new Node.TextSink("out", "/o", ",", null, false, List.of())),
                List.of(new Edge("a", Edge.OUT, "j", Edge.LEFT), new Edge("b", Edge.OUT, "j", Edge.RIGHT),
                        Edge.of("j", "out")));
        PlanException e = assertThrows(PlanException.class, () -> SchemaInference.infer(plan));
        assertTrue(e.getMessage().contains("duplicate output field"), e.getMessage());
    }

    @Test
    void cycleIsRejected() {
        Node a = new Node.Sort("a", List.of(new Node.SortKey("x", true, true)));
        Node b = new Node.Sort("b", List.of(new Node.SortKey("x", true, true)));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(a, b, new Node.TextSink("out", "/o", ",", null, false, List.of())),
                List.of(Edge.of("a", "b"), Edge.of("b", "a"), Edge.of("b", "out")));
        assertThrows(PlanException.class, plan::validate);
    }

    @Test
    void missingInputIsRejected() {
        Node filter = new Node.Filter("f", new Expr.Lit(DataType.BOOLEAN, "true"));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(filter, new Node.TextSink("out", "/o", ",", null, false, List.of())),
                List.of(new Edge("f", Edge.TRUE, "out", Edge.IN)));
        PlanException e = assertThrows(PlanException.class, plan::validate);
        assertTrue(e.getMessage().contains("needs exactly one input"), e.getMessage());
    }
}
