package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.ir.PlanJson;
import io.github.rmansoor.ktra.ir.SchemaInference;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KtrCompilerTest {

    private static final Path EXAMPLES = Path.of("..", "examples");

    @Test
    void ordersExampleCompilesToTheExpectedGraph() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("orders/orders.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Plan plan = r.plan();
        assertEquals("orders_by_customer", plan.name());
        assertEquals(7, plan.nodes().size());
        assertTrue(plan.edges().contains(new Edge("Valid", Edge.TRUE, "Calc", Edge.IN)));
        assertTrue(plan.edges().contains(new Edge("Valid", Edge.FALSE, "Rejected", Edge.IN)));

        Node.CsvSource src = (Node.CsvSource) plan.node("Orders");
        assertEquals("examples/orders/orders.csv", src.path());
        assertEquals("yyyy-MM-dd", src.fields().get(4).format());
        assertEquals(Node.Trim.BOTH, src.fields().get(1).trim());

        Node.Filter filter = (Node.Filter) plan.node("Valid");
        Expr.Bin and = assertInstanceOf(Expr.Bin.class, filter.condition());
        assertEquals(Expr.BinOp.AND, and.op());

        Map<String, List<Field>> schemas = SchemaInference.infer(plan);
        assertEquals(List.of(new Field("customer", DataType.STRING), new Field("revenue", DataType.NUMBER),
                new Field("orders", DataType.INTEGER)), schemas.get("Totals"));
    }

    @Test
    void parametersOverrideDefaults() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("orders/orders.ktr"),
                Map.of("INPUT_DIR", "/volumes/in", "OUTPUT_DIR", "/volumes/out"));
        Node.CsvSource src = (Node.CsvSource) r.plan().node("Orders");
        assertEquals("/volumes/in/orders.csv", src.path());
        assertEquals("/volumes/out/customer_totals", ((Node.TextSink) r.plan().node("Out")).path());
    }

    @Test
    void joinExampleKeepsLeftAndRightInputs() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("join/join.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Plan plan = r.plan();
        assertTrue(plan.edges().contains(new Edge("Sort customers", Edge.OUT, "Join", Edge.LEFT)));
        assertTrue(plan.edges().contains(new Edge("Sort regions", Edge.OUT, "Join", Edge.RIGHT)));
        Node.Join join = (Node.Join) plan.node("Join");
        assertEquals(Node.JoinType.LEFT_OUTER, join.joinType());
        assertEquals(List.of("customer", "cust_id", "region_name").size(),
                SchemaInference.infer(plan).get("Pick").size());
        // Both inputs come from Sort Rows, so there is no unsorted-input warning.
        assertTrue(r.diagnostics().stream().noneMatch(d -> d.severity() == Diagnostic.Severity.WARN),
                r.diagnostics().toString());
    }

    @Test
    void compiledPlanSurvivesJson() throws IOException {
        Plan plan = KtrCompiler.compile(EXAMPLES.resolve("orders/orders.ktr"), Map.of()).planOrThrow();
        assertEquals(plan, PlanJson.fromJson(PlanJson.toJson(plan)));
    }

    private static CompileResult compileXml(String xml) {
        return KtrCompiler.compile(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)), "t", Map.of());
    }

    @Test
    void unsupportedStepIsAnErrorThatNamesTheStep() {
        CompileResult r = compileXml("<transformation><step><name>Weird</name><type>DBLookup</type></step>"
                + "</transformation>");
        assertTrue(r.hasErrors());
        assertNull(r.plan());
        assertTrue(r.diagnostics().stream().anyMatch(d -> "Weird".equals(d.node())
                && d.message().contains("DBLookup")), r.diagnostics().toString());
        assertThrows(IllegalStateException.class, r::planOrThrow);
    }

    @Test
    void doctypeIsRefused() {
        CompileResult r = compileXml("<?xml version=\"1.0\"?><!DOCTYPE x [<!ENTITY e SYSTEM \"file:///etc/passwd\">]>"
                + "<transformation>&e;</transformation>");
        assertTrue(r.hasErrors());
        assertNotNull(r.diagnostics().get(0).message());
    }

    @Test
    void distributeToSeveralStepsIsRejected() {
        String xml = """
                <transformation>
                  <order>
                    <hop><from>A</from><to>B</to><enabled>Y</enabled></hop>
                    <hop><from>A</from><to>C</to><enabled>Y</enabled></hop>
                  </order>
                  <step><name>A</name><type>CsvInput</type><distribute>Y</distribute><filename>/x.csv</filename>
                    <header>N</header><fields><field><name>a</name><type>String</type></field></fields></step>
                  <step><name>B</name><type>TextFileOutput</type><file><name>/b</name></file></step>
                  <step><name>C</name><type>TextFileOutput</type><file><name>/c</name></file></step>
                </transformation>""";
        CompileResult r = compileXml(xml);
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR
                && d.message().contains("distribute")), r.diagnostics().toString());
    }

    @Test
    void groupByWithoutSortedInputWarns() {
        String xml = """
                <transformation>
                  <order>
                    <hop><from>A</from><to>G</to><enabled>Y</enabled></hop>
                    <hop><from>G</from><to>O</to><enabled>Y</enabled></hop>
                  </order>
                  <step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>
                    <fields><field><name>k</name><type>String</type></field></fields></step>
                  <step><name>G</name><type>GroupBy</type><group><field><name>k</name></field></group>
                    <fields><field><aggregate>n</aggregate><subject>k</subject><type>COUNT_ANY</type></field></fields></step>
                  <step><name>O</name><type>TextFileOutput</type><file><name>/o</name></file></step>
                </transformation>""";
        CompileResult r = compileXml(xml);
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.WARN
                && "G".equals(d.node())), r.diagnostics().toString());
    }

    @Test
    void inListSplitsOnUnescapedSemicolons() {
        assertEquals(List.of("a", "b;c", "d"), ConditionParser.splitList("a;b\\;c;d"));
    }
}
