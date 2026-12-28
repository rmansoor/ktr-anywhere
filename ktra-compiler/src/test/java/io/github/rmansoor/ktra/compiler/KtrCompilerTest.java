// SPDX-License-Identifier: Apache-2.0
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
        assertEquals(List.of(new Field("customer", DataType.STRING, null, null, null, true),
                new Field("revenue", DataType.NUMBER), new Field("orders", DataType.INTEGER)), schemas.get("Totals"));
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
        // A full INPUT_DIR: a relative default would give the relative-path warning tested below.
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("join/join.ktr"),
                Map.of("INPUT_DIR", EXAMPLES.resolve("join").toString()));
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
        CompileResult r = compileXml("<transformation><step><name>Weird</name><type>ExcelInput</type></step>"
                + "</transformation>");
        assertTrue(r.hasErrors());
        assertNull(r.plan());
        assertTrue(r.diagnostics().stream().anyMatch(d -> "Weird".equals(d.node())
                && d.message().contains("ExcelInput")), r.diagnostics().toString());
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
    void distributeIsReadAsKettleReadsIt() {
        // Checked against XMLHandler.getTagValue and StepMeta.loadXML in PDI 10.1.
        assertTrue(KtrCompiler.distributes(null));
        assertTrue(KtrCompiler.distributes(""));
        assertTrue(KtrCompiler.distributes("Y"));
        assertTrue(KtrCompiler.distributes("y"));
        assertFalse(KtrCompiler.distributes("N"));
        assertFalse(KtrCompiler.distributes("yes"));
        assertFalse(KtrCompiler.distributes(" Y "));
    }

    @Test
    void aMissingDistributeTagMeansDistribute() {
        String xml = """
                <transformation>
                  <order>
                    <hop><from>A</from><to>B</to><enabled>Y</enabled></hop>
                    <hop><from>A</from><to>C</to><enabled>Y</enabled></hop>
                  </order>
                  <step><name>A</name><type>CsvInput</type><filename>/x.csv</filename>
                    <header>N</header><fields><field><name>a</name><type>String</type></field></fields></step>
                  <step><name>B</name><type>TextFileOutput</type><file><name>/b</name></file></step>
                  <step><name>C</name><type>TextFileOutput</type><file><name>/c</name></file></step>
                </transformation>""";
        CompileResult r = compileXml(xml);
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR
                && d.message().contains("distribute")), r.diagnostics().toString());
    }

    private static final String SELECT_META = """
            <transformation>
              <order><hop><from>A</from><to>S</to><enabled>Y</enabled></hop>
                <hop><from>S</from><to>B</to><enabled>Y</enabled></hop></order>
              <step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>
                <fields><field><name>a</name><type>String</type></field>
                  <field><name>b</name><type>String</type></field></fields></step>
              <step><name>S</name><type>SelectValues</type><fields>
                <field><name>a</name><rename/><length>4</length><precision>-2</precision></field>
                <field><name>b</name><rename/><length>-2</length><precision>-2</precision></field>
                <select_unspecified>N</select_unspecified>
                <meta><name>b</name><rename>n</rename><type>Integer</type><length>-2</length><precision>-2</precision>
                  <conversion_mask>#,##0</conversion_mask>OPTION</meta></fields></step>
              <step><name>B</name><type>TextFileOutput</type><file><name>/b</name></file></step>
            </transformation>""";

    @Test
    void selectValuesReadsTheSelectLengthsAndTheMetadataTab() {
        CompileResult r = compileXml(SELECT_META.replace("OPTION", "<decimal_symbol/>"));
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Node.Select s = (Node.Select) r.plan().node("S");
        assertEquals(new Node.Selection("a", null, 4, null), s.selections().get(0));
        assertEquals(List.of(new Node.MetaChange("b", "n", DataType.INTEGER, null, null, "#,##0")), s.metas());
        List<Field> out = SchemaInference.infer(r.plan()).get("S");
        assertEquals(new Field("a", DataType.STRING, 4, null, null, true), out.get(0));
        assertEquals(new Field("n", DataType.INTEGER, null, null, "#,##0"), out.get(1));
    }

    @Test
    void metadataOptionsThatAreNotDoneAreRefusedByName() {
        CompileResult r = compileXml(SELECT_META.replace("OPTION", "<decimal_symbol>,</decimal_symbol>"));
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR
                && d.message().contains("decimal_symbol")), r.diagnostics().toString());
    }

    /** Kettle replaces variables in a connection's server name, so the host check sees the real host. */
    @Test
    void theServerOfATableInputConnectionHasItsVariablesReplaced(@org.junit.jupiter.api.io.TempDir Path dir)
            throws IOException {
        Path ktr = dir.resolve("t.ktr");
        java.nio.file.Files.writeString(ktr, """
                <transformation>
                  <info><parameters><parameter><name>DBX_HOST</name><default_value>dbc-dev.cloud.databricks.com</default_value>
                  </parameter></parameters></info>
                  <connection><name>db</name><server>${DBX_HOST}</server><type>DATABRICKS</type></connection>
                  <step><name>Read</name><type>TableInput</type><connection>db</connection><sql>SELECT 1</sql></step>
                </transformation>""");
        assertEquals("dbc-dev.cloud.databricks.com", KtrCompiler.tableInputs(ktr, Map.of()).get(0).server());
        assertEquals("dbc-prod.cloud.databricks.com",
                KtrCompiler.tableInputs(ktr, Map.of("DBX_HOST", "dbc-prod.cloud.databricks.com")).get(0).server());
    }

    @Test
    void insertUpdateReadsKeysAndValuesAndRefusesOtherComparisons() throws IOException {
        Path ktr = EXAMPLES.resolve("upsert/upsert.ktr");
        CompileResult ok = KtrCompiler.compile(ktr, Map.of("SCHEMA", "main.sales"));
        assertFalse(ok.hasErrors(), ok.diagnostics().toString());
        Node.UpsertSink u = (Node.UpsertSink) ok.plan().node("Upsert");
        assertEquals("main.sales.ktra_upsert", u.table());
        assertEquals(List.of(new Node.UpsertKey("id", "id", false)), u.keys());
        assertEquals(List.of(new Node.UpsertValue("id", "id", false), new Node.UpsertValue("name", "name", true),
                new Node.UpsertValue("qty", "qty", true), new Node.UpsertValue("note", "note", false)), u.values());
        String between = java.nio.file.Files.readString(ktr).replace("<condition>=</condition>",
                "<condition>BETWEEN</condition>");
        CompileResult r = compileXml(between);
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR
                && d.message().contains("BETWEEN")), r.diagnostics().toString());
    }

    @Test
    void aParameterWithARelativeDefaultInAFilePathIsNamedInAWarning() throws IOException {
        Path ktr = EXAMPLES.resolve("orders/orders.ktr");
        List<Diagnostic> byDefault = KtrCompiler.compile(ktr, Map.of()).diagnostics().stream()
                .filter(d -> d.severity() == Diagnostic.Severity.WARN).toList();
        assertTrue(byDefault.stream().anyMatch(d -> "Orders".equals(d.node()) && d.message().contains("INPUT_DIR")
                && d.message().contains("examples/orders") && d.message().contains("relative")), byDefault.toString());
        // With a full path given, there is nothing to warn about.
        CompileResult given = KtrCompiler.compile(ktr, Map.of("INPUT_DIR", "/Volumes/c/s/v/in",
                "OUTPUT_DIR", "/Volumes/c/s/v/out"));
        assertTrue(given.diagnostics().stream().noneMatch(d -> d.severity() == Diagnostic.Severity.WARN),
                given.diagnostics().toString());
    }

    // --- Things Kettle applies that ktra used to drop without a word (review of 2026-12-27) ---

    private static CompileResult compileExample(String file, java.util.function.UnaryOperator<String> change,
                                                Map<String, String> params) throws IOException {
        String xml = change.apply(java.nio.file.Files.readString(EXAMPLES.resolve(file)));
        return KtrCompiler.compile(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)), "t", params);
    }

    private static final Map<String, String> VOLUMES = Map.of("INPUT_DIR", "/Volumes/c/s/v/in", "OUTPUT_DIR",
            "/Volumes/c/s/v/out");

    private static boolean has(CompileResult r, Diagnostic.Severity severity, String node, String text) {
        return r.diagnostics().stream().anyMatch(d -> d.severity() == severity && java.util.Objects.equals(node, d.node())
                && d.message().contains(text));
    }

    @Test
    void anEnabledErrorHopIsRefusedBecauseKtraWouldSendEveryRowToIt() throws IOException {
        CompileResult r = compileExample("lines/lines.ktr", x -> x.replace("</transformation>",
                "<step_error_handling><error><source_step>Lines</source_step><target_step>Out</target_step>"
                        + "<is_enabled>Y</is_enabled></error></step_error_handling></transformation>"), VOLUMES);
        assertTrue(has(r, Diagnostic.Severity.ERROR, "Lines", "error handling"), r.diagnostics().toString());
        CompileResult off = compileExample("lines/lines.ktr", x -> x.replace("</transformation>",
                "<step_error_handling><error><source_step>Lines</source_step><target_step>Out</target_step>"
                        + "<is_enabled>N</is_enabled></error></step_error_handling></transformation>"), VOLUMES);
        assertFalse(off.hasErrors(), off.diagnostics().toString());
    }

    @Test
    void copiesAboveOneAreRefusedWhereTheyChangeTheResultAndAllowedForRowByRowSteps() throws IOException {
        CompileResult sequence = compileExample("sequence/sequence.ktr", x -> x.replace(
                "<name>Up</name>\n    <type>Sequence</type>\n    <copies>1</copies>",
                "<name>Up</name>\n    <type>Sequence</type>\n    <copies>4</copies>"), VOLUMES);
        assertTrue(has(sequence, Diagnostic.Severity.ERROR, "Up", "4 copies"), sequence.diagnostics().toString());
        // Filter Rows works on one row at a time: copies do not change what it returns.
        CompileResult filter = compileExample("orders/orders.ktr", x -> x.replaceFirst(
                "(<type>FilterRows</type>\\s*)<copies>1</copies>", "$1<copies>4</copies>"), VOLUMES);
        assertFalse(filter.hasErrors(), filter.diagnostics().toString());
    }

    @Test
    void thePartitioningOfAStepIsRefused() throws IOException {
        CompileResult r = compileExample("lines/lines.ktr", x -> x.replace("<format>mixed</format>",
                "<format>mixed</format><partitioning><method>Mirror to all partitions</method></partitioning>"),
                VOLUMES);
        assertTrue(has(r, Diagnostic.Severity.ERROR, "Lines", "partitioning"), r.diagnostics().toString());
    }

    @Test
    void theFileExtensionIsPartOfTheOutputNameAsInKettle() throws IOException {
        // Kettle spells the element "extention". It writes NAME.EXTENSION (checked with Pan on PDI 10.1).
        CompileResult r = compileExample("lines/lines.ktr", x -> x.replace(
                "<file><name>${OUTPUT_DIR}/lines</name><append>N</append></file>",
                "<file><name>${OUTPUT_DIR}/lines</name><extention>csv</extention><append>N</append></file>"), VOLUMES);
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        assertEquals("/Volumes/c/s/v/out/lines.csv", ((Node.TextSink) r.plan().node("Out")).path());
    }

    @Test
    void aVariableWithNoValueInAFilePathIsAnError() throws IOException {
        CompileResult r = compileExample("lines/lines.ktr", x -> x.replace("${INPUT_DIR}/lines.csv",
                "${NO_SUCH_DIR}/lines.csv"), VOLUMES);
        assertTrue(has(r, Diagnostic.Severity.ERROR, "Lines", "no value"), r.diagnostics().toString());
    }

    @Test
    void aSettingThatWasChangedAndThatKtraDoesNotReadIsReportedButADefaultIsNot() throws IOException {
        CompileResult changed = compileExample("lines/lines.ktr", x -> x.replace("<footer>N</footer>",
                "<footer>Y</footer>"), VOLUMES);
        assertTrue(has(changed, Diagnostic.Severity.WARN, "Out", "footer=Y"), changed.diagnostics().toString());
        // The same step as Kettle's defaults write it: nothing to report.
        CompileResult plain = compileExample("lines/lines.ktr", x -> x, VOLUMES);
        assertTrue(plain.diagnostics().stream().noneMatch(d -> d.message().contains("does not read")),
                plain.diagnostics().toString());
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

    @Test
    void cleanExampleCompilesWithAllTheNewSteps() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("clean/clean.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Plan plan = r.plan();
        assertEquals(11, plan.nodes().size());
        assertTrue(plan.edges().contains(new Edge("People 1", Edge.OUT, "Append", Edge.HEAD)));
        assertTrue(plan.edges().contains(new Edge("People 2", Edge.OUT, "Append", Edge.TAIL)));
        assertEquals(List.of("id", "name", "country", "status", "note", "country_name", "source", "version"),
                SchemaInference.infer(plan).get("Out").stream().map(Field::name).toList());
        Node.Rewrite status = (Node.Rewrite) plan.node("Status");
        Node.MapValues m = (Node.MapValues) status.ops().get(0);
        assertNull(m.target());
        assertNull(m.nonMatchDefault());
    }

    private static List<Diagnostic> errorsOf(String step, String type, String body) {
        String xml = "<transformation><order><hop><from>A</from><to>S</to><enabled>Y</enabled></hop>"
                + "<hop><from>S</from><to>O</to><enabled>Y</enabled></hop></order>"
                + "<step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>"
                + "<fields><field><name>k</name><type>String</type></field></fields></step>"
                + "<step><name>S</name><type>" + type + "</type>" + body + "</step>"
                + "<step><name>O</name><type>TextFileOutput</type><file><name>/o</name></file></step>"
                + "</transformation>";
        return compileXml(xml).diagnostics().stream()
                .filter(d -> d.severity() == Diagnostic.Severity.ERROR).toList();
    }

    @Test
    void unsupportedOptionsOfTheNewStepsAreRefused() {
        assertTrue(errorsOf("S", "ReplaceString", "<fields><field><in_stream_name>k</in_stream_name>"
                + "<replace_string>a</replace_string><replace_by_string>b</replace_by_string>"
                + "<case_sensitive>no</case_sensitive></field></fields>").isEmpty(), "case-insensitive works");
        assertTrue(errorsOf("S", "ReplaceString", "<fields><field><in_stream_name>k</in_stream_name>"
                + "<replace_string>a</replace_string><replace_by_string>b</replace_by_string>"
                + "<whole_word>yes</whole_word></field></fields>").toString().contains("whole word"),
                "Kettle's yes is read as true");
        assertTrue(errorsOf("S", "ReplaceString", "<fields><field><in_stream_name>k</in_stream_name>"
                + "<replace_string>a</replace_string><replace_by_string>$1</replace_by_string>"
                + "<case_sensitive>Y</case_sensitive></field></fields>").toString().contains("special"));
        assertTrue(errorsOf("S", "StringOperations", "<fields><field><in_stream_name>k</in_stream_name>"
                + "<init_cap>yes</init_cap></field></fields>").toString().contains("init_cap"));
        assertTrue(errorsOf("S", "IfNull", "<selectFields>N</selectFields>").toString().contains("Fields"));
        assertTrue(errorsOf("S", "TextFileInput", "<file><name>/a.txt</name><type>Fixed</type></file>"
                + "<fields><field><name>a</name><type>String</type></field></fields>")
                .toString().contains("fixed width"));
    }

    @Test
    void anAppendWithoutNamedInputsIsRefused() {
        String xml = "<transformation><order><hop><from>A</from><to>P</to><enabled>Y</enabled></hop></order>"
                + "<step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>"
                + "<fields><field><name>k</name><type>String</type></field></fields></step>"
                + "<step><name>P</name><type>Append</type></step></transformation>";
        assertTrue(compileXml(xml).diagnostics().stream().anyMatch(d -> d.message().contains("which input")));
    }

    @Test
    void routeExampleCompilesAndRoutesSwitchOutputsToTheirTargets() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("route/route.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Plan plan = r.plan();
        assertTrue(plan.edges().contains(new Edge("Route", Edge.CASE_PREFIX + "Pick A", "Pick A", Edge.IN)));
        assertTrue(plan.edges().contains(new Edge("Route", Edge.CASE_PREFIX + "Band", "Band", Edge.IN)));
        assertTrue(plan.edges().contains(new Edge("Route", Edge.CASE_PREFIX + "Out Null", "Out Null", Edge.IN)));
        assertTrue(plan.edges().contains(new Edge("Route", Edge.DEFAULT, "Out Other", Edge.IN)));
        Node.Switch sw = (Node.Switch) plan.node("Route");
        assertEquals(List.of("Pick A", "Band", "Out Null"), sw.targets());
        assertNull(sw.cases().get(3).value());
        assertEquals(List.of(new Field("kind", DataType.STRING, null, null, null, true),
                new Field("amount", DataType.NUMBER, null, null, null, true), new Field("n", DataType.INTEGER)),
                SchemaInference.infer(plan).get("Uniq"));
        // Unique Rows needs sorted input in Kettle, and this one is not sorted.
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.WARN
                && "Uniq".equals(d.node())));
    }

    @Test
    void aSwitchHopToAnUnlistedStepIsRefused() {
        String xml = """
                <transformation>
                  <order>
                    <hop><from>A</from><to>S</to><enabled>Y</enabled></hop>
                    <hop><from>S</from><to>X</to><enabled>Y</enabled></hop>
                  </order>
                  <step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>
                    <fields><field><name>k</name><type>String</type></field></fields></step>
                  <step><name>S</name><type>SwitchCase</type><fieldname>k</fieldname>
                    <case_value_type>String</case_value_type><default_target_step/>
                    <cases><case><value>a</value><target_step>Y</target_step></case></cases></step>
                  <step><name>X</name><type>TextFileOutput</type><file><name>/o</name></file></step>
                </transformation>""";
        assertTrue(compileXml(xml).diagnostics().stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR
                && d.message().contains("not a case target")));
    }

    @Test
    void concatExampleCompilesToTheExpectedFields() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("concat/concat.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Node.Concat line = (Node.Concat) r.plan().node("Line");
        assertEquals("line", line.target());
        assertFalse(line.fastDump());
        assertEquals("?", line.fields().get(2).nullString());
        Node.Concat fast = (Node.Concat) r.plan().node("Fast");
        assertTrue(fast.fastDump() && fast.removeSelected());
        assertEquals(List.of("id", "score", "born", "note", "line", "fast"),
                SchemaInference.infer(r.plan()).get("Fast").stream().map(Field::name).toList());
    }

    @Test
    void textOutputOptionsThatChangeTheBytesAreRefused() {
        String xml = "<transformation><order><hop><from>A</from><to>O</to><enabled>Y</enabled></hop></order>"
                + "<step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>"
                + "<fields><field><name>k</name><type>String</type></field></fields></step>"
                + "<step><name>O</name><type>TextFileOutput</type><enclosure_forced>Y</enclosure_forced>"
                + "<file><name>/o</name><pad>Y</pad></file></step></transformation>";
        List<Diagnostic> errors = compileXml(xml).diagnostics().stream()
                .filter(d -> d.severity() == Diagnostic.Severity.ERROR).toList();
        assertEquals(2, errors.size(), errors.toString());
    }

    @Test
    void tableExampleUsesTheSavedSchemaNextToTheFile() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("table/table.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Node.TableSource read = (Node.TableSource) r.plan().node("Read");
        assertEquals("SELECT order_id, customer, qty, price, order_date\nFROM default.ktra_orders\nWHERE qty > 0",
                read.sql());
        assertEquals(DataType.DATE, read.fields().get(4).type());
        Node.TableSink write = (Node.TableSink) r.plan().node("Write");
        assertEquals("default.ktra_totals", write.table());
        assertTrue(write.truncate());
        assertTrue(write.columns().isEmpty());
    }

    @Test
    void aTableInputWithoutASavedSchemaTellsTheUserWhatToRun() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("table/table.ktr"), Map.of(),
                CompileOptions.defaults());
        assertTrue(r.diagnostics().stream().anyMatch(d -> "Read".equals(d.node())
                && d.message().contains("ktra schema")), r.diagnostics().toString());
    }

    @Test
    void aChangedQueryInvalidatesTheSavedSchema() throws IOException {
        SchemaSidecar saved = SchemaSidecar.load(EXAMPLES.resolve("table/table.ktra.json"));
        SchemaSidecar.Entry old = saved.steps().get("Read");
        SchemaSidecar stale = SchemaSidecar.empty().with("Read",
                new SchemaSidecar.Entry(SchemaSidecar.hash("SELECT 1"), old.origin(), old.fields()));
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("table/table.ktr"), Map.of(),
                new CompileOptions(stale, false));
        assertTrue(r.diagnostics().stream().anyMatch(d -> d.message().contains("query changed")),
                r.diagnostics().toString());
    }

    @Test
    void parametersInTheQueryDoNotInvalidateTheSchema() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("table/table.ktr"), Map.of("SCHEMA", "prod.sales"));
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        assertTrue(((Node.TableSource) r.plan().node("Read")).sql().contains("FROM prod.sales.ktra_orders"));
        assertEquals("prod.sales.ktra_totals", ((Node.TableSink) r.plan().node("Write")).table());
        List<TableInputRef> refs = KtrCompiler.tableInputs(EXAMPLES.resolve("table/table.ktr"),
                Map.of("SCHEMA", "prod.sales"));
        assertEquals(1, refs.size());
        assertTrue(refs.get(0).resolvedSql().contains("prod.sales.ktra_orders"));
        assertTrue(refs.get(0).templateSql().contains("${SCHEMA}"));
        assertEquals("DATABRICKS", refs.get(0).connectionType());
    }

    @Test
    void aConnectionThatIsNotDatabricksIsRefusedUnlessAllowed() throws IOException {
        String xml = java.nio.file.Files.readString(EXAMPLES.resolve("table/table.ktr"))
                .replace("<type>DATABRICKS</type>", "<type>ORACLE</type>");
        SchemaSidecar saved = SchemaSidecar.load(EXAMPLES.resolve("table/table.ktra.json"));
        CompileResult refused = KtrCompiler.compile(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)),
                "t", Map.of(), new CompileOptions(saved, false));
        assertTrue(refused.diagnostics().stream().anyMatch(d -> d.message().contains("ORACLE")),
                refused.diagnostics().toString());
        CompileResult allowed = KtrCompiler.compile(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)),
                "t", Map.of(), new CompileOptions(saved, true));
        assertFalse(allowed.hasErrors(), allowed.diagnostics().toString());
    }

    @Test
    void tableNamesAndOptionsAreChecked() throws IOException {
        String base = java.nio.file.Files.readString(EXAMPLES.resolve("table/table.ktr"));
        SchemaSidecar saved = SchemaSidecar.load(EXAMPLES.resolve("table/table.ktra.json"));
        String injected = base.replace("<table>ktra_totals</table>", "<table>t; DROP TABLE x</table>");
        assertTrue(KtrCompiler.compile(new ByteArrayInputStream(injected.getBytes(StandardCharsets.UTF_8)), "t",
                Map.of(), new CompileOptions(saved, false)).diagnostics().stream()
                .anyMatch(d -> d.message().contains("not valid")));
        String partitioned = base.replace("<partitioning_enabled>N", "<partitioning_enabled>Y");
        assertTrue(KtrCompiler.compile(new ByteArrayInputStream(partitioned.getBytes(StandardCharsets.UTF_8)), "t",
                Map.of(), new CompileOptions(saved, false)).diagnostics().stream()
                .anyMatch(d -> d.message().contains("partitioning_enabled")));
        String eachRow = base.replace("<execute_each_row>N", "<execute_each_row>Y");
        assertTrue(KtrCompiler.compile(new ByteArrayInputStream(eachRow.getBytes(StandardCharsets.UTF_8)), "t",
                Map.of(), new CompileOptions(saved, false)).diagnostics().stream()
                .anyMatch(d -> d.message().contains("each row")));
    }

    @Test
    void tableOutputKeepsKettlesDefaultForTablenameInTableAndRefusesTablenameInField() throws IOException {
        String base = java.nio.file.Files.readString(EXAMPLES.resolve("table/table.ktr"));
        SchemaSidecar saved = SchemaSidecar.load(EXAMPLES.resolve("table/table.ktra.json"));
        // Kettle's default for tablename_in_table is Y and it only matters when tablename_in_field is Y.
        String defaultY = base.replace("<tablename_in_table>N", "<tablename_in_table>Y");
        assertTrue(KtrCompiler.compile(new ByteArrayInputStream(defaultY.getBytes(StandardCharsets.UTF_8)), "t",
                Map.of(), new CompileOptions(saved, false)).diagnostics().stream()
                .noneMatch(d -> d.severity() == Diagnostic.Severity.ERROR));
        String inField = base.replace("<tablename_in_field>N", "<tablename_in_field>Y");
        assertTrue(KtrCompiler.compile(new ByteArrayInputStream(inField.getBytes(StandardCharsets.UTF_8)), "t",
                Map.of(), new CompileOptions(saved, false)).diagnostics().stream()
                .anyMatch(d -> d.message().contains("tablename_in_field")));
    }

    @Test
    void calculatorCopiesAFieldWithKettlesCodeCopyField() {
        String body = "<calculation><field_name>c</field_name><calc_type>COPY_FIELD</calc_type><field_a>k</field_a>"
                + "<field_b/><field_c/><value_type>String</value_type><remove>N</remove></calculation>";
        assertTrue(errorsOf("S", "Calculator", body).stream().noneMatch(d -> d.message().contains("COPY_FIELD")));
    }

    @Test
    void kafkaExampleInlinesTheSubTransformationAndStartsHopsFromItsResultStep() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("kafka/kafka.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Plan plan = r.plan();
        Node.KafkaSource src = (Node.KafkaSource) plan.node("Kafka Consumer");
        assertEquals(List.of("ktra_in"), src.topics());
        assertEquals("ktra-example", src.groupId());
        assertEquals("earliest", src.offsetReset());
        assertEquals("localhost:9092", src.bootstrapServers());
        assertTrue(plan.edges().contains(new Edge("Kafka Consumer", Edge.OUT, "Get rows from result", Edge.IN)));
        assertTrue(plan.edges().contains(new Edge("Upper", Edge.OUT, "Kafka Producer", Edge.IN)));
        assertTrue(plan.edges().contains(new Edge("Upper", Edge.OUT, "File", Edge.IN)));
        assertEquals(List.of(new Field("Key", DataType.STRING), new Field("Message", DataType.STRING),
                new Field("Topic", DataType.STRING), new Field("Partition", DataType.INTEGER),
                new Field("Offset", DataType.INTEGER), new Field("Timestamp", DataType.INTEGER)),
                SchemaInference.infer(plan).get("File"));
        Node.KafkaSink sink = (Node.KafkaSink) plan.node("Kafka Producer");
        assertEquals("ktra_out", sink.topic());
        assertEquals("Key", sink.keyField());
    }

    private static String kafkaParent(String consumerExtras, String order) {
        return "<transformation><order>" + order + "</order>"
                + "<step><name>Consumer</name><type>KafkaConsumerInput</type><distribute>N</distribute>"
                + "<topic>t</topic><consumerGroup>g</consumerGroup>"
                + "<transformationPath>sub.ktr</transformationPath><connectionType>DIRECT</connectionType>"
                + "<directBootstrapServers>localhost:9092</directBootstrapServers>"
                + "<OutputField kafkaName=\"message\" type=\"String\">Message</OutputField>" + consumerExtras
                + "</step>"
                + "<step><name>Out</name><type>TextFileOutput</type><file><name>/o</name></file></step>"
                + "</transformation>";
    }

    private static String kafkaSub(String secondStepName) {
        return "<transformation><order><hop><from>In</from><to>" + secondStepName
                + "</to><enabled>Y</enabled></hop></order>"
                + "<step><name>In</name><type>RowsFromResult</type></step>"
                + "<step><name>" + secondStepName + "</name><type>Dummy</type></step></transformation>";
    }

    private static List<Diagnostic> kafkaErrors(java.nio.file.Path dir, String parent, String sub) throws IOException {
        java.nio.file.Files.writeString(dir.resolve("sub.ktr"), sub);
        java.nio.file.Path p = dir.resolve("parent.ktr");
        java.nio.file.Files.writeString(p, parent);
        return KtrCompiler.compile(p, Map.of()).diagnostics().stream()
                .filter(d -> d.severity() == Diagnostic.Severity.ERROR).toList();
    }

    @Test
    void kafkaConsumerProblemsAreReportedWithTheirReason(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws IOException {
        String hop = "<hop><from>Consumer</from><to>Out</to><enabled>Y</enabled></hop>";
        // No result step, but a hop leaves the consumer.
        assertTrue(kafkaErrors(dir, kafkaParent("", hop), kafkaSub("Dummy")).toString().contains("no result"));
        // A step name that is used in both files.
        assertTrue(kafkaErrors(dir, kafkaParent("<SUB_STEP>Out</SUB_STEP>", hop), kafkaSub("Out")).toString()
                .contains("used in the transformation and in its sub-transformation"));
        // An option that is not understood is named.
        String other = "<advancedConfig><option property=\"max.poll.records\" value=\"5\"/></advancedConfig>"
                + "<SUB_STEP>Dummy</SUB_STEP>";
        List<Diagnostic> e = kafkaErrors(dir, kafkaParent(other, hop), kafkaSub("Dummy"));
        assertTrue(e.toString().contains("max.poll.records") && e.toString().contains("not supported"), e.toString());
        // A binary message is not supported.
        String binary = kafkaParent("<SUB_STEP>Dummy</SUB_STEP>", hop).replace("type=\"String\">Message",
                "type=\"Binary\">Message");
        assertTrue(kafkaErrors(dir, binary, kafkaSub("Dummy")).toString().contains("Binary"));
        // A named cluster is not supported.
        String cluster = kafkaParent("<SUB_STEP>Dummy</SUB_STEP>", hop).replace("DIRECT", "CLUSTER");
        assertTrue(kafkaErrors(dir, cluster, kafkaSub("Dummy")).toString().contains("named cluster"));
        // A sub-transformation without an input step.
        String noInput = "<transformation><step><name>Dummy</name><type>Dummy</type></step></transformation>";
        assertTrue(kafkaErrors(dir, kafkaParent("<SUB_STEP>Dummy</SUB_STEP>", hop), noInput).toString()
                .contains("Get rows from result"));
        // The valid combination compiles.
        assertTrue(kafkaErrors(dir, kafkaParent("<SUB_STEP>Dummy</SUB_STEP>", hop), kafkaSub("Dummy")).isEmpty());
    }

    private static String options(String... propertyValue) {
        StringBuilder sb = new StringBuilder("<advancedConfig>");
        for (int i = 0; i < propertyValue.length; i += 2) {
            sb.append("<option property=\"").append(propertyValue[i]).append("\" value=\"")
                    .append(propertyValue[i + 1].replace("\"", "&quot;")).append("\"/>");
        }
        return sb.append("</advancedConfig><SUB_STEP>Dummy</SUB_STEP>").toString();
    }

    private static final String HOP = "<hop><from>Consumer</from><to>Out</to><enabled>Y</enabled></hop>";
    private static final String PLAIN_JAAS = "org.apache.kafka.common.security.plain.PlainLoginModule required "
            + "username=\"${KAFKA_USER}\" password=\"${KAFKA_PASSWORD}\";";

    private static CompileResult kafkaCompile(java.nio.file.Path dir, String consumerOptions, Map<String, String> params)
            throws IOException {
        java.nio.file.Files.writeString(dir.resolve("sub.ktr"), kafkaSub("Dummy"));
        java.nio.file.Path p = dir.resolve("parent.ktr");
        java.nio.file.Files.writeString(p, kafkaParent(consumerOptions, HOP));
        return KtrCompiler.compile(p, params);
    }

    @Test
    void aKafkaLoginKeepsPasswordsAsSecretNamesOnly(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws IOException {
        CompileResult r = kafkaCompile(dir, options("security.protocol", "sasl_ssl", "sasl.mechanism", "PLAIN",
                "sasl.jaas.config", PLAIN_JAAS, "ssl.truststore.location", "/certs/trust.p12",
                "ssl.truststore.type", "pkcs12", "ssl.truststore.password", "%%TRUST_PASSWORD%%",
                "ssl.endpoint.identification.algorithm", "", "isolation.level", "read_committed",
                "auto.offset.reset", "earliest"),
                Map.of("KAFKA_USER", "app", "KAFKA_PASSWORD", "not-this-one"));
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Node.KafkaSource src = (Node.KafkaSource) r.plan().node("Consumer");
        Node.KafkaSecurity sec = src.security();
        assertEquals(Map.of("security.protocol", "SASL_SSL", "sasl.mechanism", "PLAIN",
                "ssl.truststore.location", "/certs/trust.p12", "ssl.truststore.type", "PKCS12",
                "ssl.endpoint.identification.algorithm", "", "isolation.level", "read_committed"), sec.properties());
        assertEquals(Map.of("ssl.truststore.password", "TRUST_PASSWORD"), sec.secretProperties());
        assertEquals("app", sec.saslUsername(), "a user name is an ordinary value");
        assertEquals("KAFKA_PASSWORD", sec.saslPasswordSecret());
        assertEquals(List.of("KAFKA_PASSWORD", "TRUST_PASSWORD"), sec.secretNames());
        assertEquals("earliest", src.offsetReset());
        String json = io.github.rmansoor.ktra.ir.PlanJson.toJson(r.plan());
        assertFalse(json.contains("not-this-one"), "a parameter value is never taken as a password");
        assertTrue(r.diagnostics().toString().contains("KAFKA_PASSWORD is a password"), r.diagnostics().toString());
        assertEquals(sec, ((Node.KafkaSource) io.github.rmansoor.ktra.ir.PlanJson.fromJson(json).node("Consumer"))
                .security(), "the plan JSON keeps the settings");
    }

    @Test
    void kafkaSecuritySettingsThatCannotWorkAreRefused(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws IOException {
        java.util.function.Function<String[], String> errors = o -> {
            try {
                return kafkaCompile(dir, options(o), Map.of("KAFKA_USER", "app")).diagnostics().stream()
                        .filter(d -> d.severity() == Diagnostic.Severity.ERROR).toList().toString();
            } catch (IOException ex) {
                throw new java.io.UncheckedIOException(ex);
            }
        };
        String literal = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" "
                + "password=\"hunter2\";";
        String e = errors.apply(new String[] {"security.protocol", "SASL_SSL", "sasl.mechanism", "PLAIN",
                "sasl.jaas.config", literal});
        assertTrue(e.contains("must be a variable") && !e.contains("hunter2"), "a password in the file: " + e);
        e = errors.apply(new String[] {"security.protocol", "SSL", "ssl.truststore.location", "/t",
                "ssl.truststore.password", "Encrypted 2be98afc86aa7f2e4cb79ce10df90acde"});
        assertTrue(e.contains("encrypted Kettle password"), e);
        e = errors.apply(new String[] {"security.protocol", "SASL_SSL", "sasl.mechanism", "SCRAM-SHA-512",
                "sasl.jaas.config", PLAIN_JAAS});
        assertTrue(e.contains("needs the ScramLoginModule"), e);
        e = errors.apply(new String[] {"security.protocol", "SASL_SSL", "sasl.mechanism", "GSSAPI"});
        assertTrue(e.contains("Kerberos (GSSAPI)"), e);
        e = errors.apply(new String[] {"security.protocol", "SASL_SSL"});
        assertTrue(e.contains("needs sasl.mechanism and sasl.jaas.config"), e);
        e = errors.apply(new String[] {"sasl.mechanism", "PLAIN", "sasl.jaas.config", PLAIN_JAAS});
        assertTrue(e.contains("need security.protocol SASL_SSL"), e);
        e = errors.apply(new String[] {"security.protocol", "SASL_PLAINTEXT", "sasl.mechanism", "PLAIN",
                "sasl.jaas.config", PLAIN_JAAS, "ssl.truststore.location", "/t"});
        assertTrue(e.contains("need security.protocol SSL or SASL_SSL"), e);
        e = errors.apply(new String[] {"security.protocol", "SSL", "ssl.keystore.location", "/k"});
        assertTrue(e.contains("needs ssl.keystore.password"), e);
        e = errors.apply(new String[] {"security.protocol", "SASL_SSL", "sasl.mechanism", "PLAIN",
                "sasl.jaas.config", "com.example.MyLoginModule required username=\"u\" password=\"${P}\";"});
        assertTrue(e.contains("MyLoginModule is not supported"), e);
        e = errors.apply(new String[] {"security.protocol", "SASL_SSL", "sasl.mechanism", "PLAIN",
                "sasl.jaas.config", PLAIN_JAAS.replace(";", " serviceName=\"kafka\";")});
        assertTrue(e.contains("option 'serviceName' is not supported"), e);
        e = errors.apply(new String[] {"security.protocol", "SSL", "ssl.truststore.type", "PEM"});
        assertTrue(e.contains("JKS or PKCS12"), e);
        assertEquals("[]", errors.apply(new String[] {"security.protocol", "SSL"}), "TLS with the default CAs");
    }

    @Test
    void scramWithMutualTlsCompiles(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws IOException {
        CompileResult r = kafkaCompile(dir, options("security.protocol", "SASL_SSL", "sasl.mechanism",
                "SCRAM-SHA-512", "sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule "
                        + "required\n  username=\"app\"\n  password=\"${KAFKA_PASSWORD}\";",
                "ssl.keystore.location", "/k.jks", "ssl.keystore.password", "${KEYSTORE_PASSWORD}",
                "ssl.key.password", "${KEY_PASSWORD}"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Node.KafkaSecurity sec = ((Node.KafkaSource) r.plan().node("Consumer")).security();
        assertEquals(List.of("KAFKA_PASSWORD", "KEYSTORE_PASSWORD", "KEY_PASSWORD"), sec.secretNames());
    }

    @Test
    void replaceInStringReadsItsFlagsAsKettleDoes() {
        java.util.function.Function<String, Node.ReplaceText> op = flags -> {
            String xml = "<transformation><order><hop><from>A</from><to>S</to><enabled>Y</enabled></hop>"
                    + "<hop><from>S</from><to>O</to><enabled>Y</enabled></hop></order>"
                    + "<step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>"
                    + "<fields><field><name>k</name><type>String</type></field></fields></step>"
                    + "<step><name>S</name><type>ReplaceString</type><fields><field><in_stream_name>k</in_stream_name>"
                    + "<replace_string>a.b</replace_string><replace_by_string>x</replace_by_string>" + flags
                    + "</field></fields></step>"
                    + "<step><name>O</name><type>TextFileOutput</type><file><name>/o</name></file></step>"
                    + "</transformation>";
            CompileResult r = compileXml(xml);
            assertFalse(r.hasErrors(), r.diagnostics().toString());
            return (Node.ReplaceText) ((Node.Rewrite) r.plan().node("S")).ops().get(0);
        };
        Node.ReplaceText missing = op.apply("");
        assertTrue(missing.caseInsensitive() && !missing.regex() && !missing.unicode(),
                "a missing flag is false, so the search ignores case");
        Node.ReplaceText saved = op.apply("<use_regex>yes</use_regex><case_sensitive>yes</case_sensitive>"
                + "<is_unicode>true</is_unicode>");
        assertTrue(saved.regex() && !saved.caseInsensitive() && saved.unicode(), "as Spoon saves it");
        assertTrue(op.apply("<case_sensitive>Y</case_sensitive>").caseInsensitive() == false);
    }

    /**
     * The examples must open and run in Spoon and Pan (CWDI-427): Kettle needs copies to start a step, draws a step
     * without a position at 0,0, and reads parameters only inside info.
     */
    @Test
    void everyExampleIsAFileThatKettleCanOpenAndRun() throws Exception {
        List<java.nio.file.Path> files;
        try (var s = java.nio.file.Files.walk(EXAMPLES)) {
            files = s.filter(f -> f.toString().endsWith(".ktr")).sorted().toList();
        }
        assertTrue(files.size() >= 9, files.toString());
        for (java.nio.file.Path f : files) {
            org.w3c.dom.Element root = Xml.parse(java.nio.file.Files.newInputStream(f)).getDocumentElement();
            assertNull(Xml.child(root, "parameters"), f + ": parameters must be inside <info>");
            java.util.Set<String> positions = new java.util.HashSet<>();
            for (org.w3c.dom.Element step : Xml.children(root, "step")) {
                String name = Xml.text(step, "name");
                assertEquals("1", Xml.text(step, "copies", "").trim(), f + " " + name + ": copies");
                org.w3c.dom.Element gui = Xml.child(step, "GUI");
                assertNotNull(gui, f + " " + name + ": no canvas position");
                assertTrue(positions.add(Xml.text(gui, "xloc") + "," + Xml.text(gui, "yloc")),
                        f + " " + name + ": two steps at the same position");
            }
        }
    }

    private static Field field(Map<String, List<Field>> schemas, String node, String name) {
        return schemas.get(node).stream().filter(f -> f.name().equals(name)).findFirst().orElseThrow();
    }

    /** The metadata PDI 10.1 gives each field of examples/formats (seen with TransMeta.getStepFields and Pan). */
    @Test
    void fieldLengthsPrecisionsAndMasksFollowKettle() throws IOException {
        CompileResult r = KtrCompiler.compile(EXAMPLES.resolve("formats/formats.ktr"), Map.of());
        assertFalse(r.hasErrors(), r.diagnostics().toString());
        Map<String, List<Field>> sc = SchemaInference.infer(r.plan());
        assertEquals(new Field("i_len", DataType.INTEGER, 5, 0, null, true), field(sc, "In", "i_len"));
        assertEquals(new Field("i_mask", DataType.INTEGER, null, null, "#,##0", true), field(sc, "In", "i_mask"));
        assertEquals(new Field("n_len", DataType.NUMBER, 7, 2, null, true), field(sc, "In", "n_len"));
        assertEquals(new Field("d_mask", DataType.DATE, null, null, "yyyy-MM-dd", true), field(sc, "In", "d_mask"));
        assertEquals(new Field("s_len", DataType.STRING, 6, null, null, true), field(sc, "In", "s_len"));
        assertEquals(new Field("c_len", DataType.NUMBER, 8, 3, null), field(sc, "Calc", "c_len"));
        assertEquals("#.0", field(sc, "Calc", "c_mask").mask());
        assertEquals(13, field(sc, "Map", "country").length(), "Value Mapper: the longest result, United States");
        assertEquals(255, field(sc, "Band", "band").length(), "Number Ranges: 255");
        assertEquals(100, field(sc, "Upper", "s_upper").length(), "String Operations into a new field: 100");
        assertNull(field(sc, "Rep", "s_rep").length(), "Replace in String into a new field: none");
        assertEquals(new Field("k_num", DataType.NUMBER, 6, 1, null), field(sc, "Const", "k_num"));
        assertEquals("000", field(sc, "Const", "k_fmt").mask());
        assertEquals(4, field(sc, "Cat", "cat4").length());
        assertEquals(6, field(sc, "Pick", "s_len2").length(), "a renamed field keeps its length");
        assertEquals(new Field("n_rows", DataType.INTEGER), field(sc, "Group", "n_rows"), "counts: none");
        assertEquals(new Field("sum_mask", DataType.INTEGER), field(sc, "Group", "sum_mask"), "sums: none");
        // MIN copies the subject with its text storage (Pan: 1234.5678 stays 1,234.5678 with #,##0.00).
        assertEquals(new Field("min_len", DataType.NUMBER, 7, 2, null, true), field(sc, "Group", "min_len"));
        assertEquals("#,##0", field(sc, "Group", "max_mask").mask(), "MAX copies the subject");
        Node.TextSink listed = (Node.TextSink) r.plan().node("Listed");
        assertEquals(new Node.OutputField("d_mask2", "yyyy/MM/dd", null, null), listed.option("d_mask2"));
        assertEquals(new Node.OutputField("i_len", null, 5, 0), listed.option("i_len"));
    }

    private static List<Diagnostic> outputErrors(String body) {
        String xml = "<transformation><order><hop><from>A</from><to>O</to><enabled>Y</enabled></hop></order>"
                + "<step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>"
                + "<fields><field><name>k</name><type>String</type></field></fields></step>"
                + "<step><name>O</name><type>TextFileOutput</type>" + body + "</step></transformation>";
        return compileXml(xml).diagnostics().stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR).toList();
    }

    @Test
    void textOutputOptionsThatChangeTheTextAreNamed() {
        String body = "<file><name>/o</name></file><fields><field><name>k</name><type>Number</type>"
                + "<decimal>,</decimal><group>.</group><trim_type>none</trim_type></field></fields>";
        String errors = outputErrors(body).toString();
        assertTrue(errors.contains("decimal symbol ','"), errors);
        String trim = "<file><name>/o</name></file><fields><field><name>k</name><type>String</type>"
                + "<trim_type>both</trim_type></field></fields>";
        assertTrue(outputErrors(trim).toString().contains("trimming"), "trim");
        String spoon = "<file><name>/o</name></file><fields><field><name>k</name><type>String</type>"
                + "<decimal>.</decimal><group>,</group><currency>$</currency><trim_type>none</trim_type>"
                + "<length>10</length><precision>-1</precision><nullif>n/a</nullif></field></fields>";
        assertTrue(outputErrors(spoon).isEmpty(), "what Spoon's Get fields writes: " + outputErrors(spoon));
    }

    /** Kettle's line ends: DOS (the default of a new step in Spoon) is CR LF, UNIX and a missing format LF (CWDI-484). */
    @Test
    void textOutputLineEndsFollowKettle() {
        java.util.function.Function<String, Node.TextSink> sink = format -> {
            String xml = "<transformation><order><hop><from>A</from><to>O</to><enabled>Y</enabled></hop></order>"
                    + "<step><name>A</name><type>CsvInput</type><filename>/x.csv</filename><header>N</header>"
                    + "<fields><field><name>k</name><type>String</type></field></fields></step>"
                    + "<step><name>O</name><type>TextFileOutput</type><file><name>/o</name></file>" + format
                    + "</step></transformation>";
            CompileResult r = compileXml(xml);
            assertFalse(r.hasErrors(), r.diagnostics().toString());
            return (Node.TextSink) r.plan().node("O");
        };
        assertTrue(sink.apply("<format>DOS</format>").crlf());
        assertFalse(sink.apply("<format>UNIX</format>").crlf());
        assertFalse(sink.apply("").crlf(), "no format: the server's line end, LF");
        for (String other : new String[] {"CR", "None"}) {
            String e = outputErrors("<file><name>/o</name></file><format>" + other + "</format>").toString();
            assertTrue(e.contains("line ending '" + other + "' is not supported"), e);
        }
    }

    @Test
    void windowSpecsAreReadAndCheckedByName() {
        assertEquals(new Node.Window("1 min", null, null, null, null), WindowSpec.parse("1 min"));
        assertEquals(new Node.Window("10 s", "at", "5 s", "from", "to"),
                WindowSpec.parse("10 s, time=at, delay=5 s, start=from, end=to"));
        assertEquals("0 s", WindowSpec.parse("10 s,time=at").delay(), "no delay: none");
        for (String[] bad : new String[][] {{"10", "number and a unit"}, {"10 s,every=2", "Unknown window setting"},
            {"10 s,delay=2 s", "needs an event-time field"}, {"10 s,time", "name=value"}, {"1 d", "s, min or h"}}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> WindowSpec.parse(bad[0]));
            assertTrue(e.getMessage().contains(bad[1]), bad[0] + ": " + e.getMessage());
        }
    }

    @Test
    void aWindowGoesOnItsGroupByAndAddsStartAndEndAfterTheGroupFields() throws IOException {
        java.nio.file.Path ktr = EXAMPLES.resolve("window/window.ktr");
        SchemaSidecar sidecar = new SchemaSidecar(SchemaSidecar.CURRENT_VERSION, Map.of(),
                Map.of("Totals", "1 min"));
        CompileResult saved = KtrCompiler.compile(ktr, Map.of(), new CompileOptions(sidecar, false, null));
        assertEquals("1 min", ((Node.GroupBy) saved.plan().node("Totals")).window().size(), "from the .ktra.json");
        CompileResult r = KtrCompiler.compile(ktr, Map.of(), new CompileOptions(sidecar, false,
                Map.of("Totals", "10 s,time=at,delay=2 s")));
        Node.Window w = ((Node.GroupBy) r.plan().node("Totals")).window();
        assertEquals(new Node.Window("10 s", "at", "2 s", null, null), w, "the run option wins");
        assertEquals(List.of("kind", "window_start", "window_end", "total", "events"),
                SchemaInference.infer(r.plan()).get("Totals").stream().map(Field::name).toList());
        CompileResult wrong = KtrCompiler.compile(ktr, Map.of(), new CompileOptions(null, false,
                Map.of("Positive", "1 min", "Nope", "1 min")));
        String e = wrong.diagnostics().toString();
        assertTrue(e.contains("'Positive', which is not a Group By") && e.contains("'Nope'"), e);
        CompileResult badSpec = KtrCompiler.compile(ktr, Map.of(), new CompileOptions(null, false,
                Map.of("Totals", "soon")));
        assertTrue(badSpec.diagnostics().toString().contains("Window: the window size 'soon'"),
                badSpec.diagnostics().toString());
    }
}
