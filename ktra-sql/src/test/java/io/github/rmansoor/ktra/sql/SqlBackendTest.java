// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlBackendTest {

    private static Plan plan(String srcPath, String sinkPath, Expr condition, List<Node.SortKey> sort) {
        Node src = new Node.CsvSource("in", srcPath, ";", "\"", true, List.of(
                new Node.CsvField("name", DataType.STRING, null, Node.Trim.NONE),
                new Node.CsvField("n", DataType.INTEGER, null, Node.Trim.NONE)));
        Node filter = new Node.Filter("f", condition);
        Node sink = new Node.TextSink("out", sinkPath, ",", "\"", true, List.of());
        if (sort.isEmpty()) {
            return new Plan(Plan.CURRENT_VERSION, "t", List.of(src, filter, sink),
                    List.of(Edge.of("in", "f"), new Edge("f", Edge.TRUE, "out", Edge.IN)));
        }
        Node s = new Node.Sort("s", sort);
        return new Plan(Plan.CURRENT_VERSION, "t", List.of(src, filter, s, sink),
                List.of(Edge.of("in", "f"), new Edge("f", Edge.TRUE, "s", Edge.IN), Edge.of("s", "out")));
    }

    private static final Expr N_GT_5 = new Expr.Bin(Expr.BinOp.GT, new Expr.Col("n"), new Expr.Lit(DataType.INTEGER, "5"));

    @Test
    void databricksDialectIsSelfContainedAndReadsWithReadFiles() {
        SqlProgram p = SqlBackend.lower(plan("/Volumes/c/s/v/in.csv", "/Volumes/c/s/v/out", N_GT_5, List.of()),
                Dialect.DATABRICKS);
        assertTrue(p.setup().isEmpty());
        assertEquals(1, p.statements().size());
        String sql = p.statements().get(0).sql();
        assertTrue(sql.startsWith("INSERT OVERWRITE DIRECTORY '/Volumes/c/s/v/out' USING csv"), sql);
        // Read as whole lines; the fields are split in SQL at the step's separator.
        assertTrue(sql.contains("read_files('/Volumes/c/s/v/in.csv', format => 'csv', schema => '`__ktra_line` "
                + "STRING', header => 'true', sep => '\\u0001', quote => '')"), sql);
        assertTrue(sql.contains("\\\\Q;\\\\E"), sql);
        assertTrue(p.diagnostics().isEmpty(), p.diagnostics().toString());
    }

    @Test
    void sparkDialectCreatesAViewInSetup() {
        SqlProgram p = SqlBackend.lower(plan("/tmp/in.csv", "/tmp/out", N_GT_5, List.of()), Dialect.SPARK);
        assertEquals(1, p.setup().size());
        assertTrue(p.setup().get(0).startsWith("CREATE OR REPLACE TEMPORARY VIEW `src_n0`"), p.setup().get(0));
        assertFalse(p.statements().get(0).sql().contains("read_files"));
    }

    @Test
    void databricksWarnsAboutPathsThatServerlessCannotUse() {
        SqlProgram p = SqlBackend.lower(plan("/tmp/in.csv", "dbfs:/out", N_GT_5, List.of()), Dialect.DATABRICKS);
        List<String> nodes = p.diagnostics().stream().filter(d -> d.severity() == Diagnostic.Severity.WARN)
                .map(Diagnostic::node).toList();
        assertEquals(List.of("in", "out"), nodes);
    }

    @Test
    void comparisonsUseKettleNullRules() {
        String sql = SqlBackend.lower(plan("/Volumes/a/b/c/i.csv", "/Volumes/a/b/c/o", N_GT_5, List.of()),
                Dialect.DATABRICKS).statements().get(0).sql();
        // NULL is the smallest value: a > b is false for NULL a, true for a non-null a and NULL b.
        assertTrue(sql.contains("COALESCE(`n` > CAST('5' AS BIGINT), (`n` IS NOT NULL AND CAST('5' AS BIGINT) IS NULL))"),
                sql);
    }

    @Test
    void stringLiteralsAreEscapedWithBackslashes() {
        Expr cond = new Expr.Bin(Expr.BinOp.EQ, new Expr.Col("name"), new Expr.Lit(DataType.STRING, "O'Brien\\x"));
        String sql = SqlBackend.lower(plan("/Volumes/a/b/c/i.csv", "/Volumes/a/b/c/o", cond, List.of()),
                Dialect.DATABRICKS).statements().get(0).sql();
        assertTrue(sql.contains("'O\\'Brien\\\\x'"), sql);
    }

    @Test
    void sortOrderIsAppliedByTheSinkNotByTheCte() {
        SqlProgram p = SqlBackend.lower(plan("/Volumes/a/b/c/i.csv", "/Volumes/a/b/c/o", N_GT_5,
                List.of(new Node.SortKey("n", false, true))), Dialect.DATABRICKS);
        String sql = p.statements().get(0).sql();
        // The sink sorts on the typed value, carried next to the text in its inner query.
        assertTrue(sql.contains("s.`n` AS `__ktra_order_0`"), sql);
        assertTrue(sql.endsWith("ORDER BY t.`__ktra_order_0` DESC NULLS LAST"), sql);
        assertFalse(sql.substring(0, sql.indexOf("FROM (SELECT ")).contains("ORDER BY"), sql);
    }

    @Test
    void flinkRefusesTableNodesAndSparkWritesAnInsert() {
        Node src = new Node.TableSource("t", "SELECT a FROM x", List.of(new io.github.rmansoor.ktra.ir.Field("a",
                DataType.INTEGER)), 0);
        Node sink = new Node.TableSink("w", "main.s.out", true, List.of());
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t", List.of(src, sink), List.of(Edge.of("t", "w")));
        org.junit.jupiter.api.Assertions.assertThrows(io.github.rmansoor.ktra.ir.PlanException.class,
                () -> SqlBackend.lower(plan, Dialect.FLINK));
        String sql = SqlBackend.lower(plan, Dialect.DATABRICKS).statements().get(0).sql();
        assertTrue(sql.startsWith("INSERT OVERWRITE `main`.`s`.`out` (`a`)"), sql);
        assertTrue(sql.contains("SELECT CAST(`a` AS BIGINT) AS `a` FROM (SELECT a FROM x) AS q"), sql);
    }

    private static Plan streamablePlan(String src) {
        Node in = new Node.CsvSource("in", src, ",", "\"", true, List.of(
                new Node.CsvField("a", DataType.INTEGER, null, Node.Trim.NONE)));
        Node sink = new Node.TextSink("out", "/data/out", ",", "\"", false, List.of());
        return new Plan(Plan.CURRENT_VERSION, "t", List.of(in, sink), List.of(Edge.of("in", "out")));
    }

    @Test
    void streamingFlinkWatchesTheDirectoryAndAppendsToTheSink() {
        SqlProgram p = SqlBackend.lower(streamablePlan("/data/in"), Dialect.FLINK,
                LowerOptions.streaming("2 s", "5 s"));
        String all = p.setup().toString() + p.statements();
        assertTrue(all.contains("'source.monitor-interval' = '2 s'"), all);
        assertTrue(all.contains("'sink.rolling-policy.rollover-interval' = '5 s'"), all);
        assertTrue(p.statements().get(0).sql().startsWith("INSERT INTO "), p.statements().get(0).sql());
        // Batch keeps overwriting and has no watching.
        SqlProgram batch = SqlBackend.lower(streamablePlan("/data/in"), Dialect.FLINK);
        assertTrue(batch.statements().get(0).sql().startsWith("INSERT OVERWRITE "));
        assertFalse((batch.setup().toString()).contains("monitor-interval"));
    }

    @Test
    void streamingRefusesStepsThatNeedAllRowsAndNamesTheReason() {
        Node in = new Node.CsvSource("in", "/d", ",", "\"", true, List.of(
                new Node.CsvField("a", DataType.INTEGER, null, Node.Trim.NONE)));
        Node sort = new Node.Sort("Sort", List.of(new Node.SortKey("a", true, true)));
        Node group = new Node.GroupBy("Group", List.of("a"), List.of());
        Node sink = new Node.TextSink("out", "/o", ",", "\"", false, List.of());
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t", List.of(in, sort, group, sink),
                List.of(Edge.of("in", "Sort"), Edge.of("Sort", "Group"), Edge.of("Group", "out")));
        io.github.rmansoor.ktra.ir.PlanException e = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class,
                () -> SqlBackend.lower(plan, Dialect.FLINK, LowerOptions.streaming(null, null)));
        assertTrue(e.getMessage().contains("[Sort]") && e.getMessage().contains("[Group]"), e.getMessage());
        // The same plan is fine in batch mode.
        SqlBackend.lower(plan, Dialect.FLINK);
    }

    @Test
    void streamingOnSparkAndBadDurationsAreRefused() {
        org.junit.jupiter.api.Assertions.assertThrows(io.github.rmansoor.ktra.ir.PlanException.class,
                () -> SqlBackend.lower(streamablePlan("/d"), Dialect.DATABRICKS, LowerOptions.streaming(null, null)));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> LowerOptions.streaming("soon", null));
    }

    @Test
    void joinsInStreamingAreAllowedOnlyWhenInner() {
        Node a = new Node.CsvSource("a", "/a", ",", "\"", true, List.of(
                new Node.CsvField("k", DataType.INTEGER, null, Node.Trim.NONE)));
        Node b = new Node.CsvSource("b", "/b", ",", "\"", true, List.of(
                new Node.CsvField("k2", DataType.INTEGER, null, Node.Trim.NONE)));
        for (Node.JoinType type : Node.JoinType.values()) {
            Node join = new Node.Join("j", type, List.of("k"), List.of("k2"));
            Node sink = new Node.TextSink("out", "/o", ",", "\"", false, List.of());
            Plan plan = new Plan(Plan.CURRENT_VERSION, "t", List.of(a, b, join, sink),
                    List.of(new Edge("a", Edge.OUT, "j", Edge.LEFT), new Edge("b", Edge.OUT, "j", Edge.RIGHT),
                            Edge.of("j", "out")));
            if (type == Node.JoinType.INNER) {
                SqlBackend.lower(plan, Dialect.FLINK, LowerOptions.streaming(null, null));
            } else {
                org.junit.jupiter.api.Assertions.assertThrows(io.github.rmansoor.ktra.ir.PlanException.class,
                        () -> SqlBackend.lower(plan, Dialect.FLINK, LowerOptions.streaming(null, null)));
            }
        }
    }

    private static Plan kafkaPlan(boolean twoSinks) {
        Node src = new Node.KafkaSource("K", "broker:9092", List.of("in"), "grp", "earliest", List.of(
                new Node.KafkaField("Key", Node.KafkaColumn.KEY, DataType.STRING),
                new Node.KafkaField("Msg", Node.KafkaColumn.MESSAGE, DataType.STRING),
                new Node.KafkaField("Part", Node.KafkaColumn.PARTITION, DataType.INTEGER),
                new Node.KafkaField("At", Node.KafkaColumn.TIMESTAMP, DataType.INTEGER)));
        Node kafkaOut = new Node.KafkaSink("P", "broker:9092", "out", "Key", "Msg");
        Node fileOut = new Node.TextSink("F", "/o", ",", "\"", false, List.of());
        if (!twoSinks) {
            return new Plan(Plan.CURRENT_VERSION, "t", List.of(src, kafkaOut), List.of(Edge.of("K", "P")));
        }
        return new Plan(Plan.CURRENT_VERSION, "t", List.of(src, kafkaOut, fileOut),
                List.of(Edge.of("K", "P"), Edge.of("K", "F")));
    }

    @Test
    void kafkaSourceAndSinkBecomeKafkaTablesWithRawFormats() {
        SqlProgram p = SqlBackend.lower(kafkaPlan(false), Dialect.FLINK, LowerOptions.streaming(null, null));
        String setup = String.join("\n", p.setup());
        assertTrue(setup.contains("'connector' = 'kafka'") && setup.contains("'topic' = 'in'"), setup);
        assertTrue(setup.contains("'properties.group.id' = 'grp'") && setup.contains(
                "'properties.auto.offset.reset' = 'earliest'") && setup.contains("'scan.startup.mode' = 'group-offsets'"),
                setup);
        assertTrue(setup.contains("'value.format' = 'raw'") && setup.contains("'key.format' = 'raw'")
                && setup.contains("'value.fields-include' = 'EXCEPT_KEY'"), setup);
        assertTrue(setup.contains("METADATA FROM 'partition' VIRTUAL") && setup.contains(
                "METADATA FROM 'timestamp' VIRTUAL"), setup);
        assertTrue(setup.contains("'sink.delivery-guarantee' = 'at-least-once'"), setup);
        String insert = p.statements().get(0).sql();
        // Kettle sends an empty key as no key.
        assertTrue(insert.contains("NULLIF(`Key`, '')") && insert.startsWith("INSERT INTO "), insert);
    }

    private static Plan securedKafkaPlan() {
        Node.KafkaSecurity sec = new Node.KafkaSecurity(Map.of("security.protocol", "SASL_SSL", "sasl.mechanism",
                "SCRAM-SHA-256", "ssl.truststore.location", "/certs/t.p12"),
                Map.of("ssl.truststore.password", "TRUST"), "us\"er", "PW");
        Node src = new Node.KafkaSource("K", "broker:9093", List.of("in"), "grp", null, List.of(
                new Node.KafkaField("Msg", Node.KafkaColumn.MESSAGE, DataType.STRING)), sec);
        Node out = new Node.KafkaSink("P", "broker:9093", "out", null, "Msg", sec);
        return new Plan(Plan.CURRENT_VERSION, "orders by customer", List.of(src, out), List.of(Edge.of("K", "P")));
    }

    @Test
    void kafkaLoginsUseTheShadedLoginModuleAndPlaceholdersForPasswords() {
        SqlProgram p = SqlBackend.lower(securedKafkaPlan(), Dialect.FLINK, LowerOptions.streaming(null, null));
        String setup = String.join("\n", p.setup());
        String jaas = "'properties.sasl.jaas.config' = 'org.apache.flink.kafka.shaded.org.apache.kafka.common."
                + "security.scram.ScramLoginModule required username=\"us\\\"er\" "
                + "password=\"{{ktra-secret-jaas:PW}}\";'";
        assertEquals(2, setup.split(java.util.regex.Pattern.quote(jaas), -1).length - 1, "source and sink: " + setup);
        assertTrue(setup.contains("'properties.security.protocol' = 'SASL_SSL'")
                && setup.contains("'properties.sasl.mechanism' = 'SCRAM-SHA-256'")
                && setup.contains("'properties.ssl.truststore.location' = '/certs/t.p12'")
                && setup.contains("'properties.ssl.truststore.password' = '{{ktra-secret:TRUST}}'"), setup);
        assertTrue(setup.contains("'sink.delivery-guarantee' = 'at-least-once'"), setup);
    }

    @Test
    void exactlyOnceKafkaOutputUsesTransactionsThatFitTheBrokerDefaults() {
        LowerOptions o = LowerOptions.streaming(null, null).withKafka(LowerOptions.KafkaDelivery.EXACTLY_ONCE, null);
        String setup = String.join("\n", SqlBackend.lower(securedKafkaPlan(), Dialect.FLINK, o).setup());
        assertTrue(setup.contains("'sink.delivery-guarantee' = 'exactly-once'"), setup);
        assertTrue(setup.contains("'sink.transactional-id-prefix' = 'ktra-orders_by_customer-P'"), setup);
        assertTrue(setup.contains("'properties.transaction.timeout.ms' = '900000'"), setup);
        assertFalse(setup.contains("at-least-once"), setup);

        Plan batchPlan = new Plan(Plan.CURRENT_VERSION, "t", List.of(new Node.CsvSource("C", "/in", ",", "\"", true,
                List.of(new Node.CsvField("Msg", DataType.STRING, null, Node.Trim.NONE))), new Node.KafkaSink("P", "b:9092", "out", null, "Msg")),
                List.of(Edge.of("C", "P")));
        io.github.rmansoor.ktra.ir.PlanException e = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> SqlBackend.lower(batchPlan, Dialect.FLINK,
                        LowerOptions.batch().withKafka(LowerOptions.KafkaDelivery.EXACTLY_ONCE, null)));
        assertTrue(e.getMessage().contains("exactly-once") && e.getMessage().contains("streaming"), e.getMessage());
    }

    @Test
    void kafkaNeedsStreamingAndFlink() {
        io.github.rmansoor.ktra.ir.PlanException batch = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> SqlBackend.lower(kafkaPlan(false), Dialect.FLINK));
        assertTrue(batch.getMessage().contains("streaming"), batch.getMessage());
        org.junit.jupiter.api.Assertions.assertThrows(io.github.rmansoor.ktra.ir.PlanException.class,
                () -> SqlBackend.lower(kafkaPlan(false), Dialect.DATABRICKS, LowerOptions.streaming(null, null)));
    }

    @Test
    void severalStreamingOutputsRunAsOneJobSoThereIsOneKafkaConsumer() {
        SqlProgram streaming = SqlBackend.lower(kafkaPlan(true), Dialect.FLINK, LowerOptions.streaming(null, null));
        assertEquals(1, streaming.statements().size());
        String sql = streaming.statements().get(0).sql();
        assertTrue(sql.startsWith("EXECUTE STATEMENT SET\nBEGIN\n") && sql.endsWith("\nEND"), sql);
        assertEquals(2, sql.split("INSERT INTO", -1).length - 1, sql);
        // Batch keeps one statement per output.
        Plan batchPlan = streamablePlan("/data/in");
        assertEquals(1, SqlBackend.lower(batchPlan, Dialect.FLINK).statements().size());
    }

    private static Plan windowPlan(Node.Window w, Node between) {
        Node src = new Node.CsvSource("in", "/in", ",", "\"", true, List.of(
                new Node.CsvField("at", DataType.DATE, "yyyy-MM-dd HH:mm:ss", Node.Trim.NONE),
                new Node.CsvField("k", DataType.STRING, null, Node.Trim.NONE),
                new Node.CsvField("v", DataType.NUMBER, null, Node.Trim.NONE)));
        Node g = new Node.GroupBy("g", List.of("k"), List.of(new Node.Agg("s", "v", Node.AggFn.SUM)), w);
        Node out = new Node.TextSink("o", "/out", ";", "\"", false, List.of());
        if (between == null) {
            return new Plan(Plan.CURRENT_VERSION, "t", List.of(src, g, out), List.of(Edge.of("in", "g"),
                    Edge.of("g", "o")));
        }
        return new Plan(Plan.CURRENT_VERSION, "t", List.of(src, between, g, out), List.of(Edge.of("in",
                between.id()), Edge.of(between.id(), "g"), Edge.of("g", "o")));
    }

    @Test
    void windowsBecomeFlinkTumblingWindows() {
        LowerOptions streaming = LowerOptions.streaming(null, null);
        SqlProgram pt = SqlBackend.lower(windowPlan(new Node.Window("1 min", null, null, null, null), null),
                Dialect.FLINK, streaming);
        String sql = pt.statements().get(0).sql();
        assertTrue(sql.contains("PROCTIME() AS `__ktra_pt`") && sql.contains("TUMBLE(TABLE")
                && sql.contains("DESCRIPTOR(`__ktra_pt`), INTERVAL '1' MINUTE)")
                && sql.contains("GROUP BY window_start, window_end, `k`"), sql);
        SqlProgram et = SqlBackend.lower(windowPlan(new Node.Window("10 s", "at", "5 s", null, null), null),
                Dialect.FLINK, streaming);
        String setup = String.join("\n", et.setup());
        assertTrue(setup.contains("`__ktra_rt` AS TO_TIMESTAMP(") && setup.contains(
                "WATERMARK FOR `__ktra_rt` AS `__ktra_rt` - INTERVAL '5' SECOND"), setup);
        assertFalse(et.statements().get(0).sql().replaceAll("DESCRIPTOR\\(`__ktra_rt`\\)", "")
                .replaceAll("\\(SELECT [^;]*? WHERE `src_[^`]*`\\.`__ktra_line` <> ''\\) AS `lines_[^`]*`", "SRC")
                .matches("(?s).*SELECT[^;]*`__ktra_rt`[^;]*FROM \\(SELECT.*"), "the output never has the column");
    }

    @Test
    void windowsThatCannotWorkAreRefusedByName() {
        Node.Window et = new Node.Window("10 s", "at", "5 s", null, null);
        io.github.rmansoor.ktra.ir.PlanException batch = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> SqlBackend.lower(windowPlan(
                        new Node.Window("1 min", null, null, null, null), null), Dialect.FLINK));
        assertTrue(batch.getMessage().contains("streaming run on Flink"), batch.getMessage());
        org.junit.jupiter.api.Assertions.assertThrows(io.github.rmansoor.ktra.ir.PlanException.class,
                () -> SqlBackend.lower(windowPlan(et, null), Dialect.DATABRICKS));
        // A step that is not row by row between the input and an event-time window: here another Group By.
        Node first = new Node.GroupBy("first", List.of("k"), List.of(new Node.Agg("v", "v", Node.AggFn.SUM)),
                new Node.Window("1 min", null, null, null, null));
        io.github.rmansoor.ktra.ir.PlanException path = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> SqlBackend.lower(windowPlan(et, first),
                        Dialect.FLINK, LowerOptions.streaming(null, null)));
        assertTrue(path.getMessage().contains("'first' is not one"), path.getMessage());
        io.github.rmansoor.ktra.ir.PlanException field = org.junit.jupiter.api.Assertions.assertThrows(
                io.github.rmansoor.ktra.ir.PlanException.class, () -> SqlBackend.lower(windowPlan(
                        new Node.Window("10 s", "k", null, null, null), null), Dialect.FLINK,
                        LowerOptions.streaming(null, null)));
        assertTrue(field.getMessage().contains("must be a date field"), field.getMessage());
    }
}
