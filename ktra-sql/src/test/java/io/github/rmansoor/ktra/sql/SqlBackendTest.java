package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import org.junit.jupiter.api.Test;

import java.util.List;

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
        assertTrue(sql.contains("read_files('/Volumes/c/s/v/in.csv', format => 'csv', schema => '`name` STRING, "
                + "`n` STRING', header => 'true', sep => ';'"), sql);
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
        assertTrue(sql.endsWith("ORDER BY s.`n` DESC NULLS LAST"), sql);
        assertFalse(sql.substring(0, sql.indexOf("SELECT s.")).contains("ORDER BY"), sql);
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
}
