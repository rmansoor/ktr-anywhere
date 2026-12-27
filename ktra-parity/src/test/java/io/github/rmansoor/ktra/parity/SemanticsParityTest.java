// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.parity;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlBackend;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Checks the Kettle rules that differ from SQL, by running them on a local Spark. */
class SemanticsParityTest {

    private static LocalSpark spark;

    @BeforeAll
    static void start() {
        spark = new LocalSpark();
    }

    @AfterAll
    static void stop() {
        spark.close();
    }

    private static Node.CsvSource source(Path file) {
        return new Node.CsvSource("in", file.toString(), ",", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("a", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("b", DataType.INTEGER, null, Node.Trim.NONE)));
    }

    private static List<String> runFilter(Path dir, Expr condition) throws IOException {
        Files.createDirectories(dir);
        Path in = dir.resolve("in.csv");
        Files.writeString(in, "id,a,b\n1,3,3\n2,,3\n3,9,\n4,,\n");
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", true, List.of("id"));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(source(in), new Node.Filter("f", condition), sink),
                List.of(Edge.of("in", "f"), new Edge("f", Edge.TRUE, "out", Edge.IN)));
        spark.run(SqlBackend.lower(plan, Dialect.SPARK));
        return LocalSpark.readLines(dir.resolve("out")).stream().filter(l -> !l.equals("id")).sorted().toList();
    }

    private static Expr cmp(Expr.BinOp op) {
        return new Expr.Bin(op, new Expr.Col("a"), new Expr.Col("b"));
    }

    @Test
    void nullIsTheSmallestValueAndEqualsNull(@TempDir Path dir) throws IOException {
        // rows: (1: 3,3) (2: null,3) (3: 9,null) (4: null,null)
        assertEquals(List.of("1", "4"), runFilter(dir.resolve("eq"), cmp(Expr.BinOp.EQ)));
        assertEquals(List.of("2", "3"), runFilter(dir.resolve("ne"), cmp(Expr.BinOp.NE)));
        assertEquals(List.of("2"), runFilter(dir.resolve("lt"), cmp(Expr.BinOp.LT)));
        assertEquals(List.of("1", "2", "4"), runFilter(dir.resolve("le"), cmp(Expr.BinOp.LE)));
        assertEquals(List.of("3"), runFilter(dir.resolve("gt"), cmp(Expr.BinOp.GT)));
        assertEquals(List.of("1", "3", "4"), runFilter(dir.resolve("ge"), cmp(Expr.BinOp.GE)));
    }

    @Test
    void isNullAndNegationAreTwoValued(@TempDir Path dir) throws IOException {
        Expr aIsNull = new Expr.IsNull(new Expr.Col("a"), false);
        assertEquals(List.of("2", "4"), runFilter(dir.resolve("n"), aIsNull));
        assertEquals(List.of("1", "3"), runFilter(dir.resolve("nn"), new Expr.Not(aIsNull)));
        // NOT (a > 5): null > 5 is false in Kettle, so the negation keeps the null rows.
        Expr aGt5 = new Expr.Bin(Expr.BinOp.GT, new Expr.Col("a"), new Expr.Lit(DataType.INTEGER, "5"));
        assertEquals(List.of("1", "2", "4"), runFilter(dir.resolve("ng"), new Expr.Not(aGt5)));
    }

    @Test
    void integerDivisionTruncatesAndNullPropagates(@TempDir Path dir) throws IOException {
        Path in = dir.resolve("in.csv");
        Files.writeString(in, "id,a,b\n1,7,2\n2,-7,2\n3,5,\n");
        Node calc = new Node.Calculator("c", List.of(new Node.Calc("q",
                new Expr.Bin(Expr.BinOp.DIV, new Expr.Col("a"), new Expr.Col("b")), DataType.INTEGER, false)));
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", true, List.of("id", "q"));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t", List.of(source(in), calc, sink),
                List.of(Edge.of("in", "c"), Edge.of("c", "out")));
        spark.run(SqlBackend.lower(plan, Dialect.SPARK));
        List<String> lines = LocalSpark.readLines(dir.resolve("out")).stream()
                .filter(l -> !l.equals("id,q")).sorted().toList();
        assertEquals(List.of("1,3", "2,-3", "3,"), lines);
    }

    private static List<String> stringFilter(Path dir, Expr condition) throws IOException {
        Files.createDirectories(dir);
        Path in = dir.resolve("in.csv");
        Files.writeString(in, "id,name\n1,apple\n2,Banana\n3,cherry pie\n4,\n");
        Node.CsvSource src = new Node.CsvSource("in", in.toString(), ",", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("name", DataType.STRING, null, Node.Trim.NONE)));
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", true, List.of("id"));
        Plan plan = new Plan(Plan.CURRENT_VERSION, "t",
                List.of(src, new Node.Filter("f", condition), sink),
                List.of(Edge.of("in", "f"), new Edge("f", Edge.TRUE, "out", Edge.IN)));
        spark.run(SqlBackend.lower(plan, Dialect.SPARK));
        return LocalSpark.readLines(dir.resolve("out")).stream().filter(l -> !l.equals("id")).sorted().toList();
    }

    private static Expr str(Expr.StrOp op, String right) {
        return new Expr.StrTest(op, new Expr.Col("name"), new Expr.Lit(DataType.STRING, right));
    }

    @Test
    void stringTestsAreFalseForNull(@TempDir Path dir) throws IOException {
        assertEquals(List.of("2"), stringFilter(dir.resolve("c"), str(Expr.StrOp.CONTAINS, "an")));
        assertEquals(List.of("3"), stringFilter(dir.resolve("s"), str(Expr.StrOp.STARTS_WITH, "ch")));
        assertEquals(List.of("3"), stringFilter(dir.resolve("e"), str(Expr.StrOp.ENDS_WITH, "ie")));
        assertEquals(List.of("1"), stringFilter(dir.resolve("r"), str(Expr.StrOp.REGEXP, "a.*e")));
        assertEquals(List.of("2"), stringFilter(dir.resolve("l1"), str(Expr.StrOp.LIKE, "Ban%")));
        assertEquals(List.of("3"), stringFilter(dir.resolve("l2"), str(Expr.StrOp.LIKE, "c?erry%")));
        assertEquals(List.of("1", "3"), stringFilter(dir.resolve("in"),
                new Expr.InList(new Expr.Col("name"), List.of("apple", "cherry pie"))));
        assertEquals(List.of("1", "2", "4"), stringFilter(dir.resolve("nc"),
                new Expr.Not(str(Expr.StrOp.CONTAINS, "cherry"))));
    }

    @Test
    void numbersAreWrittenWithTheKettleMask(@TempDir Path dir) throws IOException {
        Path in = dir.resolve("in.csv");
        Files.writeString(in, "id,x\n1,15\n2,0.5\n3,12345678.5\n4,10000000000\n5,0.00001\n"
                + "6,0.12345678912345\n7,-2.5\n8,0\n9,\n");
        Node.CsvSource src = new Node.CsvSource("in", in.toString(), ",", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("x", DataType.NUMBER, null, Node.Trim.NONE)));
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", true, List.of("id", "x"));
        spark.run(SqlBackend.lower(new Plan(Plan.CURRENT_VERSION, "t", List.of(src, sink),
                List.of(Edge.of("in", "out"))), Dialect.SPARK));
        List<String> lines = LocalSpark.readLines(dir.resolve("out")).stream()
                .filter(l -> !l.equals("id,x")).sorted().toList();
        assertEquals(List.of("1,15.0", "2,0.5", "3,12345678.5", "4,10000000000.0", "5,0.00001",
                "6,0.1234567891", "7,-2.5", "8,0.0", "9,"), lines);
    }

    @Test
    void anEmptyLineIsSkippedAsKettleDoesByDefault(@TempDir Path dir) throws IOException {
        Path in = dir.resolve("in.csv");
        Files.writeString(in, "id,a,b\n1,3,3\n\n2,,3\n\n");
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", false, List.of("id", "a", "b"));
        spark.run(SqlBackend.lower(new Plan(Plan.CURRENT_VERSION, "t", List.of(source(in), sink),
                List.of(Edge.of("in", "out"))), Dialect.SPARK));
        assertEquals(List.of("1,3,3", "2,,3"), LocalSpark.readLines(dir.resolve("out")).stream().sorted().toList());
    }
}
