package io.github.rmansoor.ktra.parity.flink;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlBackend;
import io.github.rmansoor.ktra.sql.SqlProgram;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The Kettle rules that differ from SQL, run on a local Flink. The same cases run on Spark in ktra-parity. */
class FlinkSemanticsTest {

    private static void execute(Plan plan) {
        SqlProgram program = SqlBackend.lower(plan, Dialect.FLINK);
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        env.getConfig().set("parallelism.default", "2");
        program.setup().forEach(env::executeSql);
        for (SqlProgram.SinkStatement st : program.statements()) {
            try {
                env.executeSql(st.sql()).await();
            } catch (Exception e) {
                throw new AssertionError("Statement failed:\n" + st.sql(), e);
            }
        }
    }

    private static List<String> lines(Path dir) throws IOException {
        List<String> out = new ArrayList<>();
        try (Stream<Path> s = Files.list(dir)) {
            for (Path p : s.filter(x -> !x.getFileName().toString().startsWith("."))
                    .sorted(Comparator.comparing(x -> x.getFileName().toString())).toList()) {
                out.addAll(Files.readAllLines(p));
            }
        }
        return out.stream().sorted().toList();
    }

    private static Node.CsvSource numbers(Path file) {
        return new Node.CsvSource("in", file.toString(), ",", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("a", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("b", DataType.INTEGER, null, Node.Trim.NONE)));
    }

    private static List<String> filterIds(Path dir, String csv, Node.CsvSource src, Expr condition) throws IOException {
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("in.csv"), csv);
        Node.CsvSource source = new Node.CsvSource(src.id(), dir.resolve("in.csv").toString(), ",", "\"", true,
                src.fields());
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", false, List.of("id"));
        execute(new Plan(Plan.CURRENT_VERSION, "t", List.of(source, new Node.Filter("f", condition), sink),
                List.of(Edge.of("in", "f"), new Edge("f", Edge.TRUE, "out", Edge.IN))));
        return lines(dir.resolve("out"));
    }

    private static final String NUMS = "id,a,b\n1,3,3\n2,,3\n3,9,\n4,,\n";

    private static Expr cmp(Expr.BinOp op) {
        return new Expr.Bin(op, new Expr.Col("a"), new Expr.Col("b"));
    }

    @Test
    void nullIsTheSmallestValueAndEqualsNull(@TempDir Path dir) throws IOException {
        Node.CsvSource src = numbers(dir);
        assertEquals(List.of("1", "4"), filterIds(dir.resolve("eq"), NUMS, src, cmp(Expr.BinOp.EQ)));
        assertEquals(List.of("2", "3"), filterIds(dir.resolve("ne"), NUMS, src, cmp(Expr.BinOp.NE)));
        assertEquals(List.of("2"), filterIds(dir.resolve("lt"), NUMS, src, cmp(Expr.BinOp.LT)));
        assertEquals(List.of("1", "2", "4"), filterIds(dir.resolve("le"), NUMS, src, cmp(Expr.BinOp.LE)));
        assertEquals(List.of("3"), filterIds(dir.resolve("gt"), NUMS, src, cmp(Expr.BinOp.GT)));
        assertEquals(List.of("1", "3", "4"), filterIds(dir.resolve("ge"), NUMS, src, cmp(Expr.BinOp.GE)));
    }

    @Test
    void isNullAndNegationAreTwoValued(@TempDir Path dir) throws IOException {
        Node.CsvSource src = numbers(dir);
        Expr aIsNull = new Expr.IsNull(new Expr.Col("a"), false);
        assertEquals(List.of("2", "4"), filterIds(dir.resolve("n"), NUMS, src, aIsNull));
        assertEquals(List.of("1", "3"), filterIds(dir.resolve("nn"), NUMS, src, new Expr.Not(aIsNull)));
        Expr aGt5 = new Expr.Bin(Expr.BinOp.GT, new Expr.Col("a"), new Expr.Lit(DataType.INTEGER, "5"));
        assertEquals(List.of("1", "2", "4"), filterIds(dir.resolve("ng"), NUMS, src, new Expr.Not(aGt5)));
    }

    @Test
    void integerDivisionTruncatesAndNullPropagates(@TempDir Path dir) throws IOException {
        Files.writeString(dir.resolve("in.csv"), "id,a,b\n1,7,2\n2,-7,2\n3,5,\n");
        Node calc = new Node.Calculator("c", List.of(new Node.Calc("q",
                new Expr.Bin(Expr.BinOp.DIV, new Expr.Col("a"), new Expr.Col("b")), DataType.INTEGER, false)));
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", false, List.of("id", "q"));
        execute(new Plan(Plan.CURRENT_VERSION, "t", List.of(numbers(dir.resolve("in.csv")), calc, sink),
                List.of(Edge.of("in", "c"), Edge.of("c", "out"))));
        assertEquals(List.of("1,3", "2,-3", "3,"), lines(dir.resolve("out")));
    }

    private static final String NAMES = "id,name\n1,apple\n2,Banana\n3,cherry pie\n4,\n";

    private static List<String> stringFilter(Path dir, Expr condition) throws IOException {
        Node.CsvSource src = new Node.CsvSource("in", "x", ",", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("name", DataType.STRING, null, Node.Trim.NONE)));
        return filterIds(dir, NAMES, src, condition);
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
        // NOT of a string test keeps the NULL row: the test is false for NULL, so its negation is true.
        assertEquals(List.of("1", "2", "4"), stringFilter(dir.resolve("nc"),
                new Expr.Not(str(Expr.StrOp.CONTAINS, "cherry"))));
    }

    @Test
    void numbersAreWrittenWithTheKettleMask(@TempDir Path dir) throws IOException {
        Files.writeString(dir.resolve("in.csv"), "id,x\n1,15\n2,0.5\n3,12345678.5\n4,10000000000\n5,0.00001\n"
                + "6,0.12345678912345\n7,-2.5\n8,0\n9,\n");
        Node.CsvSource src = new Node.CsvSource("in", dir.resolve("in.csv").toString(), ",", "\"", true, List.of(
                new Node.CsvField("id", DataType.INTEGER, null, Node.Trim.NONE),
                new Node.CsvField("x", DataType.NUMBER, null, Node.Trim.NONE)));
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", false, List.of("id", "x"));
        execute(new Plan(Plan.CURRENT_VERSION, "t", List.of(src, sink), List.of(Edge.of("in", "out"))));
        assertEquals(List.of("1,15.0", "2,0.5", "3,12345678.5", "4,10000000000.0", "5,0.00001",
                "6,0.1234567891", "7,-2.5", "8,0.0", "9,"), lines(dir.resolve("out")));
    }

    @Test
    @org.junit.jupiter.api.Disabled("CWDI-428: Flink's csv format fails on an empty line (Row length mismatch)")
    void anEmptyLineIsSkippedAsKettleDoesByDefault(@TempDir Path dir) throws IOException {
        Files.writeString(dir.resolve("in.csv"), "id,a,b\n1,3,3\n\n2,,3\n\n");
        Node.CsvSource source = new Node.CsvSource("in", dir.resolve("in.csv").toString(), ",", "\"", true,
                numbers(dir).fields());
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ",", "\"", false, List.of("id", "a", "b"));
        execute(new Plan(Plan.CURRENT_VERSION, "t", List.of(source, sink), List.of(Edge.of("in", "out"))));
        assertEquals(List.of("1,3,3", "2,,3"), lines(dir.resolve("out")));
    }
}
