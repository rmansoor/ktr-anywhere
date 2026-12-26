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
        execute(plan, io.github.rmansoor.ktra.sql.LowerOptions.batch());
    }

    private static void execute(Plan plan, io.github.rmansoor.ktra.sql.LowerOptions options) {
        SqlProgram program = SqlBackend.lower(plan, Dialect.FLINK, options);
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

    private static final List<String> PATTERNS = List.of(" 00000.00;-00000.00", "0.000", "#,##0", "#.0",
            "####0.0#########", " 00000;-00000", "#,##0.00", "0", "#", "00000.", " 000.00;-000.00", "#,##0.0#");

    /**
     * Flink has no DecimalFormat, so ktra writes the common patterns out in SQL. Each value and pattern is compared
     * with java.text.DecimalFormat, which Kettle uses: half-even rounding. Integers and big numbers match exactly. A
     * number (a double) is rounded on its decimal text, because Flink's DOUBLE arithmetic gives 267.5 for 2.675 * 100
     * where Java gives 267.49999999999997; see {@link #aNumberOnATieIsRoundedOnItsDecimalText}.
     */
    private void numbersAreFormattedAsDecimalFormatFormatsThem(Path dir, DataType type, List<String> values)
            throws IOException {
        numbersAreFormattedAsDecimalFormatFormatsThem(dir, type, values, PATTERNS, false);
    }

    private void numbersAreFormattedAsDecimalFormatFormatsThem(Path dir, DataType type, List<String> values,
                                                               List<String> patterns, boolean functions)
            throws IOException {
        Files.createDirectories(dir);
        StringBuilder csv = new StringBuilder("id");
        List<Node.CsvField> fields = new ArrayList<>(List.of(new Node.CsvField("id", DataType.INTEGER, null,
                Node.Trim.NONE)));
        List<Node.OutputField> options = new ArrayList<>(List.of(new Node.OutputField("id", null, null, null)));
        for (int p = 0; p < patterns.size(); p++) {
            csv.append(",p").append(p);
            fields.add(new Node.CsvField("p" + p, type, null, Node.Trim.NONE));
            options.add(new Node.OutputField("p" + p, patterns.get(p), null, null));
        }
        csv.append('\n');
        for (int r = 0; r < values.size(); r++) {
            csv.append(r);
            for (int p = 0; p < patterns.size(); p++) {
                csv.append(',').append(values.get(r));
            }
            csv.append('\n');
        }
        Files.writeString(dir.resolve("in.csv"), csv);
        Node.CsvSource source = new Node.CsvSource("in", dir.resolve("in.csv").toString(), ",", "\"", true, fields);
        List<String> names = options.stream().map(Node.OutputField::name).toList();
        Node sink = new Node.TextSink("out", dir.resolve("out").toString(), ";", "\"", false, names, options);
        execute(new Plan(Plan.CURRENT_VERSION, "t", List.of(source, sink), List.of(Edge.of("in", "out"))),
                io.github.rmansoor.ktra.sql.LowerOptions.batch().withFlinkFunctions(functions, null));
        List<String> mismatches = new ArrayList<>();
        for (String line : lines(dir.resolve("out"))) {
            List<String> cells = FlinkExamplesParityTest.fields(line);
            String value = values.get(Integer.parseInt(cells.get(0)));
            for (int p = 0; p < patterns.size(); p++) {
                java.text.DecimalFormat df = new java.text.DecimalFormat(patterns.get(p));
                String want = switch (type) {
                    case INTEGER -> df.format(Long.parseLong(value));
                    case BIGNUMBER -> df.format(new java.math.BigDecimal(value));
                    // Without the functions a double is rounded on its decimal text (CWDI-431); with them, on its
                    // binary value, as Kettle does.
                    default -> functions ? df.format(Double.parseDouble(value))
                            : df.format(new java.math.BigDecimal(Double.toString(Double.parseDouble(value))));
                };
                if (!want.equals(cells.get(p + 1))) {
                    mismatches.add(value + " with [" + patterns.get(p) + "]: DecimalFormat '" + want + "', Flink '"
                            + cells.get(p + 1) + "'");
                }
            }
        }
        assertEquals(List.of(), mismatches);
    }

    @Test
    void numbersAreFormattedAsKettleFormatsThem(@TempDir Path dir) throws IOException {
        numbersAreFormattedAsDecimalFormatFormatsThem(dir, DataType.NUMBER, List.of("2.675", "0.125", "0.375",
                "-0.0005", "1.005", "15.5", "-7.25", "1234567.891", "0.285", "1.115", "2.5", "0", "1e-7",
                "123456789012.5", "0.5", "1.5", "-2.5", "999.995", "0.045", "100", "-0.4", "7.125"));
    }

    /**
     * The one known difference from Kettle on Flink: a number whose decimal text ends exactly on the rounding tie.
     * Kettle rounds the binary value of 2.675, which is a little below 2.675, and writes 2.67. Flink writes 2.68. A value
     * that is exactly a tie in binary (0.125, 2.5) is the same on both.
     */
    @Test
    void aNumberOnATieIsRoundedOnItsDecimalText() {
        assertEquals("2.67", new java.text.DecimalFormat("0.00").format(2.675), "Kettle");
        assertEquals("2.68", new java.text.DecimalFormat("0.00").format(new java.math.BigDecimal("2.675")), "Flink");
        assertEquals(new java.text.DecimalFormat("0.00").format(0.125),
                new java.text.DecimalFormat("0.00").format(new java.math.BigDecimal("0.125")));
    }

    @Test
    void integersAreFormattedAsKettleFormatsThem(@TempDir Path dir) throws IOException {
        numbersAreFormattedAsDecimalFormatFormatsThem(dir, DataType.INTEGER, List.of("42", "-7", "100000", "0",
                "9007199254740993", "-9007199254740993", "1234567"));
    }

    @Test
    void bigNumbersAreFormattedAsKettleFormatsThem(@TempDir Path dir) throws IOException {
        numbersAreFormattedAsDecimalFormatFormatsThem(dir, DataType.BIGNUMBER, List.of("2.675", "0.125", "-0.0005",
                "12345678901234567.125", "0", "-7.25", "0.005"));
    }

    /** Patterns the SQL subset refuses, which the functions take: percent, exponent, quoted text. */
    private static final List<String> ALL_PATTERNS = new ArrayList<>(PATTERNS);

    static {
        ALL_PATTERNS.addAll(List.of("0%", "0.00E0", "'#'0", "#,##0.00 'kg'"));
    }

    /** With the ktra Flink functions every value and pattern is exactly what Kettle writes, 2.675 included. */
    @Test
    void withTheFlinkFunctionsNumbersAreExactlyWhatKettleWrites(@TempDir Path dir) throws IOException {
        numbersAreFormattedAsDecimalFormatFormatsThem(dir.resolve("n"), DataType.NUMBER, List.of("2.675", "0.125",
                "1.115", "-0.0005", "999.995", "1234567.891", "0.285", "0", "1e-7", "-2.5"), ALL_PATTERNS, true);
        numbersAreFormattedAsDecimalFormatFormatsThem(dir.resolve("i"), DataType.INTEGER, List.of("42", "-7",
                "9007199254740993", "0"), ALL_PATTERNS, true);
        numbersAreFormattedAsDecimalFormatFormatsThem(dir.resolve("b"), DataType.BIGNUMBER, List.of("2.675",
                "12345678901234567.125", "-0.0005", "0"), ALL_PATTERNS, true);
    }
}
