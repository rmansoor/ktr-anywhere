package io.github.rmansoor.ktra.spark;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** Lowers a CSV source. Columns are read as text and converted with Kettle's rules. */
final class SourceSql {

    private SourceSql() {
    }

    /**
     * The query that reads the file. For the SPARK dialect it adds a setup statement that creates the view the
     * query reads from.
     */
    static String csv(Node.CsvSource s, String viewName, Dialect dialect, List<String> setup) {
        String ddl = s.fields().stream().map(f -> Sql.q(f.name()) + " STRING").collect(Collectors.joining(", "));
        String from;
        if (dialect == Dialect.DATABRICKS) {
            List<String> opts = new ArrayList<>();
            opts.add("format => 'csv'");
            opts.add("schema => " + Sql.str(ddl));
            opts.add("header => '" + s.header() + "'");
            opts.add("sep => " + Sql.str(s.delimiter()));
            opts.add("quote => " + Sql.str(enclosure(s.enclosure())));
            if (!enclosure(s.enclosure()).isEmpty()) {
                opts.add("escape => " + Sql.str(enclosure(s.enclosure())));
            }
            from = "read_files(" + Sql.str(s.path()) + ", " + String.join(", ", opts) + ")";
        } else {
            String view = Sql.q("src_" + viewName);
            List<String> opts = new ArrayList<>();
            opts.add("path " + Sql.str(s.path()));
            opts.add("header '" + s.header() + "'");
            opts.add("sep " + Sql.str(s.delimiter()));
            opts.add("quote " + Sql.str(enclosure(s.enclosure())));
            if (!enclosure(s.enclosure()).isEmpty()) {
                opts.add("escape " + Sql.str(enclosure(s.enclosure())));
            }
            setup.add("CREATE OR REPLACE TEMPORARY VIEW " + view + " (" + ddl + ") USING csv OPTIONS ("
                    + String.join(", ", opts) + ")");
            from = view;
        }
        String select = s.fields().stream().map(f -> convert(f) + " AS " + Sql.q(f.name()))
                .collect(Collectors.joining(", "));
        return "SELECT " + select + " FROM " + from;
    }

    private static String enclosure(String e) {
        return e == null ? "" : e;
    }

    /** Text to typed value. An empty cell is NULL for every type, as in Kettle. */
    private static String convert(Node.CsvField f) {
        String col = Sql.q(f.name());
        String text = switch (f.trim()) {
            case LEFT -> "ltrim(" + col + ")";
            case RIGHT -> "rtrim(" + col + ")";
            case BOTH -> "trim(" + col + ")";
            case NONE -> col;
        };
        String v = "NULLIF(" + text + ", '')";
        return switch (f.type()) {
            case STRING -> v;
            case BOOLEAN -> "CASE WHEN " + v + " IS NULL THEN NULL ELSE upper(" + v
                    + ") IN ('Y', 'YES', 'TRUE', '1') END";
            case DATE -> f.format() == null ? "CAST(" + v + " AS TIMESTAMP)"
                    : "to_timestamp(" + v + ", " + Sql.str(f.format()) + ")";
            default -> "CAST(" + v + " AS " + Sql.type(f.type()) + ")";
        };
    }

    static boolean isDate(DataType t) {
        return t == DataType.DATE;
    }
}
