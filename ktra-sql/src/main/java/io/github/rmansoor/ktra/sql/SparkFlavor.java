// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** Spark SQL, with the Databricks and open source variants. */
final class SparkFlavor implements Flavor {

    private final Dialect dialect;

    SparkFlavor(Dialect dialect) {
        this.dialect = dialect;
    }

    /** Backslash escapes, because Spark reads two adjacent quoted strings as one string. */
    @Override
    public String str(String s) {
        StringBuilder sb = new StringBuilder("'");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '\'' -> sb.append("\\'");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\0' -> sb.append("\\0");
                default -> sb.append(c);
            }
        }
        return sb.append('\'').toString();
    }

    @Override
    public String type(DataType t) {
        return switch (t) {
            case STRING -> "STRING";
            case INTEGER -> "BIGINT";
            case NUMBER -> "DOUBLE";
            case BIGNUMBER -> "DECIMAL(38,18)";
            case BOOLEAN -> "BOOLEAN";
            case DATE -> "TIMESTAMP";
        };
    }

    @Override
    public String nullSafeEq(String a, String b) {
        return "(" + a + " <=> " + b + ")";
    }

    @Override
    public String intDiv(String a, String b) {
        return "(" + a + " DIV " + b + ")";
    }

    @Override
    public String contains(String text, String part) {
        return "contains(" + text + ", " + part + ")";
    }

    @Override
    public String startsWith(String text, String part) {
        return "startswith(" + text + ", " + part + ")";
    }

    @Override
    public String endsWith(String text, String part) {
        return "endswith(" + text + ", " + part + ")";
    }

    @Override
    public String fullMatch(String text, String regexExpr) {
        return "(" + text + " RLIKE CONCAT('^(?:', " + regexExpr + ", ')$'))";
    }

    @Override
    public String trim(Node.Trim mode, String col) {
        return switch (mode) {
            case LEFT -> "ltrim(" + col + ")";
            case RIGHT -> "rtrim(" + col + ")";
            case BOTH -> "trim(" + col + ")";
            case NONE -> col;
        };
    }

    @Override
    public String formatDate(String col, String mask) {
        return "date_format(" + col + ", " + str(mask) + ")";
    }

    /** Spark's format_number takes a DecimalFormat pattern and gives what DecimalFormat gives (SparkNumberFormatTest). */
    @Override
    public String formatNumber(String col, DataType type, String pattern) {
        return "format_number(" + col + ", " + str(pattern) + ")";
    }

    @Override
    public String toTimestamp(String text, String javaPattern) {
        return "to_timestamp(" + text + ", " + str(javaPattern) + ")";
    }

    @Override
    public String fail(String message, String count) {
        return "raise_error(CONCAT(" + str(message + " (") + ", CAST(" + count + " AS STRING), ' rows)'))";
    }

    @Override
    public String rowsFrom(String name, long rows, List<String> setup) {
        return "(SELECT id AS `n` FROM range(" + rows + ")) AS " + Sql.q("rows_" + name);
    }

    /**
     * Within a partition the id follows the rows; partitions of one file are numbered in the order of their offsets.
     * So it follows the lines of one file, as long as no step before it moves rows between partitions.
     */
    @Override
    public String fileOrder() {
        return "monotonically_increasing_id()";
    }

    @Override
    public String csvFrom(Node.CsvSource s, String viewName, List<String> setup) {
        // Each line is read whole, as one column: the CSV reader splits lines, skips empty ones and the header, but
        // with a separator no text has and no quoting. The fields are then split in SQL as Kettle's CSV Input splits
        // them (CsvLine), which differs from Spark's reader on text after a closing enclosure. An unknown field
        // gives '' from regexp_extract, which is NULL after the conversion, as in Kettle.
        String line = Sql.q(LINE);
        List<String> opts = new ArrayList<>();
        String from;
        if (dialect == Dialect.DATABRICKS) {
            opts.add("format => 'csv'");
            opts.add("schema => " + str(line + " STRING"));
            opts.add("header => '" + s.header() + "'");
            opts.add("sep => '\\u0001'");
            opts.add("quote => ''");
            from = "read_files(" + str(s.path()) + ", " + String.join(", ", opts) + ")";
        } else {
            from = Sql.q("src_" + viewName);
            opts.add("path " + str(s.path()));
            opts.add("header '" + s.header() + "'");
            opts.add("sep '\\u0001'");
            opts.add("quote ''");
            setup.add("CREATE OR REPLACE TEMPORARY VIEW " + from + " (" + line + " STRING) USING csv OPTIONS ("
                    + String.join(", ", opts) + ")");
        }
        List<String> select = new ArrayList<>();
        for (int i = 0; i < s.fields().size(); i++) {
            select.add(CsvLine.field(this, line, s.delimiter(), s.enclosure(), i) + " AS "
                    + Sql.q(s.fields().get(i).name()));
        }
        return "(SELECT " + String.join(", ", select) + " FROM " + from + " WHERE " + line + " IS NOT NULL AND "
                + line + " <> '') AS " + Sql.q("lines_" + viewName);
    }

    /** The one column a CSV file is read into: the whole line. */
    static final String LINE = "__ktra_line";

    @Override
    public String kafkaSource(Node.KafkaSource source, String name, List<String> setup) {
        throw new io.github.rmansoor.ktra.ir.PlanException(source.id() + ": Kafka Consumer Input runs on Flink only. "
                + "Use --target flink --mode streaming");
    }

    @Override
    public String kafkaSinkStatement(Node.KafkaSink sink, String name, String ctes, String input,
                                     List<Field> inSchema, List<String> setup) {
        throw new io.github.rmansoor.ktra.ir.PlanException(sink.id() + ": Kafka Producer Output runs on Flink only");
    }

    @Override
    public boolean supportsTables() {
        return true;
    }

    @Override
    public String tableSinkStatement(Node.TableSink sink, String ctes, String input, List<Field> inSchema) {
        List<Node.ColumnMapping> map = sink.columns().isEmpty()
                ? inSchema.stream().map(x -> new Node.ColumnMapping(x.name(), x.name())).toList() : sink.columns();
        String target = map.stream().map(m -> Sql.q(m.column())).collect(Collectors.joining(", "));
        String select = map.stream().map(m -> Sql.q(m.stream())).collect(Collectors.joining(", "));
        return "INSERT " + (sink.truncate() ? "OVERWRITE " : "INTO ") + tableName(sink.table())
                + " (" + target + ")\n"
                + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                + "SELECT " + select + " FROM " + Sql.q(input);
    }

    /**
     * Insert/Update as one Delta MERGE, which leaves the table as Kettle's row-by-row lookups do when each key comes
     * once: a found key gets the update values, another row is inserted with all values. A NULL key never matches,
     * so its row is inserted, as Kettle's lookup with = finds nothing. Kettle applies rows with the same key one after
     * another; MERGE cannot, so such a run fails with the step named instead of giving another result.
     */
    @Override
    public String upsertStatement(Node.UpsertSink sink, String ctes, String input) {
        List<String> keys = sink.keys().stream().map(k -> "s." + Sql.q(k.stream())).toList();
        java.util.LinkedHashSet<String> needed = new java.util.LinkedHashSet<>();
        sink.keys().forEach(k -> needed.add("s." + Sql.q(k.stream())));
        sink.values().forEach(v -> needed.add("s." + Sql.q(v.stream())));
        String allKeys = keys.stream().map(k -> k + " IS NOT NULL").collect(Collectors.joining(" AND "));
        String check = "CASE WHEN " + allKeys + " AND COUNT(*) OVER (PARTITION BY " + String.join(", ", keys)
                + ") > 1 THEN raise_error(" + str(sink.id() + ": Insert/Update got more than one row with the same "
                + "key. Kettle applies them one after another; ktra does not. Remove the duplicates first, for example "
                + "with Unique Rows") + ") END";
        String source = "(" + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n") + "SELECT " + String.join(", ", needed)
                + ", " + check + " AS `__ktra_check` FROM " + Sql.q(input) + " s) AS s";
        String on = sink.keys().stream().map(k -> "t." + Sql.q(k.column()) + (k.nullSafe() ? " <=> " : " = ")
                + "s." + Sql.q(k.stream())).collect(Collectors.joining(" AND "));
        StringBuilder sql = new StringBuilder("MERGE INTO " + tableName(sink.table()) + " AS t\nUSING " + source
                + "\nON " + on + " AND s.`__ktra_check` IS NULL");
        List<Node.UpsertValue> updates = sink.values().stream().filter(Node.UpsertValue::update).toList();
        if (!sink.updateBypassed() && !updates.isEmpty()) {
            sql.append("\nWHEN MATCHED THEN UPDATE SET ").append(updates.stream()
                    .map(v -> "t." + Sql.q(v.column()) + " = s." + Sql.q(v.stream())).collect(Collectors.joining(", ")));
        }
        sql.append("\nWHEN NOT MATCHED THEN INSERT (").append(sink.values().stream().map(v -> Sql.q(v.column()))
                .collect(Collectors.joining(", "))).append(") VALUES (").append(sink.values().stream()
                .map(v -> "s." + Sql.q(v.stream())).collect(Collectors.joining(", "))).append(")");
        return sql.toString();
    }

    /** A dotted table name with each part quoted. The parts were checked by the compiler. */
    static String tableName(String dotted) {
        return java.util.Arrays.stream(dotted.split("\\.")).map(Sql::q).collect(Collectors.joining("."));
    }

    @Override
    public String sinkStatement(Node.TextSink sink, String sinkName, String ctes, String input,
                                List<Field> inSchema, List<Node.SortKey> order, List<String> setup,
                                List<Diagnostic> diagnostics) {
        if (sink.crlf()) {
            // Spark's CSV writer cannot end lines with CR LF, and it quotes a value with a CR. The text writer can: each
            // line is built in SQL (SinkSql.lineSelect).
            return "INSERT OVERWRITE DIRECTORY " + str(sink.path()) + " USING text OPTIONS (lineSep " + str("\r\n")
                    + ")\n" + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                    + SinkSql.lineSelect(sink, inSchema, input, order, this);
        }
        // Values are finished text, enclosed by ktra as Kettle encloses (SinkSql.textSelect), so Spark's quoting is off.
        List<String> opts = new ArrayList<>();
        opts.add("header '" + sink.header() + "'");
        opts.add("sep " + str(sink.delimiter()));
        opts.add("quote ''");
        opts.add("emptyValue ''");
        opts.add("nullValue ''");
        // Spark trims spaces at both ends when it writes CSV; Kettle keeps them (a padded field ends in spaces).
        opts.add("ignoreLeadingWhiteSpace 'false'");
        opts.add("ignoreTrailingWhiteSpace 'false'");
        return "INSERT OVERWRITE DIRECTORY " + str(sink.path()) + " USING csv OPTIONS ("
                + String.join(", ", opts) + ")\n"
                + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                + SinkSql.textSelect(sink, inSchema, input, order, this);
    }
}
