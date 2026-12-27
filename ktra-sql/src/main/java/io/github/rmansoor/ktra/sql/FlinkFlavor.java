// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Flink SQL in batch mode. Needs Flink 2.4 or later for CSV files with a header line
 * ({@code csv.ignore-first-line}).
 */
final class FlinkFlavor implements Flavor {

    /**
     * Flink's Kafka SQL connector jar (flink-sql-connector-kafka) has the Kafka client under this package, so a JAAS
     * login module must be named with it.
     */
    static final String SHADED_KAFKA = "org.apache.flink.kafka.shaded.";
    /** Below the broker's default transaction.max.timeout.ms (15 minutes), which a longer timeout would exceed. */
    static final String TRANSACTION_TIMEOUT_MS = "900000";

    private final LowerOptions options;
    private final String planName;
    /** Sources that feed an event-time window, by node id. */
    private final java.util.Map<String, EventTime> eventTimes;

    FlinkFlavor(LowerOptions options) {
        this(options, "plan");
    }

    FlinkFlavor(LowerOptions options, String planName) {
        this(options, planName, java.util.Map.of());
    }

    FlinkFlavor(LowerOptions options, String planName, java.util.Map<String, EventTime> eventTimes) {
        this.options = options;
        this.planName = planName;
        this.eventTimes = eventTimes;
    }

    @Override
    public boolean supportsWindows() {
        return streaming();
    }

    @Override
    public boolean hasEventTime(String sourceId) {
        return eventTimes.containsKey(sourceId);
    }

    /**
     * The connection and login options of a Kafka table. Passwords are placeholders: {@link SecretMarkers#bind} puts
     * the values in just before the statement is sent.
     */
    private List<String> securityOptions(Node.KafkaSecurity sec) {
        List<String> opts = new ArrayList<>();
        sec.properties().forEach((k, v) -> opts.add("'properties." + k + "' = " + str(v)));
        sec.secretProperties().forEach((k, name) -> opts.add("'properties." + k + "' = "
                + str(SecretMarkers.plain(name))));
        if (sec.saslPasswordSecret() != null) {
            String mechanism = sec.properties().get("sasl.mechanism");
            String module = SHADED_KAFKA + (mechanism.equals("PLAIN")
                    ? "org.apache.kafka.common.security.plain.PlainLoginModule"
                    : "org.apache.kafka.common.security.scram.ScramLoginModule");
            opts.add("'properties.sasl.jaas.config' = " + str(module + " required username="
                    + SecretMarkers.jaasQuote(sec.saslUsername()) + " password=\""
                    + SecretMarkers.jaas(sec.saslPasswordSecret()) + "\";"));
        }
        return opts;
    }

    /** The transactional ID prefix of an exactly-once sink: stable across restarts, different for each sink. */
    private String transactionalIdPrefix(String sinkName) {
        String base = options.transactionalIdPrefix() != null ? options.transactionalIdPrefix()
                : "ktra-" + planName;
        return (base + "-" + sinkName).replaceAll("[^A-Za-z0-9._\\-]", "_");
    }

    private boolean streaming() {
        return options.mode() == Mode.STREAMING;
    }

    /** Standard SQL: only the quote is special. */
    @Override
    public String str(String s) {
        return "'" + s.replace("'", "''") + "'";
    }

    @Override
    public String type(DataType t) {
        return switch (t) {
            case STRING -> "STRING";
            case INTEGER -> "BIGINT";
            case NUMBER -> "DOUBLE";
            case BIGNUMBER -> "DECIMAL(38,18)";
            case BOOLEAN -> "BOOLEAN";
            case DATE -> "TIMESTAMP(3)";
        };
    }

    @Override
    public String nullSafeEq(String a, String b) {
        return "(" + a + " IS NOT DISTINCT FROM " + b + ")";
    }

    @Override
    public String intDiv(String a, String b) {
        return "CAST(" + a + " / " + b + " AS BIGINT)";
    }

    @Override
    public String contains(String text, String part) {
        return "(POSITION(" + part + " IN " + text + ") > 0)";
    }

    @Override
    public String startsWith(String text, String part) {
        return "(POSITION(" + part + " IN " + text + ") = 1)";
    }

    @Override
    public String endsWith(String text, String part) {
        return "(RIGHT(" + text + ", CHAR_LENGTH(" + part + ")) = " + part + ")";
    }

    @Override
    public String fullMatch(String text, String regexExpr) {
        return "REGEXP(" + text + ", CONCAT('^(?:', " + regexExpr + ", ')$'))";
    }

    @Override
    public String trim(Node.Trim mode, String col) {
        return switch (mode) {
            case LEFT -> "TRIM(LEADING ' ' FROM " + col + ")";
            case RIGHT -> "TRIM(TRAILING ' ' FROM " + col + ")";
            case BOTH -> "TRIM(BOTH ' ' FROM " + col + ")";
            case NONE -> col;
        };
    }

    /** A pattern without a time part has to be read as a date, then widened to a timestamp. */
    @Override
    public String formatDate(String col, String mask) {
        // DATE_FORMAT takes a SimpleDateFormat pattern, as Kettle does.
        return "DATE_FORMAT(" + col + ", " + str(mask) + ")";
    }

    /**
     * Flink SQL has no DecimalFormat, so the common patterns are written out: digits, grouping, decimals, a negative
     * subpattern, text around the number. The value is rounded half-even, as DecimalFormat does; a number is scaled
     * as a DOUBLE, a big number as a DECIMAL. FlinkSemanticsTest compares the result with DecimalFormat.
     */
    /** Registers the DecimalFormat function of ktra-flink-functions (see {@link LowerOptions#flinkFunctions()}). */
    static final String CREATE_FORMAT_FUNCTION = "CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS ktra_format_number "
            + "AS 'io.github.rmansoor.ktra.flink.functions.FormatNumber' LANGUAGE JAVA";

    @Override
    public boolean exactDefaultNumbers() {
        return options.flinkFunctions();
    }

    @Override
    public boolean anyNumberPattern() {
        return options.flinkFunctions();
    }

    @Override
    public String formatNumber(String col, DataType type, String pattern) {
        if (options.flinkFunctions()) {
            // A double keeps its binary value, an integer is a BIGINT, a big number is passed as its decimal text.
            String arg = switch (type) {
                case INTEGER -> "CAST(" + col + " AS BIGINT)";
                case BIGNUMBER -> "CAST(" + col + " AS STRING)";
                default -> "CAST(" + col + " AS DOUBLE)";
            };
            return "ktra_format_number(" + arg + ", " + str(pattern) + ")";
        }
        DecimalPattern p = DecimalPattern.parse(pattern);
        if (p == null) {
            throw new io.github.rmansoor.ktra.ir.PlanException("The number format '" + pattern + "' is not supported "
                    + "on Flink without the ktra Flink functions. Supported: digits (0 and #), grouping (,), decimals "
                    + "(.), a negative subpattern (;) and plain text around the number. With --flink-functions-jar (or "
                    + "the jar in Flink's lib and --flink-functions true) every DecimalFormat pattern works");
        }
        String digits;
        if (type == DataType.INTEGER) {
            // An integer has no decimals of its own: the decimals the pattern asks for are zeros.
            digits = "CAST(ABS(" + col + ") AS STRING)" + (p.maxFrac() == 0 ? "" : " || '" + "0".repeat(p.maxFrac())
                    + "'");
        } else if (type == DataType.BIGNUMBER) {
            // Exact decimal arithmetic: half-up ROUND, except an exact tie whose last kept digit is even stays.
            int m = p.maxFrac();
            String a = "ABS(" + col + ")";
            String t = "TRUNCATE(" + a + ", " + m + ")";
            String tText = "CAST(CAST(" + t + " AS DECIMAL(38, " + m + ")) AS STRING)";
            String half = "CAST('0." + "0".repeat(m) + "5' AS DECIMAL(38, " + (m + 1) + "))";
            String rounded = "CASE WHEN " + a + " - " + t + " = " + half + " AND SUBSTRING(" + tText + " FROM CHAR_LENGTH("
                    + tText + ")) IN ('0', '2', '4', '6', '8') THEN " + t + " ELSE ROUND(" + a + ", " + m + ") END";
            digits = "REPLACE(CAST(CAST(" + rounded + " AS DECIMAL(38, " + m + ")) AS STRING), '.', '')";
        } else {
            // A double is scaled as a double, which keeps the binary value DecimalFormat rounds (2.675 is below
            // 2.675 in binary, so it gives 2.67). A cast to DECIMAL would round its decimal text instead.
            String scale = "1" + "0".repeat(p.maxFrac());
            String scaled = "(ABS(CAST(" + col + " AS DOUBLE)) * " + scale + ".0E0)";
            String fl = "FLOOR(" + scaled + ")";
            String rest = "(" + scaled + " - " + fl + ")";
            String rounded = "CASE WHEN " + rest + " > 0.5 THEN " + fl + " + 1 WHEN " + rest + " < 0.5 THEN " + fl
                    + " WHEN MOD(CAST(" + fl + " AS DECIMAL(38,0)), 2) = 0 THEN " + fl + " ELSE " + fl + " + 1 END";
            digits = "CAST(CAST(" + rounded + " AS DECIMAL(38,0)) AS STRING)";
        }
        // All digits, at least one more than the decimals: the last maxFrac are the decimals.
        String all = p.maxFrac() == 0 ? digits
                : "CASE WHEN CHAR_LENGTH(" + digits + ") <= " + p.maxFrac() + " THEN LPAD(" + digits + ", "
                + (p.maxFrac() + 1) + ", '0') ELSE " + digits + " END";
        String intDigits = p.maxFrac() == 0 ? all
                : "SUBSTRING(" + all + " FROM 1 FOR CHAR_LENGTH(" + all + ") - " + p.maxFrac() + ")";
        String trimmed = "REGEXP_REPLACE(" + intDigits + ", '^0+', '')";
        String intText = p.minInt() == 0 ? trimmed
                : "CASE WHEN CHAR_LENGTH(" + trimmed + ") < " + p.minInt() + " THEN LPAD(" + trimmed + ", "
                + p.minInt() + ", '0') ELSE " + trimmed + " END";
        if (p.grouping() > 0) {
            // A comma at each place with a digit before it and groups of digits after it; no group reference,
            // which Flink's REGEXP_REPLACE does not take.
            intText = "REGEXP_REPLACE(" + intText + ", '(?<=\\d)(?=(\\d{" + p.grouping() + "})+$)', ',')";
        }
        String fracText = "''";
        if (p.maxFrac() > 0) {
            String frac = "SUBSTRING(" + all + " FROM CHAR_LENGTH(" + all + ") - " + (p.maxFrac() - 1) + ")";
            int optional = p.maxFrac() - p.minFrac();
            fracText = optional == 0 ? frac : "REGEXP_REPLACE(" + frac + ", '0{0," + optional + "}$', '')";
        }
        String point = p.pointAlways() ? "'.'"
                : "CASE WHEN " + fracText + " = '' THEN '' ELSE '.' END";
        // DecimalFormat writes 0 when there are no digits at all, such as 0 with the pattern #.
        String number = p.pointAlways() ? intText + " || " + point + " || " + fracText
                : "CASE WHEN " + intText + " = '' AND " + fracText + " = '' THEN '0' ELSE " + intText + " || " + point
                + " || " + fracText + " END";
        return "CASE WHEN " + col + " IS NULL THEN NULL WHEN " + col + " < 0 THEN " + str(p.negativePrefix())
                + " || " + number + " || " + str(p.suffix()) + " ELSE " + str(p.positivePrefix()) + " || " + number
                + " || " + str(p.suffix()) + " END";
    }

    @Override
    public String toTimestamp(String text, String javaPattern) {
        boolean hasTime = javaPattern.contains("H") || javaPattern.contains("h");
        return hasTime ? "TO_TIMESTAMP(" + text + ", " + str(javaPattern) + ")"
                : "CAST(TO_DATE(" + text + ", " + str(javaPattern) + ") AS TIMESTAMP(3))";
    }

    /** Flink has no raise_error: a failed cast stops the job, and its error shows the text. */
    @Override
    public String fail(String message, String count) {
        return "CAST(CONCAT(" + str("ktra: " + message + " (") + ", CAST(" + count + " AS STRING), ' rows)') AS INT)";
    }

    /** Flink's built-in datagen connector, with a bounded sequence so that it ends after {@code rows} rows. */
    @Override
    public String rowsFrom(String name, long rows, List<String> setup) {
        if (rows == 0) {
            return "(SELECT 1 AS `n` WHERE FALSE) AS " + Sql.q("rows_" + name);
        }
        String table = Sql.q("rows_" + name);
        setup.add("CREATE TEMPORARY TABLE " + table + " (`n` BIGINT) WITH ('connector' = 'datagen', "
                + "'number-of-rows' = '" + rows + "', 'fields.n.kind' = 'sequence', 'fields.n.start' = '1', "
                + "'fields.n.end' = '" + rows + "')");
        return table;
    }

    @Override
    public String csvFrom(Node.CsvSource s, String viewName, List<String> setup) {
        // Flink's CSV reader fails on an empty line ("Row length mismatch"), and on a short one, where Kettle skips
        // the first and pads the second with NULLs. So each line is read whole, as one column: the CSV reader still
        // splits lines (dropping CR) and skips the header, but with a separator no text has and no quoting. The
        // fields are then split in SQL as Kettle splits them (CsvLine).
        String table = Sql.q("src_" + viewName);
        String line = table + "." + Sql.q(LINE);
        String cols = Sql.q(LINE) + " STRING";
        List<String> parsed = new ArrayList<>();
        for (int i = 0; i < s.fields().size(); i++) {
            parsed.add(CsvLine.field(this, Sql.q(LINE), s.delimiter(), s.enclosure(), i));
        }
        EventTime et = eventTimes.get(s.id());
        if (et != null) {
            // The event time is the date field, read with its own format, and the watermark trails it by the delay.
            int at = s.fields().stream().map(Node.CsvField::name).toList().indexOf(et.field());
            Node.CsvField f = s.fields().get(at);
            String text = "NULLIF(" + trim(f.trim(), parsed.get(at)) + ", '')";
            String value = f.format() == null ? "CAST(" + text + " AS TIMESTAMP(3))" : toTimestamp(text, f.format());
            cols += ", " + Sql.q(EventTime.COLUMN) + " AS " + value + ", WATERMARK FOR " + Sql.q(EventTime.COLUMN)
                    + " AS " + Sql.q(EventTime.COLUMN) + " - " + EventTime.interval(et.delay());
        }
        setup.add("CREATE TEMPORARY TABLE " + table + " (" + cols + ") WITH ('connector' = 'filesystem', 'path' = "
                + str(s.path()) + ", 'format' = 'csv', 'csv.field-delimiter' = U&'\\0001', "
                + "'csv.disable-quote-character' = 'true'"
                + (s.header() ? ", 'csv.ignore-first-line' = 'true'" : "")
                + (streaming() ? ", 'source.monitor-interval' = " + str(options.monitorInterval()) : "") + ")");
        // The planner would copy each field's parse expression into every later use of the field (a number format
        // uses its field dozens of times), which takes too long to plan. Unnesting a one-row array makes the parsed
        // fields real columns.
        String unnested = Sql.q("fields_" + viewName);
        List<String> names = s.fields().stream().map(f -> Sql.q(f.name())).toList();
        List<String> outer = new ArrayList<>(names.stream().map(n -> unnested + "." + n).toList());
        if (et != null) {
            outer.add(table + "." + Sql.q(EventTime.COLUMN));
        }
        return "(SELECT " + String.join(", ", outer) + " FROM " + table + " CROSS JOIN UNNEST(ARRAY[ROW("
                + String.join(", ", parsed) + ")]) AS " + unnested + " (" + String.join(", ", names) + ") WHERE "
                + line + " <> '') AS " + Sql.q("lines_" + viewName);
    }

    /** The one column a CSV file is read into: the whole line. */
    static final String LINE = "__ktra_line";

    private static String raw(DataType t) {
        return t == DataType.INTEGER ? "BIGINT" : "STRING";
    }

    @Override
    public String kafkaSource(Node.KafkaSource s, String name, List<String> setup) {
        if (!streaming()) {
            throw new io.github.rmansoor.ktra.ir.PlanException(s.id() + ": Kafka Consumer Input does not end, so it "
                    + "needs a streaming run (--mode streaming)");
        }
        String table = Sql.q("src_" + name);
        List<String> cols = new ArrayList<>();
        List<String> opts = new ArrayList<>();
        opts.add("'connector' = 'kafka'");
        opts.add("'topic' = " + str(String.join(";", s.topics())));
        opts.add("'properties.bootstrap.servers' = " + str(s.bootstrapServers()));
        opts.add("'properties.group.id' = " + str(s.groupId()));
        opts.add("'scan.startup.mode' = 'group-offsets'");
        if (s.offsetReset() != null) {
            opts.add("'properties.auto.offset.reset' = " + str(s.offsetReset()));
        }
        opts.addAll(securityOptions(s.security()));
        Node.KafkaField message = s.fields().stream().filter(f -> f.column() == Node.KafkaColumn.MESSAGE)
                .findFirst().orElse(null);
        Node.KafkaField key = s.fields().stream().filter(f -> f.column() == Node.KafkaColumn.KEY).findFirst()
                .orElse(null);
        cols.add("`m_` " + raw(message == null ? DataType.STRING : message.type()));
        opts.add("'value.format' = 'raw'");
        if (key != null) {
            cols.add("`k_` " + raw(key.type()));
            opts.add("'key.format' = 'raw'");
            opts.add("'key.fields' = 'k_'");
            opts.add("'value.fields-include' = 'EXCEPT_KEY'");
        }
        List<String> select = new ArrayList<>();
        for (Node.KafkaField f : s.fields()) {
            String out = Sql.q(f.name());
            switch (f.column()) {
                case KEY -> select.add("`k_` AS " + out);
                case MESSAGE -> select.add("`m_` AS " + out);
                case TOPIC -> {
                    cols.add("`t_` STRING METADATA FROM 'topic' VIRTUAL");
                    select.add("`t_` AS " + out);
                }
                case PARTITION -> {
                    cols.add("`p_` INT METADATA FROM 'partition' VIRTUAL");
                    select.add("CAST(`p_` AS BIGINT) AS " + out);
                }
                case OFFSET -> {
                    cols.add("`o_` BIGINT METADATA FROM 'offset' VIRTUAL");
                    select.add("`o_` AS " + out);
                }
                case TIMESTAMP -> {
                    cols.add("`ts_` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL");
                    select.add(epochMillis("`ts_`") + " AS " + out);
                }
            }
        }
        EventTime et = eventTimes.get(s.id());
        if (et != null) {
            // The Kafka timestamp is the event time; the watermark trails it by the delay.
            cols.add("WATERMARK FOR `ts_` AS `ts_` - " + EventTime.interval(et.delay()));
            select.add("`ts_` AS " + Sql.q(EventTime.COLUMN));
        }
        setup.add("CREATE TEMPORARY TABLE " + table + " (" + String.join(", ", cols) + ") WITH ("
                + String.join(", ", opts) + ")");
        return "SELECT " + String.join(", ", select) + " FROM " + table;
    }

    /** Milliseconds since 1970 of a TIMESTAMP_LTZ(3) value. */
    static String epochMillis(String col) {
        return "(UNIX_TIMESTAMP(CAST(" + col + " AS STRING)) * 1000 + MOD(EXTRACT(MILLISECOND FROM " + col
                + "), 1000))";
    }

    @Override
    public String kafkaSinkStatement(Node.KafkaSink sink, String name, String ctes, String input,
                                     List<Field> inSchema, List<String> setup) {
        String table = Sql.q("sink_" + name);
        boolean keyed = sink.keyField() != null && !sink.keyField().isEmpty();
        DataType msgType = SinkSql.field(inSchema, sink.messageField()).type();
        List<String> cols = new ArrayList<>();
        List<String> opts = new ArrayList<>();
        List<String> select = new ArrayList<>();
        opts.add("'connector' = 'kafka'");
        opts.add("'topic' = " + str(sink.topic()));
        opts.add("'properties.bootstrap.servers' = " + str(sink.bootstrapServers()));
        opts.add("'value.format' = 'raw'");
        if (options.kafkaDelivery() == LowerOptions.KafkaDelivery.EXACTLY_ONCE) {
            if (!streaming()) {
                throw new io.github.rmansoor.ktra.ir.PlanException(sink.id() + ": exactly-once Kafka delivery "
                        + "needs a streaming run (--mode streaming), because Kafka transactions are committed with "
                        + "checkpoints");
            }
            opts.add("'sink.delivery-guarantee' = 'exactly-once'");
            opts.add("'sink.transactional-id-prefix' = " + str(transactionalIdPrefix(sink.id())));
            opts.add("'properties.transaction.timeout.ms' = " + str(TRANSACTION_TIMEOUT_MS));
        } else {
            opts.add("'sink.delivery-guarantee' = 'at-least-once'");
        }
        opts.addAll(securityOptions(sink.security()));
        if (keyed) {
            DataType keyType = SinkSql.field(inSchema, sink.keyField()).type();
            cols.add("`k_` " + raw(keyType));
            opts.add("'key.format' = 'raw'");
            opts.add("'key.fields' = 'k_'");
            opts.add("'value.fields-include' = 'EXCEPT_KEY'");
            // Kettle sends an empty key as no key.
            select.add(keyType == DataType.STRING ? "NULLIF(" + Sql.q(sink.keyField()) + ", '')"
                    : Sql.q(sink.keyField()));
        }
        cols.add("`m_` " + raw(msgType));
        select.add(Sql.q(sink.messageField()));
        setup.add("CREATE TEMPORARY TABLE " + table + " (" + String.join(", ", cols) + ") WITH ("
                + String.join(", ", opts) + ")");
        return "INSERT INTO " + table + "\n" + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                + "SELECT " + String.join(", ", select) + " FROM " + Sql.q(input);
    }

    @Override
    public boolean supportsTables() {
        return false;
    }

    @Override
    public String upsertStatement(Node.UpsertSink sink, String ctes, String input) {
        throw new io.github.rmansoor.ktra.ir.PlanException(sink.id() + ": Insert/Update is not supported on Flink");
    }

    @Override
    public String tableSinkStatement(Node.TableSink sink, String ctes, String input, List<Field> inSchema) {
        throw new io.github.rmansoor.ktra.ir.PlanException("Table Output is not supported on Flink yet");
    }

    @Override
    public String sinkStatement(Node.TextSink sink, String sinkName, String ctes, String input,
                                List<Field> inSchema, List<Node.SortKey> order, List<String> setup,
                                List<Diagnostic> diagnostics) {
        if (sink.header()) {
            diagnostics.add(Diagnostic.warn(sink.id(), "Flink's CSV format cannot write a header line, so the "
                    + "header is left out"));
        }
        String table = Sql.q("sink_" + sinkName);
        // Every column is finished text, enclosed by ktra as Kettle encloses. Flink's CSV writer would quote any value
        // with a space, a point, a minus or a comma, so its quoting is off.
        String cols = SinkSql.columns(sink, inSchema).stream().map(n -> Sql.q(n) + " STRING")
                .collect(Collectors.joining(", "));
        setup.add("CREATE TEMPORARY TABLE " + table + " (" + cols + ") WITH ('connector' = 'filesystem', 'path' = "
                + str(sink.path()) + ", 'format' = 'csv', 'csv.field-delimiter' = " + str(sink.delimiter())
                + ", 'csv.disable-quote-character' = 'true'"
                + (order.isEmpty() ? "" : ", 'sink.parallelism' = '1'")
                + (streaming() ? ", 'sink.rolling-policy.rollover-interval' = " + str(options.rolloverInterval())
                + ", 'sink.rolling-policy.check-interval' = '5 s'" : "") + ")");
        return "INSERT " + (streaming() ? "INTO " : "OVERWRITE ") + table + "\n"
                + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                + SinkSql.textSelect(sink, inSchema, input, order, this);
    }
}
