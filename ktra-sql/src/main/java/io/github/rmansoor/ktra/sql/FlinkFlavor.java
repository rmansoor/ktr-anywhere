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

    FlinkFlavor(LowerOptions options) {
        this(options, "plan");
    }

    FlinkFlavor(LowerOptions options, String planName) {
        this.options = options;
        this.planName = planName;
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
    public String toTimestamp(String text, String javaPattern) {
        boolean hasTime = javaPattern.contains("H") || javaPattern.contains("h");
        return hasTime ? "TO_TIMESTAMP(" + text + ", " + str(javaPattern) + ")"
                : "CAST(TO_DATE(" + text + ", " + str(javaPattern) + ") AS TIMESTAMP(3))";
    }

    private String csvOptions(String delimiter, String enclosure) {
        List<String> o = new ArrayList<>();
        o.add("'format' = 'csv'");
        o.add("'csv.field-delimiter' = " + str(delimiter));
        if (enclosure == null || enclosure.isEmpty()) {
            o.add("'csv.disable-quote-character' = 'true'");
        } else {
            o.add("'csv.quote-character' = " + str(enclosure));
        }
        return String.join(", ", o);
    }

    @Override
    public String csvFrom(Node.CsvSource s, String viewName, List<String> setup) {
        String table = Sql.q("src_" + viewName);
        String cols = s.fields().stream().map(f -> Sql.q(f.name()) + " STRING").collect(Collectors.joining(", "));
        setup.add("CREATE TEMPORARY TABLE " + table + " (" + cols + ") WITH ('connector' = 'filesystem', 'path' = "
                + str(s.path()) + ", " + csvOptions(s.delimiter(), s.enclosure())
                + (s.header() ? ", 'csv.ignore-first-line' = 'true'" : "")
                + (streaming() ? ", 'source.monitor-interval' = " + str(options.monitorInterval()) : "") + ")");
        return table;
    }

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
        String cols = SinkSql.columns(sink, inSchema).stream()
                .map(n -> Sql.q(n) + " " + type(SinkSql.writtenType(SinkSql.field(inSchema, n).type())))
                .collect(Collectors.joining(", "));
        setup.add("CREATE TEMPORARY TABLE " + table + " (" + cols + ") WITH ('connector' = 'filesystem', 'path' = "
                + str(sink.path()) + ", " + csvOptions(sink.delimiter(), sink.enclosure())
                + (order.isEmpty() ? "" : ", 'sink.parallelism' = '1'")
                + (streaming() ? ", 'sink.rolling-policy.rollover-interval' = " + str(options.rolloverInterval())
                + ", 'sink.rolling-policy.check-interval' = '5 s'" : "") + ")");
        return "INSERT " + (streaming() ? "INTO " : "OVERWRITE ") + table + "\n"
                + (ctes.isEmpty() ? "" : "WITH " + ctes + "\n")
                + "SELECT " + String.join(", ", SinkSql.selectList(sink, inSchema, this))
                + " FROM " + Sql.q(input) + " s" + SinkSql.orderBy(order, inSchema);
    }
}
