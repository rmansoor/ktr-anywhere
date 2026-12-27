// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;

import java.util.List;

/** The parts of the SQL that differ between engines. Everything else is shared in {@link Lowering}. */
interface Flavor {

    /** A string literal. */
    String str(String s);

    String type(DataType t);

    /** {@code a} equals {@code b}, where NULL equals NULL. */
    String nullSafeEq(String a, String b);

    /** Integer division that truncates toward zero. */
    String intDiv(String a, String b);

    String contains(String text, String part);

    String startsWith(String text, String part);

    String endsWith(String text, String part);

    /** True when the whole text matches the regular expression. NULL input gives NULL. */
    String fullMatch(String text, String regexExpr);

    String trim(Node.Trim mode, String col);

    String toTimestamp(String text, String javaPattern);

    /** Text of a date or timestamp column with a mask that {@link ValueText#checkDateMask} accepted. */
    String formatDate(String col, String mask);

    /**
     * Text of a numeric column with a java.text.DecimalFormat pattern, as Kettle writes it: half-even rounding of the
     * exact value, default symbols.
     */
    String formatNumber(String col, io.github.rmansoor.ktra.ir.DataType type, String pattern);

    /**
     * An expression that stops the run with {@code message} when it is evaluated. {@code count} is a number column
     * added to the message, which also keeps the planner from evaluating the expression early.
     */
    String fail(String message, String count);

    /** True when {@link #formatNumber} takes every DecimalFormat pattern, not only a common subset. */
    default boolean anyNumberPattern() {
        return true;
    }

    /**
     * True when numbers without a mask or length are written with {@link #formatNumber} and Kettle's default masks,
     * which is exact. Otherwise they are written with a decimal cast, which can differ from Kettle on a tie in the
     * tenth decimal.
     */
    default boolean exactDefaultNumbers() {
        return false;
    }

    /** True when the source with this id gives the event-time column of a window ({@link EventTime}). */
    default boolean hasEventTime(String sourceId) {
        return false;
    }

    /** True when windowed Group By steps can be lowered (Flink streaming). */
    default boolean supportsWindows() {
        return false;
    }

    /** A FROM item with {@code rows} rows and one column {@code n}, never NULL (Row Generator). May add DDL to setup. */
    String rowsFrom(String name, long rows, List<String> setup);

    /**
     * An expression that grows with the position of a row in its file, when the rows come straight from a file
     * through steps that keep their order; null when the engine has none.
     */
    default String fileOrder() {
        return null;
    }

    /** The FROM item that reads a CSV file as all-text columns. May add DDL to {@code setup}. */
    String csvFrom(Node.CsvSource source, String viewName, List<String> setup);

    /** The query that reads a Kafka source, with the output fields named and typed. May add DDL to {@code setup}. */
    String kafkaSource(Node.KafkaSource source, String name, List<String> setup);

    /** The statement that sends the rows of {@code input} to Kafka. May add DDL to {@code setup}. */
    String kafkaSinkStatement(Node.KafkaSink sink, String name, String ctes, String input, List<Field> inSchema,
                              List<String> setup);

    /** Whether queries on catalog tables can be run. Only the Spark SQL dialects can. */
    boolean supportsTables();

    /** The statement that inserts the rows of {@code input} into a table. */
    String tableSinkStatement(Node.TableSink sink, String ctes, String input, List<Field> inSchema);

    /** The statement that inserts or updates the rows of {@code input} in a table (Insert/Update). */
    String upsertStatement(Node.UpsertSink sink, String ctes, String input);

    /**
     * The statement that writes a sink.
     *
     * @param sinkName name that is unique in the plan, for DDL
     * @param setup    receives DDL that must run before the statement
     */
    String sinkStatement(Node.TextSink sink, String sinkName, String ctes, String input, List<Field> inSchema,
                         List<Node.SortKey> order, List<String> setup, List<Diagnostic> diagnostics);
}
