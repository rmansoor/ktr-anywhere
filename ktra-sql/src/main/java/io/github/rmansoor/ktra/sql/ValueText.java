package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;

/**
 * Renders a typed column as text the way Kettle does with its default masks, for text output and for Concat Fields.
 *
 * <ul>
 *   <li>Integer: plain digits, no grouping.</li>
 *   <li>Number: at least one and at most 10 decimals, never scientific, so 15 is {@code 15.0} and 1e7 is
 *       {@code 10000000.0}. A value beyond 28 integer digits or an infinity is an error at run time.</li>
 *   <li>Big number: the same with up to 18 decimals.</li>
 *   <li>Date: {@code yyyy/MM/dd HH:mm:ss.SSS}. Boolean: {@code Y} or {@code N}.</li>
 * </ul>
 * The number rules assume a locale that uses a point as the decimal separator, as Kettle does by default on a server.
 */
final class ValueText {

    static final String DATE_MASK = "yyyy/MM/dd HH:mm:ss.SSS";

    private ValueText() {
    }

    /** SQL text of the column {@code col} of type {@code type}. NULL stays NULL. */
    static String of(String col, DataType type, Flavor f) {
        return switch (type) {
            case STRING -> col;
            case INTEGER -> "CAST(" + col + " AS STRING)";
            case BOOLEAN -> "CASE WHEN " + col + " IS NULL THEN NULL WHEN " + col + " THEN 'Y' ELSE 'N' END";
            case DATE -> "date_format(" + col + ", " + f.str(DATE_MASK) + ")";
            case NUMBER -> fraction("CAST(CAST(" + col + " AS DECIMAL(38,10)) AS STRING)");
            case BIGNUMBER -> fraction("CAST(CAST(" + col + " AS DECIMAL(38,18)) AS STRING)");
        };
    }

    /** Drops trailing zeros of a fixed-scale decimal text, but keeps one digit after the point. */
    private static String fraction(String fixedScale) {
        String trimmed = "TRIM(TRAILING '0' FROM " + fixedScale + ")";
        return "CASE WHEN " + fixedScale + " IS NULL THEN NULL WHEN " + trimmed + " LIKE '%.' THEN CONCAT(" + trimmed
                + ", '0') ELSE " + trimmed + " END";
    }

    /** True when this type needs rendering before it is written as text. */
    static boolean needsRendering(DataType t) {
        return t != DataType.STRING && t != DataType.INTEGER;
    }
}
