// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.PlanException;

/**
 * Renders a typed column as text the way Kettle's Text File Output does (and Concat Fields, which works the same way).
 * Kettle uses the field's metadata: a listed output field replaces the stream's length and precision, and its format
 * replaces the stream's mask when it is not empty.
 *
 * <ul>
 *   <li>String: padded with spaces or cut to the length. With no length, as it is.</li>
 *   <li>Boolean: {@code Y}/{@code N}, or {@code true}/{@code false} when the length is 3 or more.</li>
 *   <li>Date: with the mask, else {@code yyyy/MM/dd HH:mm:ss.SSS}.</li>
 *   <li>Integer, Number, Big number: with the mask as a DecimalFormat pattern. Without a mask but with a length,
 *       with the pattern Kettle builds from length and precision (zeros in front). Without either, Kettle's
 *       default: plain digits for an integer, and at least one and at most 10 decimals for a number (18 for a big
 *       number), never scientific.</li>
 *   <li>NULL: empty, the field's "null if" text when it has one, or spaces of the length for a listed string field
 *       with a length.</li>
 * </ul>
 * The checked behavior is in examples/formats, run with PDI 10.1. Number rules assume a point as the decimal
 * separator, as Kettle has by default on a server.
 */
final class ValueText {

    static final String DATE_MASK = "yyyy/MM/dd HH:mm:ss.SSS";
    /** Kettle's default masks (ValueMetaBase.DEFAULT_NUMBER_FORMAT_MASK and DEFAULT_BIG_NUMBER_FORMAT_MASK). */
    static final String DEFAULT_NUMBER_MASK = "####0.0#########;-####0.0#########";
    static final String DEFAULT_BIG_NUMBER_MASK = "######0.0###################;-######0.0###################";

    /**
     * What a value is written with.
     *
     * @param listed     the field is listed in the output step, so its own length and precision apply
     * @param nullString text for NULL, or null
     */
    record Meta(DataType type, Integer length, Integer precision, String mask, boolean listed, String nullString) {

        /** A field written with the stream's metadata (no fields listed). */
        static Meta stream(Field f) {
            return new Meta(f.type(), f.length(), f.precision(), f.mask(), false, null);
        }

        /** A listed field: its length and precision replace the stream's, and its format when it has one. */
        static Meta listed(Field f, Node.OutputField o) {
            return new Meta(f.type(), o.length(), o.precision(), o.format() != null ? o.format() : f.mask(), true,
                    o.nullString());
        }
    }

    private ValueText() {
    }

    /** SQL text of {@code col}. NULL stays NULL unless the metadata gives it a text. */
    static String of(String col, Meta m, Flavor f) {
        String text = nonNull(col, m, f);
        String whenNull = null;
        if (m.nullString() != null) {
            whenNull = f.str(m.nullString());
        } else if (m.listed() && m.type() == DataType.STRING && m.length() != null) {
            whenNull = f.str(" ".repeat(m.length()));
        }
        return whenNull == null ? text : "CASE WHEN " + col + " IS NULL THEN " + whenNull + " ELSE " + text + " END";
    }

    /** SQL text of {@code col} with Kettle's default masks and no length. */
    static String of(String col, DataType type, Flavor f) {
        return of(col, new Meta(type, null, null, null, false, null), f);
    }

    private static String nonNull(String col, Meta m, Flavor f) {
        return switch (m.type()) {
            case STRING -> m.length() == null ? col : "RPAD(" + col + ", " + m.length() + ", ' ')";
            case BOOLEAN -> {
                String[] yes = m.length() != null && m.length() >= 3 ? new String[] {"'true'", "'false'"}
                        : new String[] {"'Y'", "'N'"};
                yield "CASE WHEN " + col + " IS NULL THEN NULL WHEN " + col + " THEN " + yes[0] + " ELSE " + yes[1]
                        + " END";
            }
            case DATE -> f.formatDate(col, checkDateMask(m.mask() == null ? DATE_MASK : m.mask()));
            case INTEGER, NUMBER, BIGNUMBER -> {
                String pattern = m.mask() != null ? m.mask() : m.length() == null ? null
                        : m.type() == DataType.INTEGER ? integerPattern(m.length())
                        : numberPattern(m.length(), m.precision());
                if (pattern == null && f.exactDefaultNumbers() && m.type() != DataType.INTEGER) {
                    pattern = m.type() == DataType.NUMBER ? DEFAULT_NUMBER_MASK : DEFAULT_BIG_NUMBER_MASK;
                }
                if (pattern == null) {
                    yield defaultNumber(col, m.type());
                }
                yield f.formatNumber(col, m.type(), pattern);
            }
        };
    }

    /** Kettle's default rendering, with no mask and no length. */
    private static String defaultNumber(String col, DataType type) {
        return switch (type) {
            case INTEGER -> "CAST(" + col + " AS STRING)";
            case NUMBER -> fraction("CAST(CAST(" + col + " AS DECIMAL(38,10)) AS STRING)");
            case BIGNUMBER -> fraction("CAST(CAST(" + col + " AS DECIMAL(38,18)) AS STRING)");
            default -> throw new IllegalArgumentException(type.toString());
        };
    }

    /** The integer pattern Kettle builds for a length: a space or minus, then zeros (ValueMetaBase). */
    static String integerPattern(int length) {
        String zeros = "0".repeat(length);
        return " " + zeros + ";-" + zeros;
    }

    /** The number pattern Kettle builds for a length and precision (ValueMetaBase.buildNumberPattern). */
    static String numberPattern(int length, Integer precision) {
        StringBuilder p = new StringBuilder(" ");
        if (precision == null) {
            p.append("0".repeat(length)).append(".00");
        } else {
            p.append("0".repeat(length + 1));
            int pos = length - precision + 1;
            if (pos >= 0 && pos < p.length()) {
                p.setCharAt(pos, '.');
            }
        }
        StringBuilder negative = new StringBuilder(p);
        negative.setCharAt(0, '-');
        return p + ";" + negative;
    }

    /**
     * A date mask that means the same in Java's SimpleDateFormat (Kettle) and in the engines. Letters outside the
     * common ones, and fractions of a second other than SSS, are refused by name.
     */
    static String checkDateMask(String mask) {
        boolean quoted = false;
        for (int i = 0; i < mask.length(); i++) {
            char ch = mask.charAt(i);
            if (ch == '\'') {
                quoted = !quoted;
                continue;
            }
            if (quoted || !Character.isLetter(ch)) {
                continue;
            }
            if ("yMdHhmsEa".indexOf(ch) < 0 && ch != 'S') {
                throw new PlanException("The date format '" + mask + "' uses '" + ch + "', which is not supported. "
                        + "Use y, M, d, H, h, m, s, SSS, E and a");
            }
            if (ch == 'S') {
                int run = 0;
                while (i + run < mask.length() && mask.charAt(i + run) == 'S') {
                    run++;
                }
                if (run != 3) {
                    throw new PlanException("The date format '" + mask + "' has " + run + " S. Only SSS "
                            + "(milliseconds) is supported");
                }
                i += run - 1;
            }
        }
        return mask;
    }

    /** Drops trailing zeros of a fixed-scale decimal text, but keeps one digit after the point. */
    private static String fraction(String fixedScale) {
        String trimmed = "TRIM(TRAILING '0' FROM " + fixedScale + ")";
        return "CASE WHEN " + fixedScale + " IS NULL THEN NULL WHEN " + trimmed + " LIKE '%.' THEN CONCAT(" + trimmed
                + ", '0') ELSE " + trimmed + " END";
    }

    /**
     * True when a column with this metadata is changed on its way to text: everything except a string without a
     * length and an integer without a mask or length, when neither has a "null if" text.
     */
    static boolean needsRendering(Meta m) {
        if (m.nullString() != null) {
            return true;
        }
        return switch (m.type()) {
            case STRING -> m.length() != null;
            case INTEGER -> m.mask() != null || m.length() != null;
            default -> true;
        };
    }

    /** True when this type needs rendering with default metadata. */
    static boolean needsRendering(DataType t) {
        return t != DataType.STRING && t != DataType.INTEGER;
    }
}
