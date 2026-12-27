// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink.functions;

import org.apache.flink.table.functions.ScalarFunction;

import java.math.BigDecimal;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * {@code ktra_format_number(value, pattern)}: the text Kettle writes for a number with a java.text.DecimalFormat
 * pattern. Kettle formats with DecimalFormat, which rounds the exact value half-even: a double is formatted from its
 * binary value (2.675 with two decimals is 2.67), a big number from its decimal value. The symbols are a point and a
 * comma, as ktra assumes everywhere.
 *
 * <p>ktra passes a number as DOUBLE, an integer as BIGINT, and a big number as its decimal text (STRING), so no value
 * is rounded on the way in. NULL in gives NULL out.
 */
public class FormatNumber extends ScalarFunction {

    private static final DecimalFormatSymbols SYMBOLS = DecimalFormatSymbols.getInstance(Locale.US);

    /** DecimalFormat is not thread-safe; a function instance runs in one task thread. */
    private transient Map<String, DecimalFormat> formats;

    private DecimalFormat format(String pattern) {
        if (formats == null) {
            formats = new HashMap<>();
        }
        return formats.computeIfAbsent(pattern, p -> new DecimalFormat(p, SYMBOLS));
    }

    public String eval(Double value, String pattern) {
        return value == null || pattern == null ? null : format(pattern).format(value.doubleValue());
    }

    public String eval(Long value, String pattern) {
        return value == null || pattern == null ? null : format(pattern).format(value.longValue());
    }

    /** A big number, as its decimal text. */
    public String eval(String decimalText, String pattern) {
        return decimalText == null || pattern == null ? null : format(pattern).format(new BigDecimal(decimalText));
    }
}
