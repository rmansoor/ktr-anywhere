// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.PlanException;

/**
 * The type changes of Select Values' Meta-data tab, as PDI 10.1 converts the values. Checked with Pan:
 * <ul>
 *   <li>text to a number: read with the conversion mask ({@code 1,234} with {@code #,##0} is 1234);</li>
 *   <li>text to a date: read with the conversion mask, or the field's own;</li>
 *   <li>a number to text: written with the conversion mask; when the value is still as a text file input read it,
 *       Kettle keeps up to 50 decimals whatever the mask says ({@code 1234.5678} with {@code #,##0.00} is
 *       {@code 1,234.5678}), otherwise the mask's decimals ({@code 1,234.57});</li>
 *   <li>a date to text: written with the conversion mask, or the field's own.</li>
 * </ul>
 * Other changes are refused by name.
 */
final class SelectMetaSql {

    /** ValueMetaBase.convertNumberToString sets this many decimals at most when the storage mask differs. */
    static final int TEXT_STORAGE_DECIMALS = 50;

    private SelectMetaSql() {
    }

    /** SQL for {@code col}, a field with the metadata {@code from}, after the change {@code m}. */
    static String convert(String nodeId, String col, Field from, Node.MetaChange m, Flavor f) {
        DataType to = m.type();
        if (to == null || to == from.type()) {
            return col;
        }
        String what = nodeId + ": Meta-data of '" + m.name() + "': " + from.type() + " to " + to;
        switch (from.type()) {
            case STRING -> {
                String text = "NULLIF(" + col + ", '')";
                switch (to) {
                    case INTEGER, NUMBER, BIGNUMBER -> {
                        if (m.mask() == null) {
                            return "CAST(" + text + " AS " + f.type(to) + ")";
                        }
                        if (!m.mask().matches("[#0,.]+(;-[#0,.]+)?")) {
                            throw new PlanException(what + " with the mask '" + m.mask() + "' is not supported yet. "
                                    + "Supported: digits (0 and #), grouping (,), decimals (.) and a negative "
                                    + "subpattern starting with -");
                        }
                        return "CAST(REPLACE(" + text + ", ',', '') AS " + f.type(to) + ")";
                    }
                    case DATE -> {
                        String mask = m.mask() != null ? m.mask() : from.mask() != null ? from.mask()
                                : ValueText.DATE_MASK;
                        return f.toTimestamp(text, ValueText.checkDateMask(mask));
                    }
                    default -> throw new PlanException(what + " is not supported yet");
                }
            }
            case INTEGER, NUMBER, BIGNUMBER -> {
                if (to != DataType.STRING) {
                    throw new PlanException(what + " is not supported yet");
                }
                if (m.mask() == null) {
                    if (from.length() != null || from.precision() != null) {
                        // Pan gave " 0001234." for 1234.5678 with length 9 and precision 2: not modelled yet.
                        throw new PlanException(what + " without a conversion mask, from a field with a length or "
                                + "precision, is not supported yet. Give a conversion mask");
                    }
                    return ValueText.of(col, from.type(), f);
                }
                String pattern = m.mask();
                if (from.type() != DataType.INTEGER && from.fromText() && !pattern.equals(from.mask())) {
                    if (!f.anyNumberPattern()) {
                        throw new PlanException(what + " with a mask, for a value read from a text file, keeps up to "
                                + TEXT_STORAGE_DECIMALS + " decimals in Kettle. On Flink that needs the ktra Flink "
                                + "functions (--flink-functions-jar, or the jar in Flink's lib and --flink-functions "
                                + "true)");
                    }
                    pattern = upToDecimals(pattern, TEXT_STORAGE_DECIMALS);
                }
                return f.formatNumber(col, from.type(), pattern);
            }
            case DATE -> {
                if (to != DataType.STRING) {
                    throw new PlanException(what + " is not supported yet");
                }
                String mask = m.mask() != null ? m.mask() : from.mask() != null ? from.mask() : ValueText.DATE_MASK;
                return f.formatDate(col, ValueText.checkDateMask(mask));
            }
            default -> throw new PlanException(what + " is not supported yet");
        }
    }

    /**
     * The DecimalFormat pattern that formats as {@code pattern} with setMaximumFractionDigits(max): optional
     * decimals ({@code #}) are added after the last digit of the positive part. The negative part only gives the
     * prefix and suffix, so it stays.
     */
    static String upToDecimals(String pattern, int max) {
        if (pattern.matches(".*['%\u2030\u00a4E].*")) {
            throw new PlanException("The mask '" + pattern + "' (quotes, percent, per mille, currency or exponent) is "
                    + "not supported yet in a Meta-data change from a number to text");
        }
        int semi = pattern.indexOf(';');
        String positive = semi < 0 ? pattern : pattern.substring(0, semi);
        String rest = semi < 0 ? "" : pattern.substring(semi);
        int last = Math.max(positive.lastIndexOf('0'), positive.lastIndexOf('#'));
        if (positive.indexOf('0') < 0) {
            // Only # digits: DecimalFormat then writes no integer zero (.125), which a pattern with a point does.
            throw new PlanException("The mask '" + pattern + "' (no 0 digit) is not supported yet in a Meta-data "
                    + "change from a number to text");
        }
        int point = positive.indexOf('.');
        if (point > last) {
            // Such as 00000. : the point is always written, which a pattern with optional decimals cannot say.
            throw new PlanException("The mask '" + pattern + "' (a point with no digits after it) is not supported "
                    + "yet in a Meta-data change from a number to text");
        }
        int have = point < 0 ? 0 : (int) positive.substring(point + 1, last + 1).chars()
                .filter(c -> c == '0' || c == '#').count();
        String add = (point < 0 ? "." : "") + "#".repeat(Math.max(0, max - have));
        return positive.substring(0, last + 1) + add + positive.substring(last + 1) + rest;
    }
}
