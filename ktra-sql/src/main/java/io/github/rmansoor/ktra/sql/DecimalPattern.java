// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

/**
 * The parts of a {@code java.text.DecimalFormat} pattern that ktra can write in SQL without DecimalFormat: digits with
 * an optional grouping, optional decimals, an optional negative subpattern, and literal text around the number. The
 * symbols are the defaults ({@code .} and {@code ,}).
 *
 * @param positivePrefix text before a positive number
 * @param negativePrefix text before a negative number ({@code -} and the positive prefix when there is no subpattern)
 * @param suffix         text after the number
 * @param minInt         fewest integer digits (zeros in front fill up to it)
 * @param grouping       digits per group, or 0 for no grouping
 * @param minFrac        fewest decimals
 * @param maxFrac        most decimals; the value is rounded half-even to it, as DecimalFormat does
 * @param pointAlways    the point is written even with no decimals (a pattern such as {@code 000.})
 */
record DecimalPattern(String positivePrefix, String negativePrefix, String suffix, int minInt, int grouping,
                      int minFrac, int maxFrac, boolean pointAlways) {

    /** Characters that make a pattern something this subset does not cover: percent, per mille, currency, exponent, quotes. */
    private static final String UNSUPPORTED = "%\u2030\u00a4E'";

    /** The pattern, or null when it uses anything outside the subset. */
    static DecimalPattern parse(String pattern) {
        for (char ch : pattern.toCharArray()) {
            if (UNSUPPORTED.indexOf(ch) >= 0) {
                return null;
            }
        }
        String positive = pattern;
        String negativePart = null;
        int semi = pattern.indexOf(';');
        if (semi >= 0) {
            positive = pattern.substring(0, semi);
            negativePart = pattern.substring(semi + 1);
            if (negativePart.indexOf(';') >= 0) {
                return null;
            }
        }
        Part pos = Part.of(positive);
        if (pos == null || pos.number.isEmpty()) {
            return null;
        }
        String negPrefix = "-" + pos.prefix;
        String suffix = pos.suffix;
        if (negativePart != null) {
            Part neg = Part.of(negativePart);
            if (neg == null) {
                return null;
            }
            negPrefix = neg.prefix;
            if (!neg.suffix.equals(pos.suffix)) {
                return null;
            }
        }
        String number = pos.number;
        int point = number.indexOf('.');
        String intPart = point < 0 ? number : number.substring(0, point);
        String fracPart = point < 0 ? "" : number.substring(point + 1);
        if (fracPart.indexOf(',') >= 0 || fracPart.indexOf('.') >= 0) {
            return null;
        }
        // In the decimals, zeros must come before hashes (0.0## yes, 0.#0 no).
        if (!fracPart.matches("0*#*")) {
            return null;
        }
        // In the integer part, hashes must come before zeros, ignoring the grouping commas.
        String intDigits = intPart.replace(",", "");
        if (!intDigits.matches("#*0*")) {
            return null;
        }
        int lastComma = intPart.lastIndexOf(',');
        int grouping = lastComma < 0 ? 0 : intPart.length() - lastComma - 1;
        if (lastComma >= 0 && grouping == 0) {
            return null;
        }
        int minInt = (int) intDigits.chars().filter(ch -> ch == '0').count();
        int minFrac = (int) fracPart.chars().filter(ch -> ch == '0').count();
        return new DecimalPattern(pos.prefix, negPrefix, suffix, minInt, grouping, minFrac, fracPart.length(),
                point >= 0 && fracPart.isEmpty());
    }

    /** Prefix, the run of number characters, and suffix of one subpattern. */
    private record Part(String prefix, String number, String suffix) {
        static Part of(String s) {
            int start = -1;
            int end = -1;
            for (int i = 0; i < s.length(); i++) {
                if ("#0,.".indexOf(s.charAt(i)) >= 0) {
                    if (start < 0) {
                        start = i;
                    }
                    end = i + 1;
                }
            }
            if (start < 0) {
                return new Part(s, "", "");
            }
            String number = s.substring(start, end);
            for (char ch : number.toCharArray()) {
                if ("#0,.".indexOf(ch) < 0) {
                    return null;
                }
            }
            return new Part(s.substring(0, start), number, s.substring(end));
        }
    }
}
