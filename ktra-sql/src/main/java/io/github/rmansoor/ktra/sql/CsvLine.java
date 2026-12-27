// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import java.util.regex.Pattern;

/**
 * Splits one line of a delimited file into fields in SQL, as Kettle 10.1's CSV Input does. Checked with Pan:
 * <ul>
 *   <li>an enclosure counts only as the first character of a field; elsewhere it is plain text;</li>
 *   <li>inside an enclosure the separator is text, and a doubled enclosure is one enclosure;</li>
 *   <li>after the closing enclosure, the text up to the next separator still belongs to the field;</li>
 *   <li>of an enclosed field, the first and the last character are dropped, and doubled enclosures are made
 *       single ({@code "a"b} gives {@code a"});</li>
 *   <li>a line with fewer fields gives NULL for the rest; extra fields are dropped.</li>
 * </ul>
 * Used where the engine's own CSV reader differs, such as Flink's, which fails on an empty line. The pattern takes
 * the fields before the wanted one atomically, so a short line does not backtrack.
 */
final class CsvLine {

    private CsvLine() {
    }

    /** The Java regex of one field: enclosed (possibly not closed) or plain. */
    static String fieldRegex(String delimiter, String enclosure) {
        String d = Pattern.quote(delimiter);
        String plain = "(?:(?!" + d + ").)*";
        if (enclosure == null || enclosure.isEmpty()) {
            return plain;
        }
        String e = Pattern.quote(enclosure);
        return e + "(?:" + e + e + "|(?!" + e + ").)*(?:" + e + plain + ")?|" + plain;
    }

    /** The regex whose first group is field {@code index} (from 0) of a line. */
    static String regex(String delimiter, String enclosure, int index) {
        String f = "(?>" + fieldRegex(delimiter, enclosure) + ")";
        return "(?s)^" + (index == 0 ? "" : "(?:" + f + Pattern.quote(delimiter) + "){" + index + "}") + "(" + f + ")";
    }

    /** SQL for the text of field {@code index} of {@code line}, NULL when the line is shorter. */
    static String field(Flavor f, String line, String delimiter, String enclosure, int index) {
        String raw = "REGEXP_EXTRACT(" + line + ", " + f.str(regex(delimiter, enclosure, index)) + ", 1)";
        if (enclosure == null || enclosure.isEmpty()) {
            return raw;
        }
        // The parsed fields are columns of their own (see FlinkFlavor.csvFrom), so using the raw text several
        // times here does not grow the later expressions.
        int n = enclosure.length();
        String inner = "REPLACE(SUBSTRING(" + raw + " FROM " + (n + 1) + " FOR GREATEST(CHAR_LENGTH(" + raw + ") - "
                + (2 * n) + ", 0)), " + f.str(enclosure + enclosure) + ", " + f.str(enclosure) + ")";
        return "CASE WHEN SUBSTRING(" + raw + " FROM 1 FOR " + n + ") = " + f.str(enclosure) + " THEN " + inner
                + " ELSE " + raw + " END";
    }
}
