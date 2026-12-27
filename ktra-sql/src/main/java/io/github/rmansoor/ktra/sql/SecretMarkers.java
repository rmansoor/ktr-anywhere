// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Placeholders for secrets in generated SQL. The SQL that is printed, planned or logged holds only the placeholder; the
 * value is put in by {@link #bind} just before the statement is sent. A placeholder always stands inside a SQL string
 * literal, so the value is escaped for that literal, and also for the JAAS quoted string it may stand in.
 */
public final class SecretMarkers {

    private static final Pattern MARKER = Pattern.compile("\\{\\{ktra-secret(-jaas)?:([A-Za-z0-9_.\\-]+)}}");

    private SecretMarkers() {
    }

    /** The placeholder for a value that is a whole SQL string literal, such as a trust store password. */
    public static String plain(String name) {
        return "{{ktra-secret:" + name + "}}";
    }

    /** The placeholder for a value inside a double-quoted JAAS option, inside a SQL string literal. */
    public static String jaas(String name) {
        return "{{ktra-secret-jaas:" + name + "}}";
    }

    /** The names of the secrets used in {@code sql}, sorted. */
    public static List<String> names(String sql) {
        TreeSet<String> out = new TreeSet<>();
        Matcher m = MARKER.matcher(sql);
        while (m.find()) {
            out.add(m.group(2));
        }
        return new ArrayList<>(out);
    }

    /**
     * {@code sql} with every placeholder replaced by its value.
     *
     * @throws IllegalArgumentException when {@code values} has no value for a name. The message names the secret only
     */
    public static String bind(String sql, Function<String, String> values) {
        Matcher m = MARKER.matcher(sql);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String v = values.apply(m.group(2));
            if (v == null) {
                throw new IllegalArgumentException("There is no value for the secret " + m.group(2));
            }
            if (m.group(1) != null) {
                v = v.replace("\\", "\\\\").replace("\"", "\\\"");
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(v.replace("'", "''")));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /** Escapes a value for a double-quoted JAAS option. */
    static String jaasQuote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
