// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Substitutes {@code ${NAME}} and {@code %%NAME%%} from the supplied parameters. */
final class Vars {

    private static final Pattern REF = Pattern.compile("\\$\\{([^}]+)}|%%([^%]+)%%");

    private final Map<String, String> values;
    private final Set<String> unresolved = new HashSet<>();

    Vars(Map<String, String> values) {
        this.values = values;
    }

    String apply(String text) {
        if (text == null) {
            return null;
        }
        Matcher m = REF.matcher(text);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String name = m.group(1) != null ? m.group(1) : m.group(2);
            String v = values.get(name);
            if (v == null) {
                unresolved.add(name);
                m.appendReplacement(sb, Matcher.quoteReplacement(m.group()));
            } else {
                m.appendReplacement(sb, Matcher.quoteReplacement(v));
            }
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /** True when a value was given for this name. */
    boolean has(String name) {
        return values.containsKey(name);
    }

    List<String> unresolved() {
        return new ArrayList<>(unresolved);
    }
}
