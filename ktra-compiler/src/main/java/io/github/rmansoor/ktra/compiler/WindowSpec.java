// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Node;

import java.util.Locale;

/**
 * Reads a window given for a Group By step: {@code SIZE[,time=FIELD][,delay=D][,start=NAME][,end=NAME]}, such as
 * {@code 1 min,time=Timestamp,delay=5 s}. A duration is a number and a unit: s, min or h.
 */
public final class WindowSpec {

    private WindowSpec() {
    }

    public static Node.Window parse(String text) {
        String[] parts = text.split(",");
        String size = duration(parts[0].trim(), "the window size");
        String time = null;
        String delay = null;
        String start = null;
        String end = null;
        for (int i = 1; i < parts.length; i++) {
            String p = parts[i].trim();
            int eq = p.indexOf('=');
            if (eq <= 0) {
                throw new IllegalArgumentException("'" + p + "' must look like name=value (time, delay, start, end)");
            }
            String key = p.substring(0, eq).trim().toLowerCase(Locale.ROOT);
            String value = p.substring(eq + 1).trim();
            switch (key) {
                case "time" -> time = value;
                case "delay" -> delay = duration(value, "the delay");
                case "start" -> start = value;
                case "end" -> end = value;
                default -> throw new IllegalArgumentException("Unknown window setting '" + key + "'. Use time, delay, "
                        + "start or end");
            }
        }
        if (delay != null && time == null) {
            throw new IllegalArgumentException("A delay needs an event-time field (time=FIELD). Processing time has "
                    + "no late rows");
        }
        return new Node.Window(size, time, delay, start, end);
    }

    private static String duration(String text, String what) {
        if (!text.matches("[0-9]+ ?(s|min|h)")) {
            throw new IllegalArgumentException(what + " '" + text + "' must be a number and a unit: s, min or h, "
                    + "such as 10 s or 1 min");
        }
        return text;
    }
}
