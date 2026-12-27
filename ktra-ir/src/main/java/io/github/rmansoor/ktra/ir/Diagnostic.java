// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

/** A finding from the compiler or a backend. An ERROR means the plan must not run. */
public record Diagnostic(Severity severity, String node, String message) {
    public enum Severity { INFO, WARN, ERROR }

    public static Diagnostic error(String node, String message) {
        return new Diagnostic(Severity.ERROR, node, message);
    }

    public static Diagnostic warn(String node, String message) {
        return new Diagnostic(Severity.WARN, node, message);
    }

    public static Diagnostic info(String node, String message) {
        return new Diagnostic(Severity.INFO, node, message);
    }

    @Override
    public String toString() {
        return severity + (node == null ? "" : " [" + node + "]") + ": " + message;
    }
}
