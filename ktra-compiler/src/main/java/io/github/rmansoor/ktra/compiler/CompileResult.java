// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Plan;

import java.util.List;

/**
 * Outcome of compiling a transformation. {@code plan} is null when there is at least one ERROR diagnostic.
 */
public record CompileResult(Plan plan, List<Diagnostic> diagnostics) {

    public CompileResult {
        diagnostics = List.copyOf(diagnostics);
    }

    public boolean hasErrors() {
        return diagnostics.stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR);
    }

    /** The plan, or an exception that lists every error. */
    public Plan planOrThrow() {
        if (hasErrors() || plan == null) {
            StringBuilder sb = new StringBuilder("The transformation cannot be compiled:");
            diagnostics.stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR)
                    .forEach(d -> sb.append("\n  ").append(d));
            throw new IllegalStateException(sb.toString());
        }
        return plan;
    }
}
