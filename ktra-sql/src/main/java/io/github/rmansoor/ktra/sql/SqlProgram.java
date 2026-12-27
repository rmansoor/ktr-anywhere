// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.Diagnostic;

import java.util.List;

/**
 * The SQL for one plan. Run {@code setup} first, then every statement. Each statement is self-contained, so a
 * statement can run in its own session, as the Databricks Statement Execution API does.
 */
public record SqlProgram(Dialect dialect, List<String> setup, List<SinkStatement> statements,
                         List<Diagnostic> diagnostics) {

    public SqlProgram {
        setup = List.copyOf(setup);
        statements = List.copyOf(statements);
        diagnostics = List.copyOf(diagnostics);
    }

    /** One statement per sink. */
    public record SinkStatement(String sinkId, String sql) {
    }

    /** All statements as one script, for display. */
    public String toScript() {
        StringBuilder sb = new StringBuilder();
        for (String s : setup) {
            sb.append(s).append(";\n\n");
        }
        for (SinkStatement st : statements) {
            sb.append("-- sink: ").append(st.sinkId()).append('\n').append(st.sql()).append(";\n\n");
        }
        return sb.toString();
    }
}
