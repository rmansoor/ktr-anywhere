// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

/**
 * @param sidecar                 schemas of the Table Input steps
 * @param allowForeignConnections accept a Table Input or Output that uses a connection that is not a Databricks
 *                                connection. The query then runs on the warehouse, not on that database
 * @param windows                 windows of Group By steps for a streaming run, by step name ({@link WindowSpec}).
 *                                They are added to the sidecar's windows and win over them
 */
public record CompileOptions(SchemaSidecar sidecar, boolean allowForeignConnections, java.util.Map<String, String> windows) {

    public CompileOptions {
        sidecar = sidecar == null ? SchemaSidecar.empty() : sidecar;
        java.util.Map<String, String> all = new java.util.TreeMap<>(sidecar.windows());
        if (windows != null) {
            all.putAll(windows);
        }
        windows = java.util.Map.copyOf(all);
    }

    public CompileOptions(SchemaSidecar sidecar, boolean allowForeignConnections) {
        this(sidecar, allowForeignConnections, null);
    }

    public static CompileOptions defaults() {
        return new CompileOptions(SchemaSidecar.empty(), false);
    }
}
