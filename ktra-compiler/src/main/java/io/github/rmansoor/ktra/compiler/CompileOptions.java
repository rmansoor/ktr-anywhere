package io.github.rmansoor.ktra.compiler;

/**
 * @param sidecar                 schemas of the Table Input steps
 * @param allowForeignConnections accept a Table Input or Output that uses a connection that is not a Databricks
 *                                connection. The query then runs on the warehouse, not on that database
 */
public record CompileOptions(SchemaSidecar sidecar, boolean allowForeignConnections) {

    public CompileOptions {
        sidecar = sidecar == null ? SchemaSidecar.empty() : sidecar;
    }

    public static CompileOptions defaults() {
        return new CompileOptions(SchemaSidecar.empty(), false);
    }
}
