// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

/** Where the generated SQL runs. */
public enum Dialect {
    /**
     * Databricks SQL, including serverless SQL warehouses. Files are read with {@code read_files}, so the
     * statements are self-contained and need no setup.
     */
    DATABRICKS,
    /** Open source Apache Spark SQL. Files are exposed through temporary views created by setup statements. */
    SPARK,
    /** Apache Flink SQL (2.4 or later), batch mode. Sources and sinks are tables created by setup statements. */
    FLINK
}
