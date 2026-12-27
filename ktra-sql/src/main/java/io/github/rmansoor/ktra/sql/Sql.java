// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

/** Identifier quoting. Spark SQL and Flink SQL both quote with backticks. */
final class Sql {

    private Sql() {
    }

    static String q(String name) {
        return "`" + name.replace("`", "``") + "`";
    }
}
