package io.github.rmansoor.ktra.compiler;

/**
 * A Table Input step as found in a transformation, before any schema is known.
 *
 * @param templateSql the query as written, which is what the schema hash covers
 * @param resolvedSql the query with variables replaced, as it will run
 * @param server      the host of the connection, or empty
 */
public record TableInputRef(String step, String templateSql, String resolvedSql, String connection,
                            String connectionType, String server) {
}
