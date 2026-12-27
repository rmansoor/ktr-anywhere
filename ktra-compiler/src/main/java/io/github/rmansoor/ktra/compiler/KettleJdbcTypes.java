// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The field Kettle makes of a Databricks column in Table Input. PDI 10.1 builds it from the JDBC result set metadata
 * (ValueMetaBase.getValueFromSQLType). Seen with PDI 10.1, a generic JDBC connection and the Databricks JDBC drivers
 * 2.6.33 and 3.5.0, which report the same sizes:
 * <ul>
 *   <li>TINYINT, SMALLINT, INT, BIGINT: Integer, length 2, 4, 9, 15, with the Integer mask (so no zeros in front);</li>
 *   <li>FLOAT, DOUBLE: Number, length 7, 15, no precision, with the Number mask;</li>
 *   <li>DECIMAL(p,s): Integer when s is 0 and p is at most 18, BigNumber when p is above 15, Number otherwise;
 *       length p, precision s, with the type's mask;</li>
 *   <li>STRING, VARCHAR(n), CHAR(n): String, length 255 (the size the drivers report), so a text output pads to
 *       255;</li>
 *   <li>BOOLEAN: Boolean; DATE: Date; TIMESTAMP: Date, length 9.</li>
 * </ul>
 */
public final class KettleJdbcTypes {

    static final String INTEGER_MASK = "####0;-####0";
    static final String NUMBER_MASK = "####0.0#########;-####0.0#########";
    static final String BIG_NUMBER_MASK = "######0.0###################;-######0.0###################";
    /** The column size the Databricks JDBC drivers report for every string type. */
    static final int STRING_LENGTH = 255;

    private static final Pattern DECIMAL = Pattern.compile("\\(\\s*(\\d+)\\s*(?:,\\s*(\\d+)\\s*)?\\)");

    private KettleJdbcTypes() {
    }

    /** The Kettle field for a column of the given Spark SQL type. */
    public static Field field(String column, String sparkType) {
        String t = sparkType.toLowerCase(Locale.ROOT).trim();
        int paren = t.indexOf('(');
        String base = paren < 0 ? t : t.substring(0, paren).trim();
        return switch (base) {
            case "tinyint", "byte" -> integer(column, 2);
            case "smallint", "short" -> integer(column, 4);
            case "int", "integer" -> integer(column, 9);
            case "bigint", "long" -> integer(column, 15);
            case "float", "real" -> new Field(column, DataType.NUMBER, 7, null, NUMBER_MASK);
            case "double" -> new Field(column, DataType.NUMBER, 15, null, NUMBER_MASK);
            case "decimal", "dec", "numeric" -> decimal(column, paren < 0 ? "" : t.substring(paren));
            case "string", "varchar", "char" -> new Field(column, DataType.STRING, STRING_LENGTH, null, null);
            case "boolean" -> new Field(column, DataType.BOOLEAN);
            case "date" -> new Field(column, DataType.DATE);
            case "timestamp", "timestamp_ntz", "timestamp_ltz" -> new Field(column, DataType.DATE, 9, null, null);
            default -> throw new IllegalArgumentException("Column '" + column + "' has the type " + sparkType
                    + ", which is not supported. Cast it in the query, for example CAST(" + column + " AS STRING)");
        };
    }

    private static Field integer(String column, int length) {
        return new Field(column, DataType.INTEGER, length, 0, INTEGER_MASK);
    }

    private static Field decimal(String column, String args) {
        // Spark's DECIMAL without arguments is DECIMAL(10,0).
        int p = 10;
        int s = 0;
        Matcher m = DECIMAL.matcher(args);
        if (m.find()) {
            p = Integer.parseInt(m.group(1));
            s = m.group(2) == null ? 0 : Integer.parseInt(m.group(2));
        }
        if (s == 0 && p <= 18) {
            return integer(column, p);
        }
        return p > 15 ? new Field(column, DataType.BIGNUMBER, p, s, BIG_NUMBER_MASK)
                : new Field(column, DataType.NUMBER, p, s, NUMBER_MASK);
    }
}
