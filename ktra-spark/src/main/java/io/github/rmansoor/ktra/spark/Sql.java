package io.github.rmansoor.ktra.spark;

import io.github.rmansoor.ktra.ir.DataType;

/** Quoting and type names for Spark SQL. */
final class Sql {

    private Sql() {
    }

    /** Quotes an identifier with backticks. */
    static String q(String name) {
        return "`" + name.replace("`", "``") + "`";
    }

    /** A string literal. Backslash escapes are used because Spark reads two adjacent literals as one string. */
    static String str(String s) {
        StringBuilder sb = new StringBuilder("'");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '\'' -> sb.append("\\'");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\0' -> sb.append("\\0");
                default -> sb.append(c);
            }
        }
        return sb.append('\'').toString();
    }

    static String type(DataType t) {
        return switch (t) {
            case STRING -> "STRING";
            case INTEGER -> "BIGINT";
            case NUMBER -> "DOUBLE";
            case BIGNUMBER -> "DECIMAL(38,18)";
            case BOOLEAN -> "BOOLEAN";
            case DATE -> "TIMESTAMP";
        };
    }
}
