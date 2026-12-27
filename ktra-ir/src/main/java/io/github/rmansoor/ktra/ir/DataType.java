// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import java.util.Locale;

/** Logical value types of the plan. They follow the Kettle value types that the first release supports. */
public enum DataType {
    STRING,
    /** 64-bit signed integer. */
    INTEGER,
    /** 64-bit floating point. */
    NUMBER,
    /** Arbitrary precision decimal. */
    BIGNUMBER,
    BOOLEAN,
    /** Date and time (a timestamp). */
    DATE;

    public boolean isNumeric() {
        return this == INTEGER || this == NUMBER || this == BIGNUMBER;
    }

    /** The Kettle value type name, as written in a .ktr file. */
    public String kettleName() {
        return switch (this) {
            case STRING -> "String";
            case INTEGER -> "Integer";
            case NUMBER -> "Number";
            case BIGNUMBER -> "BigNumber";
            case BOOLEAN -> "Boolean";
            case DATE -> "Date";
        };
    }

    /**
     * Maps a Kettle value type name (as written in a .ktr file) to a plan type.
     *
     * @throws IllegalArgumentException for a type that the plan does not support
     */
    public static DataType fromKettle(String kettleName) {
        if (kettleName == null) {
            throw new IllegalArgumentException("Missing value type");
        }
        return switch (kettleName.trim().toLowerCase(Locale.ROOT)) {
            case "string" -> STRING;
            case "integer" -> INTEGER;
            case "number" -> NUMBER;
            case "bignumber" -> BIGNUMBER;
            case "boolean" -> BOOLEAN;
            case "date", "timestamp" -> DATE;
            default -> throw new IllegalArgumentException("Unsupported value type: " + kettleName);
        };
    }
}
