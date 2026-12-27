// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Each case is what PDI 10.1 gave for a Databricks query through JDBC (TransMeta.getStepFields of Table Input). */
class KettleJdbcTypesTest {

    private static void is(String source, DataType type, Integer length, Integer precision, String mask) {
        assertEquals(new Field("c", type, length, precision, mask), KettleJdbcTypes.field("c", source), source);
    }

    @Test
    void databricksTypesBecomeTheFieldsKettleMakes() {
        String i = KettleJdbcTypes.INTEGER_MASK;
        String n = KettleJdbcTypes.NUMBER_MASK;
        String b = KettleJdbcTypes.BIG_NUMBER_MASK;
        is("bigint", DataType.INTEGER, 15, 0, i);
        is("int", DataType.INTEGER, 9, 0, i);
        is("smallint", DataType.INTEGER, 4, 0, i);
        is("tinyint", DataType.INTEGER, 2, 0, i);
        is("string", DataType.STRING, 255, null, null);
        is("varchar(10)", DataType.STRING, 255, null, null);
        is("char(5)", DataType.STRING, 255, null, null);
        is("double", DataType.NUMBER, 15, null, n);
        is("float", DataType.NUMBER, 7, null, n);
        is("decimal(10,3)", DataType.NUMBER, 10, 3, n);
        is("decimal(15,2)", DataType.NUMBER, 15, 2, n);
        is("decimal(16,2)", DataType.BIGNUMBER, 16, 2, b);
        is("decimal(38,10)", DataType.BIGNUMBER, 38, 10, b);
        is("decimal(1,0)", DataType.INTEGER, 1, 0, i);
        is("decimal(18,0)", DataType.INTEGER, 18, 0, i);
        is("decimal(19,0)", DataType.BIGNUMBER, 19, 0, b);
        is("decimal(20,0)", DataType.BIGNUMBER, 20, 0, b);
        is("DECIMAL(12, 3)", DataType.NUMBER, 12, 3, n);
        is("date", DataType.DATE, null, null, null);
        is("timestamp", DataType.DATE, 9, null, null);
        is("boolean", DataType.BOOLEAN, null, null, null);
    }

    @Test
    void otherTypesAreRefusedWithACastToSuggest() {
        assertThrows(IllegalArgumentException.class, () -> KettleJdbcTypes.field("tags", "array<string>"));
    }
}
