// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink.functions;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class FormatNumberTest {

    private final FormatNumber f = new FormatNumber();

    @Test
    void doublesAreRoundedOnTheirBinaryValueAsKettleDoes() {
        assertEquals("2.67", f.eval(2.675, "0.00"), "2.675 is a little below 2.675 in binary");
        assertEquals("1.11", f.eval(1.115, "0.00"));
        assertEquals("0.12", f.eval(0.125, "0.00"), "an exact tie rounds to even");
        assertEquals(" 00015.50", f.eval(15.5, " 00000.00;-00000.00"));
        assertEquals("-0.000", f.eval(-0.0005, "0.000"));
        assertEquals("12%", f.eval(0.12, "0%"), "patterns the SQL subset refuses work too");
        assertEquals("1.2E3", f.eval(1234.0, "0.0E0"));
    }

    @Test
    void integersAndBigNumbersAreExact() {
        assertEquals("9,007,199,254,740,993", f.eval(9007199254740993L, "#,##0"));
        assertEquals(" 00042", f.eval(42L, " 00000;-00000"));
        assertEquals("2.68", f.eval("2.675", "0.00"), "a big number is its decimal value");
        assertEquals("12,345,678,901,234,567.12", f.eval("12345678901234567.125", "#,##0.00"));
    }

    @Test
    void nullStaysNull() {
        assertNull(f.eval((Double) null, "0.00"));
        assertNull(f.eval((Long) null, "0"));
        assertNull(f.eval((String) null, "0"));
    }
}
