// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import io.github.rmansoor.ktra.ir.PlanException;
import org.junit.jupiter.api.Test;

import java.text.DecimalFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Kettle's own patterns, and the DecimalFormat subset written for Flink. Values seen in PDI 10.1 are noted. */
class ValueTextTest {

    @Test
    void lengthAndPrecisionBuildKettlesPatterns() {
        assertEquals(" 00000;-00000", ValueText.integerPattern(5));
        assertEquals(" 00042", new DecimalFormat(ValueText.integerPattern(5)).format(42), "PDI 10.1 writes ' 00042'");
        assertEquals(" 00000.00;-00000.00", ValueText.numberPattern(7, 2));
        assertEquals(" 00015.50", new DecimalFormat(ValueText.numberPattern(7, 2)).format(15.5));
        assertEquals(" 000.12", new DecimalFormat(ValueText.numberPattern(5, 2)).format(0.125), "half-even");
        assertEquals(" 00002.2", new DecimalFormat(ValueText.numberPattern(6, 1)).format(2.25));
        assertEquals(" 00000.00;-00000.00", ValueText.numberPattern(5, null), "no precision: two decimals");
        assertEquals(" 00000.;-00000.", ValueText.numberPattern(5, 0));
    }

    @Test
    void theFlinkSubsetReadsTheCommonPatterns() {
        DecimalPattern p = DecimalPattern.parse("#,##0.0#");
        assertEquals(new DecimalPattern("", "-", "", 1, 3, 1, 2, false), p);
        assertEquals(new DecimalPattern(" ", "-", "", 5, 0, 2, 2, false), DecimalPattern.parse(" 00000.00;-00000.00"));
        assertEquals(new DecimalPattern("", "-", "", 0, 0, 0, 0, false), DecimalPattern.parse("#"));
        assertTrue(DecimalPattern.parse("00000.").pointAlways());
        for (String unsupported : new String[] {"#%", "0.0E0", "'#'0", "\u00a4#", "0.#0", "0#", "#,", "a;b;c"}) {
            assertNull(DecimalPattern.parse(unsupported), unsupported);
        }
    }

    @Test
    void dateMasksAreLimitedToLettersThatMeanTheSameEverywhere() {
        assertEquals("yyyy-MM-dd HH:mm:ss.SSS", ValueText.checkDateMask("yyyy-MM-dd HH:mm:ss.SSS"));
        assertEquals("EEE, d MMM yyyy 'at' h a", ValueText.checkDateMask("EEE, d MMM yyyy 'at' h a"));
        assertTrue(assertThrows(PlanException.class, () -> ValueText.checkDateMask("yyyy-MM-dd'T'HH:mm:ss.S"))
                .getMessage().contains("Only SSS"));
        assertTrue(assertThrows(PlanException.class, () -> ValueText.checkDateMask("YYYY-ww"))
                .getMessage().contains("'Y'"));
    }
}
