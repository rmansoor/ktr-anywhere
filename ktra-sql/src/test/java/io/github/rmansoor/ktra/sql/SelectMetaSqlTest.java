// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import org.junit.jupiter.api.Test;

import java.text.DecimalFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SelectMetaSqlTest {

    /** The extended pattern formats as the mask with setMaximumFractionDigits(50), which Kettle does. */
    @Test
    void theExtendedPatternFormatsAsKettlesFiftyDecimals() {
        for (String mask : new String[] {"#,##0.00", "#,##0", "0.0#", " 000.00;-000.00"}) {
            String extended = SelectMetaSql.upToDecimals(mask, SelectMetaSql.TEXT_STORAGE_DECIMALS);
            for (double v : new double[] {1234.5678, -2.5, 0.125, 0, 1e-7, 12345678.9}) {
                DecimalFormat kettle = new DecimalFormat(mask);
                kettle.setMaximumFractionDigits(SelectMetaSql.TEXT_STORAGE_DECIMALS);
                assertEquals(kettle.format(v), new DecimalFormat(extended).format(v), mask + " " + v);
            }
        }
    }

    @Test
    void masksWithQuotesOrPercentAreRefused() {
        assertThrows(io.github.rmansoor.ktra.ir.PlanException.class, () -> SelectMetaSql.upToDecimals("0.0%", 50));
        assertThrows(io.github.rmansoor.ktra.ir.PlanException.class, () -> SelectMetaSql.upToDecimals("'x'0", 50));
        assertThrows(io.github.rmansoor.ktra.ir.PlanException.class, () -> SelectMetaSql.upToDecimals("00000.", 50));
        assertThrows(io.github.rmansoor.ktra.ir.PlanException.class, () -> SelectMetaSql.upToDecimals("#", 50));
    }
}
