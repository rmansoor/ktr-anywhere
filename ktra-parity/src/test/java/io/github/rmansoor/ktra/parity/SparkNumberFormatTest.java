// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.parity;

import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * ktra writes Kettle's number patterns on Spark with format_number. That is only right while format_number gives what
 * java.text.DecimalFormat gives, which Kettle uses: half-even rounding of the exact binary value (2.675 is 2.67),
 * negative subpatterns, a minus on a value that rounds to zero. This test fails if a Spark version changes that.
 */
class SparkNumberFormatTest {

    private static final String[] PATTERNS = {" 00000.00;-00000.00", "0.000", "#,##0", "#.0", "####0.0#########",
        " 00000;-00000", " 0000000000;-0000000000", "#,##0.0#", "00000."};

    private static SparkSession spark;

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master("local[1]").appName("ktra-number-format")
                .config("spark.ui.enabled", "false").getOrCreate();
    }

    @AfterAll
    static void stop() {
        spark.stop();
    }

    private static String spark(String sqlValue, String pattern) {
        return spark.sql("SELECT format_number(" + sqlValue + ", '" + pattern + "')").collectAsList().get(0)
                .getString(0);
    }

    @Test
    void formatNumberGivesWhatDecimalFormatGives() {
        List<String> mismatches = new ArrayList<>();
        double[] doubles = {2.675, 0.125, 0.375, -0.0005, 1.005, 15.5, -7.25, 1234567.891, 0.285, 1.115, 2.5, 0.0,
            1e-7, 123456789012.5, 999.995};
        long[] longs = {42, -7, 100000, 0, 9007199254740993L, -9007199254740993L, 1234567};
        String[] decimals = {"2.675", "0.125", "-0.0005", "123456789012345678.123456789012345678", "1e-20"};
        for (String p : PATTERNS) {
            DecimalFormat df = new DecimalFormat(p);
            for (double v : doubles) {
                check(mismatches, p, df.format(v), spark("CAST(" + v + "D AS DOUBLE)", p), Double.toString(v));
            }
            for (long v : longs) {
                check(mismatches, p, df.format(v), spark("CAST(" + v + " AS BIGINT)", p), Long.toString(v));
            }
            for (String v : decimals) {
                check(mismatches, p, df.format(new BigDecimal(v)), spark("CAST('" + v + "' AS DECIMAL(38,18))", p), v);
            }
        }
        assertEquals(List.of(), mismatches);
    }

    private static void check(List<String> mismatches, String pattern, String want, String got, String value) {
        if (!want.equals(got)) {
            mismatches.add(value + " with [" + pattern + "]: DecimalFormat '" + want + "', Spark '" + got + "'");
        }
    }
}
