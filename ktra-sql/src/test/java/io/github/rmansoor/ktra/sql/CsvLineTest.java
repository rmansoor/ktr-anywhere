// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The raw field text each regex finds. The lines are the ones Kettle 10.1's CSV Input was run on with Pan. */
class CsvLineTest {

    private static List<String> fields(String line, String delimiter, String enclosure, int count) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Matcher m = Pattern.compile(CsvLine.regex(delimiter, enclosure, i)).matcher(line);
            out.add(m.find() ? m.group(1) : null);
        }
        return out;
    }

    @Test
    void fieldsAreFoundAsKettleSplitsThem() {
        assertEquals(List.of("1", "plain", "3"), fields("1,plain,3", ",", "\"", 3));
        assertEquals(List.of("2", "\"comma, inside\"", "4"), fields("2,\"comma, inside\",4", ",", "\"", 3));
        assertEquals(List.of("3", "\"say \"\"hi\"\"\"", "5"), fields("3,\"say \"\"hi\"\"\",5", ",", "\"", 3));
        assertEquals(Arrays.asList("4", "short", null), fields("4,short", ",", "\"", 3));
        assertEquals(Arrays.asList("5", null, null), fields("5", ",", "\"", 3));
        assertEquals(List.of("6", "long", "7"), fields("6,long,7,extra,more", ",", "\"", 3));
        assertEquals(List.of("7", "", ""), fields("7,,", ",", "\"", 3));
        assertEquals(List.of("9", "\"a\"b", "1"), fields("9,\"a\"b,1", ",", "\"", 3));
        assertEquals(List.of("2", "ab\"c", "d\"e"), fields("2,ab\"c,d\"e,2", ",", "\"", 3));
        assertEquals(List.of("3", " \"q\"", "3"), fields("3, \"q\",3", ",", "\"", 3));
        assertEquals(List.of("4", "\"a\"b\"c", "d\""), fields("4,\"a\"b\"c,d\",4", ",", "\"", 3));
    }

    @Test
    void separatorsAndEnclosuresAreTakenLiterally() {
        assertEquals(List.of("a", "b.c", "d"), fields("a||b.c||d", "||", "\"", 3));
        assertEquals(List.of("x", "'p|q'", "y"), fields("x|'p|q'|y", "|", "'", 3));
        assertEquals(List.of("\"a", "b\""), fields("\"a,b\"", ",", null, 2));
    }

    @Test
    void aShortLineWithManyFieldsDoesNotBacktrackForLong() {
        String line = "\"a\",".repeat(200);
        long start = System.nanoTime();
        Matcher m = Pattern.compile(CsvLine.regex(",", "\"", 299)).matcher(line);
        assertEquals(false, m.find());
        assertEquals(true, System.nanoTime() - start < 2_000_000_000L, "took too long");
    }
}
