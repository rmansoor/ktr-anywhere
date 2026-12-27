// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SecretMarkersTest {

    @Test
    void namesAreFoundAndValuesAreEscapedForWhereTheyStand() {
        String sql = "WITH ('a' = '" + SecretMarkers.plain("TRUST") + "', 'j' = 'M required username=\"u\" password=\""
                + SecretMarkers.jaas("PW") + "\";')";
        assertEquals(List.of("PW", "TRUST"), SecretMarkers.names(sql));
        String bound = SecretMarkers.bind(sql, Map.of("TRUST", "it's", "PW", "a\"b\\c'd")::get);
        assertEquals("WITH ('a' = 'it''s', 'j' = 'M required username=\"u\" password=\"a\\\"b\\\\c''d\";')", bound);
        assertFalse(bound.contains("ktra-secret"));
    }

    @Test
    void aMissingValueNamesTheSecretOnly() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SecretMarkers.bind(SecretMarkers.plain("X"), n -> null));
        assertTrue(e.getMessage().contains("secret X"), e.getMessage());
    }

    @Test
    void aValueWithReplacementCharactersIsTakenLiterally() {
        assertEquals("$1\\x", SecretMarkers.bind(SecretMarkers.plain("X"), n -> "$1\\x"));
    }
}
