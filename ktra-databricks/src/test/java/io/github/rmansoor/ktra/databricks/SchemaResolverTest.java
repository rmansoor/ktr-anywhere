// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

import io.github.rmansoor.ktra.secret.Secret;
import io.github.rmansoor.ktra.compiler.SchemaSidecar;
import io.github.rmansoor.ktra.compiler.TableInputRef;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchemaResolverTest {

    private static final List<List<String>> DESCRIBED = List.of(
            List.of("order_id", "bigint", ""), List.of("customer", "string", ""),
            List.of("price", "decimal(18,2)", ""), List.of("order_date", "date", ""),
            List.of("ok", "boolean", ""));

    private static TableInputRef ref(String sql) {
        return new TableInputRef("Read", sql, sql, "databricks", "DATABRICKS", "dbc-1.cloud.databricks.com");
    }

    private static SchemaResolver resolver(FakeWorkspace ws) {
        return new SchemaResolver(new StatementClient(ws.uri(), () -> Secret.of("t"), "wh"));
    }

    @Test
    void describeMapsSparkTypesToKettleTypes() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ws.resultRows = DESCRIBED;
            List<SchemaSidecar.Column> cols = resolver(ws).describe("SELECT * FROM t");
            assertEquals(List.of("Integer", "String", "BigNumber", "Date", "Boolean"),
                    cols.stream().map(SchemaSidecar.Column::type).toList());
            assertEquals("decimal(18,2)", cols.get(2).source());
            assertTrue(ws.calls.stream().anyMatch(c -> c.body().contains("DESCRIBE QUERY SELECT * FROM t")));
        }
    }

    @Test
    void anUnsupportedTypeNamesTheColumnAndSuggestsACast() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SchemaResolver.kettleType("tags", "array<string>"));
        assertTrue(e.getMessage().contains("'tags'") && e.getMessage().contains("CAST(tags AS STRING)"),
                e.getMessage());
        assertEquals("Number", SchemaResolver.kettleType("x", "FLOAT"));
        assertEquals("Date", SchemaResolver.kettleType("x", "timestamp_ntz"));
        // DECIMAL as Kettle reads it: Integer with no scale up to 18 digits, Number up to 15, BigNumber above.
        assertEquals("Integer", SchemaResolver.kettleType("x", "decimal(10,0)"));
        assertEquals("Number", SchemaResolver.kettleType("x", "decimal(10,2)"));
        assertEquals("BigNumber", SchemaResolver.kettleType("x", "decimal(38,2)"));
    }

    @Test
    void captureStoresTheHashOfTheQueryAsWritten() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ws.resultRows = DESCRIBED;
            TableInputRef r = new TableInputRef("Read", "SELECT * FROM ${S}.t", "SELECT * FROM prod.t", "c",
                    "DATABRICKS", "");
            SchemaSidecar.Entry e = resolver(ws).capture(r);
            assertEquals(SchemaSidecar.hash("SELECT * FROM ${S}.t"), e.sqlHash());
            assertEquals(SchemaSidecar.DESCRIBED, e.origin());
            assertTrue(ws.calls.stream().anyMatch(c -> c.body().contains("DESCRIBE QUERY SELECT * FROM prod.t")));
        }
    }

    @Test
    void driftReportsChangedMissingAndNewColumns() throws Exception {
        try (FakeWorkspace ws = new FakeWorkspace()) {
            ws.resultRows = DESCRIBED;
            TableInputRef r = ref("SELECT * FROM t");
            SchemaResolver resolver = resolver(ws);
            SchemaSidecar saved = SchemaSidecar.empty().with("Read", resolver.capture(r));
            assertEquals(List.of(), resolver.drift(List.of(r), saved));

            ws.resultRows = List.of(List.of("order_id", "string", ""), List.of("customer", "string", ""),
                    List.of("price", "decimal(18,2)", ""), List.of("order_date", "date", ""),
                    List.of("extra", "int", ""));
            List<String> drift = resolver.drift(List.of(r), saved);
            assertTrue(drift.contains("[Read] order_id: bigint -> string (Integer -> String)"), drift.toString());
            assertTrue(drift.contains("[Read] column 'ok' is gone"), drift.toString());
            assertTrue(drift.contains("[Read] new column 'extra' (int)"), drift.toString());

            assertTrue(resolver.drift(List.of(r), SchemaSidecar.empty()).get(0).contains("no saved schema"));
        }
    }

    @Test
    void aConnectionToAnotherHostIsReported() {
        URI workspace = URI.create("https://dbc-1.cloud.databricks.com");
        assertNull(SchemaResolver.hostMismatch(List.of(ref("x")), workspace));
        TableInputRef other = new TableInputRef("Read", "x", "x", "dev", "DATABRICKS", "https://dbc-2.cloud.databricks.com:443/");
        String msg = SchemaResolver.hostMismatch(List.of(other), workspace);
        assertNotNull(msg);
        assertTrue(msg.contains("dbc-2.cloud.databricks.com") && msg.contains("dbc-1.cloud.databricks.com"), msg);
        assertNull(SchemaResolver.hostMismatch(List.of(new TableInputRef("Read", "x", "x", "c", "DATABRICKS", "")),
                workspace));
    }

    @Test
    void aServerVariableWithNoValueIsNamed() {
        String msg = SchemaResolver.hostMismatch(List.of(new TableInputRef("Read", "x", "x", "c", "DATABRICKS",
                "${DBX_HOST}")), URI.create("https://dbc-1.cloud.databricks.com"));
        assertTrue(msg != null && msg.contains("${DBX_HOST}") && msg.contains("-P"), msg);
    }

    @Test
    void theSidecarSurvivesAFileRoundTrip(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        SchemaSidecar s = SchemaSidecar.empty().with("Read", new SchemaSidecar.Entry(SchemaSidecar.hash(" SELECT 1 \r\n"),
                SchemaSidecar.DECLARED, List.of(new SchemaSidecar.Column("a", "Integer", "bigint"))));
        java.nio.file.Path f = dir.resolve("x.ktra.json");
        s.save(f);
        assertEquals(s, SchemaSidecar.load(f));
        assertEquals(SchemaSidecar.hash("SELECT 1"), SchemaSidecar.hash("  SELECT 1\r\n"));
        assertEquals(dir.resolve("orders.ktra.json"), SchemaSidecar.pathFor(dir.resolve("orders.ktr")));
    }
}
