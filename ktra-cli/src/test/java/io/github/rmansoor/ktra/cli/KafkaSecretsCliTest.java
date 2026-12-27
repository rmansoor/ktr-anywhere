// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Kafka passwords reach the run only through secret references, and never show in the output. */
class KafkaSecretsCliTest {

    private static final String PASSWORD = "s3cr3t'pa\"ss";

    private record Result(int code, String out, String err, Cli cli) {
        String all() {
            return out + err;
        }
    }

    private static Result run(String... args) {
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        ByteArrayOutputStream e = new ByteArrayOutputStream();
        Cli cli = new Cli(new PrintStream(o, true, StandardCharsets.UTF_8),
                new PrintStream(e, true, StandardCharsets.UTF_8));
        int code = cli.run(args);
        return new Result(code, o.toString(StandardCharsets.UTF_8), e.toString(StandardCharsets.UTF_8), cli);
    }

    /** The Kafka example, with a SASL_SSL login on both Kafka steps, as a user would set it in Spoon. */
    static Path securedKafkaExample(Path dir) throws IOException {
        Path examples = Path.of("../examples/kafka");
        String security = "<advancedConfig>"
                + "<option property=\"security.protocol\" value=\"SASL_SSL\"/>"
                + "<option property=\"sasl.mechanism\" value=\"PLAIN\"/>"
                + "<option property=\"sasl.jaas.config\" value=\"org.apache.kafka.common.security.plain.PlainLoginModule"
                + " required username=&quot;ktra&quot; password=&quot;${KAFKA_PASSWORD}&quot;;\"/>"
                + "<option property=\"ssl.truststore.location\" value=\"/certs/truststore.p12\"/>"
                + "<option property=\"ssl.truststore.type\" value=\"PKCS12\"/>"
                + "<option property=\"ssl.truststore.password\" value=\"${TRUSTSTORE_PASSWORD}\"/>"
                + "</advancedConfig>";
        String ktr = Files.readString(examples.resolve("kafka.ktr"))
                .replace("<connectionType>DIRECT</connectionType>", "<connectionType>DIRECT</connectionType>" + security);
        Files.writeString(dir.resolve("kafka.ktr"), ktr);
        Files.copy(examples.resolve("kafka_sub.ktr"), dir.resolve("kafka_sub.ktr"));
        return dir.resolve("kafka.ktr");
    }

    private static Path secretFile(Path dir, String name, String value) throws IOException {
        Path f = dir.resolve(name);
        Files.writeString(f, value);
        return f;
    }

    @Test
    void theSqlShowsPlaceholdersAndNeverAPasswordGivenAsAParameter(@TempDir Path dir) throws IOException {
        Path ktr = securedKafkaExample(dir);
        Result r = run("sql", ktr.toString(), "--dialect", "flink", "--mode", "streaming", "-P", "BOOTSTRAP=b:9093",
                "-P", "OUTPUT_DIR=/o", "-P", "KAFKA_PASSWORD=" + PASSWORD);
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().contains("'properties.security.protocol' = 'SASL_SSL'"), r.out());
        assertTrue(r.out().contains("org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain."
                + "PlainLoginModule required username=\"ktra\" password=\"{{ktra-secret-jaas:KAFKA_PASSWORD}}\";"),
                r.out());
        assertTrue(r.out().contains("'properties.ssl.truststore.password' = '{{ktra-secret:TRUSTSTORE_PASSWORD}}'"),
                r.out());
        assertFalse(r.all().contains("s3cr3t"), "a parameter is never used as a password");
        assertTrue(r.err().contains("KAFKA_PASSWORD is a password"), r.err());
    }

    @Test
    void aRunWithoutTheSecretReferencesStopsBeforeConnecting(@TempDir Path dir) throws IOException {
        Path ktr = securedKafkaExample(dir);
        Result r = run("run", ktr.toString(), "--target", "flink", "--gateway", "http://127.0.0.1:1", "--mode",
                "streaming", "-P", "BOOTSTRAP=b:9093", "-P", "OUTPUT_DIR=/o", "--secret",
                "KAFKA_PASSWORD=env:KTRA_TEST_NOT_SET");
        assertEquals(2, r.code(), r.all());
        assertTrue(r.err().contains("[TRUSTSTORE_PASSWORD]") && r.err().contains("--secret NAME=env:VAR"), r.err());
        assertFalse(r.err().contains("Cannot connect"), r.err());
    }

    @Test
    void theSecretValuesAreReadAndMaskedInEverythingThatIsPrinted(@TempDir Path dir) throws IOException {
        Path ktr = securedKafkaExample(dir);
        Path kafka = secretFile(dir, "kafka-password", PASSWORD);
        Path trust = secretFile(dir, "truststore-password", "changeit-trust");
        Result r = run("run", ktr.toString(), "--target", "flink", "--gateway", "http://127.0.0.1:1", "--mode",
                "streaming", "-P", "BOOTSTRAP=b:9093", "-P", "OUTPUT_DIR=/o",
                "--secret", "KAFKA_PASSWORD=file:" + kafka, "--secret", "TRUSTSTORE_PASSWORD=file:" + trust);
        assertEquals(1, r.code(), r.all());
        assertTrue(r.err().contains("Cannot connect to http://127.0.0.1:1"), "the secrets were found: " + r.err());
        assertFalse(r.all().contains("s3cr3t") || r.all().contains("changeit-trust"), r.all());
        // What the gateway could echo back: the value, and the value as it is escaped in the statement.
        assertEquals("a ***** b ***** c *****", r.cli().redact("a s3cr3t'pa\"ss b s3cr3t''pa\\\"ss c changeit-trust"));
    }

    @Test
    void aMissingSecretFileIsReportedWithoutTheReferenceValue(@TempDir Path dir) throws IOException {
        Path ktr = securedKafkaExample(dir);
        Result r = run("run", ktr.toString(), "--target", "flink", "--gateway", "http://127.0.0.1:1", "--mode",
                "streaming", "-P", "BOOTSTRAP=b:9093", "-P", "OUTPUT_DIR=/o",
                "--secret", "KAFKA_PASSWORD=file:" + dir.resolve("missing"), "--secret",
                "TRUSTSTORE_PASSWORD=env:KTRA_TEST_NOT_SET");
        assertEquals(1, r.code(), r.all());
        assertTrue(r.err().contains("The secret KAFKA_PASSWORD"), r.err());
    }

    @Test
    void aPasswordGivenInsteadOfAReferenceIsRefusedAndNotRepeated() {
        Result r = run("run", "../examples/kafka/kafka.ktr", "--secret", "KAFKA_PASSWORD=hunter2hunter2");
        assertEquals(2, r.code());
        assertTrue(r.err().contains("env:") && !r.err().contains("hunter2"), r.err());
    }

    @Test
    void aTargetKeepsSecretReferencesAndTheKafkaDelivery(@TempDir Path dir) throws IOException {
        Path ktr = securedKafkaExample(dir);
        Path targets = dir.resolve("targets.json");
        Path kafka = secretFile(dir, "kafka-password", PASSWORD);
        Result add = run("target", "add", "secure", "--kind", "flink", "--gateway", "http://127.0.0.1:1", "--mode",
                "streaming", "--kafka-delivery", "exactly-once", "--secret", "KAFKA_PASSWORD=file:" + kafka,
                "--secret", "TRUSTSTORE_PASSWORD=file:" + kafka, "--targets", targets.toString());
        assertEquals(0, add.code(), add.err());
        Result show = run("target", "show", "secure", "--targets", targets.toString());
        assertTrue(show.out().contains("--secret KAFKA_PASSWORD=file:" + kafka), show.out());
        assertTrue(show.out().contains("--kafka-delivery exactly-once"), show.out());
        assertFalse(Files.readString(targets).contains("s3cr3t"), "only the reference is saved");

        Result r = run("run", ktr.toString(), "--target-name", "secure", "--targets", targets.toString(),
                "-P", "BOOTSTRAP=b:9093", "-P", "OUTPUT_DIR=/o");
        assertTrue(r.err().contains("Cannot connect"), "the target's secrets are used: " + r.err());

        Result bad = run("target", "add", "bad", "--kind", "flink", "--gateway", "http://127.0.0.1:1",
                "--kafka-delivery", "twice", "--targets", targets.toString());
        assertEquals(1, bad.code());
        assertTrue(bad.err().contains("at-least-once or exactly-once"), bad.err());
    }

    @Test
    void exactlyOnceSetsTheTransactionOptionsAndNeedsStreaming(@TempDir Path dir) throws IOException {
        Path ktr = securedKafkaExample(dir);
        Result r = run("sql", ktr.toString(), "--dialect", "flink", "--mode", "streaming", "-P", "BOOTSTRAP=b:9093",
                "-P", "OUTPUT_DIR=/o", "--kafka-delivery", "exactly-once");
        assertEquals(0, r.code(), r.err());
        assertTrue(r.out().contains("'sink.delivery-guarantee' = 'exactly-once'"), r.out());
        assertTrue(r.out().contains("'sink.transactional-id-prefix' = 'ktra-kafka_upper-Kafka_Producer'"), r.out());
        assertTrue(r.out().contains("'properties.transaction.timeout.ms' = '900000'"), r.out());

        Result prefix = run("sql", ktr.toString(), "--dialect", "flink", "--mode", "streaming", "-P",
                "BOOTSTRAP=b:9093", "-P", "OUTPUT_DIR=/o", "--kafka-delivery", "exactly-once",
                "--kafka-transactional-id-prefix", "orders-prod");
        assertTrue(prefix.out().contains("'sink.transactional-id-prefix' = 'orders-prod-"), prefix.out());
    }
}
