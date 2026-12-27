// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.secret;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A credential. {@code toString} never shows the value, so a log line or an exception message cannot leak it.
 */
public final class Secret {

    private final String value;

    private Secret(String value) {
        this.value = value;
    }

    public static Secret of(String value) {
        return new Secret(value);
    }

    public String value() {
        return value;
    }

    @Override
    public String toString() {
        return "*********(redacted)";
    }

    /**
     * A reference to where a credential is stored: {@code env:NAME} or {@code file:/path}. The value is read each time,
     * so a rotated credential is picked up without a restart.
     */
    public record Ref(String reference) {

        public Ref {
            if (reference == null || !(reference.startsWith("env:") || reference.startsWith("file:"))) {
                // The text is not repeated: a mistaken reference could be the credential itself.
                throw new IllegalArgumentException("A secret reference must start with 'env:' or 'file:'");
            }
        }

        public Secret resolve() throws IOException {
            if (reference.startsWith("env:")) {
                String name = reference.substring(4);
                String v = System.getenv(name);
                if (v == null || v.isBlank()) {
                    throw new IOException("The environment variable " + name + " is not set");
                }
                return Secret.of(v.trim());
            }
            Path p = Path.of(reference.substring(5));
            String v = Files.readString(p, StandardCharsets.UTF_8).trim();
            if (v.isEmpty()) {
                throw new IOException("The secret file " + p + " is empty");
            }
            return Secret.of(v);
        }

        @Override
        public String toString() {
            return reference;
        }
    }
}
