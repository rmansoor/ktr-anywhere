// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pentaho.di.core.Const;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Reads the targets file that {@code ktra target add} writes. The plugin never writes it itself: saving goes through
 * the ktra command line, so that a target is checked in one place.
 */
final class Targets {

    enum Kind { DATABRICKS, FLINK }

    record Target(String name, Kind kind, Map<String, String> options) {
        Target {
            options = Collections.unmodifiableMap(new LinkedHashMap<>(options));
        }

        String label() {
            return kind == Kind.FLINK ? "Flink" : "Databricks";
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private Targets() {
    }

    /** {@code $KTRA_TARGETS}, else {@code ktra-targets.json} in the Kettle directory. */
    static Path file() {
        String fromEnv = System.getenv("KTRA_TARGETS");
        if (fromEnv != null && !fromEnv.isBlank()) {
            return Path.of(fromEnv);
        }
        String fromProperty = System.getProperty("KTRA_TARGETS");
        if (fromProperty != null && !fromProperty.isBlank()) {
            return Path.of(fromProperty);
        }
        return Path.of(Const.getKettleDirectory(), "ktra-targets.json");
    }

    static Map<String, Target> load(Path file) throws IOException {
        Map<String, Target> out = new TreeMap<>();
        if (!Files.exists(file)) {
            return out;
        }
        JsonNode root = JSON.readTree(Files.readString(file, StandardCharsets.UTF_8));
        if (root.path("version").asInt(-1) != 1) {
            throw new IOException("Unsupported targets file version in " + file);
        }
        Iterator<Map.Entry<String, JsonNode>> it = root.path("targets").fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            Kind kind = Kind.valueOf(e.getValue().path("kind").asText("").toUpperCase(Locale.ROOT));
            Map<String, String> options = new LinkedHashMap<>();
            e.getValue().path("options").fields().forEachRemaining(o -> options.put(o.getKey(), o.getValue().asText()));
            out.put(e.getKey(), new Target(e.getKey(), kind, options));
        }
        return out;
    }
}
