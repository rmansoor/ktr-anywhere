// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The schemas of the Table Input steps of one transformation, kept in a file next to it
 * ({@code NAME.ktra.json} for {@code NAME.ktr}). Kettle finds these columns when it runs the query, but a plan needs
 * them before. The file records the hash of each query as written in the transformation, so a changed query is noticed
 * without a connection.
 */
/*
 * The file also holds the windows of streaming Group By steps ({@code windows}: step name to window, see
 * {@link WindowSpec}), because Kettle has no window setting and a run from Spoon needs it next to the file.
 */
@com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
public record SchemaSidecar(int version, Map<String, Entry> steps, Map<String, String> windows) {

    public static final int CURRENT_VERSION = 1;

    /** Where a schema came from: read from the warehouse, or written by hand. */
    public static final String DESCRIBED = "described";
    public static final String DECLARED = "declared";

    public record Column(String name, String type, String source) {
    }

    public record Entry(String sqlHash, String origin, List<Column> fields) {
        public Entry {
            fields = List.copyOf(fields);
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    public SchemaSidecar {
        steps = steps == null ? Map.of() : Map.copyOf(steps);
        windows = windows == null ? Map.of() : Map.copyOf(windows);
    }

    public SchemaSidecar(int version, Map<String, Entry> steps) {
        this(version, steps, null);
    }

    public static SchemaSidecar empty() {
        return new SchemaSidecar(CURRENT_VERSION, Map.of());
    }

    public static Path pathFor(Path ktr) {
        String name = ktr.getFileName().toString();
        String base = name.endsWith(".ktr") ? name.substring(0, name.length() - 4) : name;
        return ktr.resolveSibling(base + ".ktra.json");
    }

    /** The sidecar of a transformation, or an empty one when there is no file. */
    public static SchemaSidecar load(Path file) throws IOException {
        if (!Files.exists(file)) {
            return empty();
        }
        SchemaSidecar s = JSON.readValue(Files.readString(file, StandardCharsets.UTF_8), SchemaSidecar.class);
        if (s.version() != CURRENT_VERSION) {
            throw new IOException("Unsupported schema file version " + s.version() + " in " + file);
        }
        return s;
    }

    public void save(Path file) throws IOException {
        Files.writeString(file, JSON.writeValueAsString(new SchemaSidecar(version, new TreeMap<>(steps),
                new TreeMap<>(windows))) + "\n", StandardCharsets.UTF_8);
    }

    public SchemaSidecar with(String step, Entry entry) {
        Map<String, Entry> copy = new TreeMap<>(steps);
        copy.put(step, entry);
        return new SchemaSidecar(version, copy, windows);
    }

    /** Hash of a query as written. Line ends and the space around the text do not count. */
    public static String hash(String sql) {
        try {
            String normalized = sql.replace("\r\n", "\n").strip();
            byte[] d = MessageDigest.getInstance("SHA-256").digest(normalized.getBytes(StandardCharsets.UTF_8));
            return "sha256:" + HexFormat.of().formatHex(d);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
