// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rmansoor.ktra.databricks.StatementClient;
import io.github.rmansoor.ktra.flink.GatewayClient;
import io.github.rmansoor.ktra.secret.Secret;
import io.github.rmansoor.ktra.sql.LowerOptions;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Named run targets, kept in a JSON file. A target is a set of the options of {@code ktra run}, so that
 * {@code ktra run FILE --target-name NAME} and the Spoon plugin use the same settings. A target holds where a credential
 * is (env:NAME or file:/path), never the credential itself.
 *
 * <p>The file is {@code $KTRA_TARGETS}, or {@code ktra-targets.json} in the Kettle directory
 * ({@code $KETTLE_HOME/.kettle}, else {@code ~/.kettle}).
 */
public final class TargetStore {

    public static final int VERSION = 1;

    public enum Kind { DATABRICKS, FLINK }

    /** A stored target. {@code options} are run options without the leading dashes. */
    public record Target(String name, Kind kind, Map<String, String> options) {
        public Target {
            options = Map.copyOf(options);
        }
    }

    private static final Set<String> DATABRICKS_KEYS = Set.of("host", "warehouse", "token-ref", "client-id",
            "secret-ref", "timeout-minutes", "allow-host-mismatch", "allow-foreign-connections");
    private static final Set<String> FLINK_KEYS = Set.of("gateway", "gateway-token-ref", "allow-insecure-http",
            "parallelism", "mode", "monitor-interval", "rollover-interval", "checkpoint-interval", "timeout-minutes",
            "kafka-delivery", "kafka-transactional-id-prefix", "flink-functions", "flink-functions-jar");
    private static final Set<String> BOOLEAN_KEYS = Set.of("allow-host-mismatch", "allow-foreign-connections",
            "allow-insecure-http", "flink-functions");

    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private final Path file;

    public TargetStore(Path file) {
        this.file = file;
    }

    public Path file() {
        return file;
    }

    /** The file named by {@code explicitPath}, $KTRA_TARGETS, or the default in the Kettle directory. */
    public static Path resolve(String explicitPath, Map<String, String> env) {
        if (explicitPath != null && !explicitPath.isBlank()) {
            return Path.of(explicitPath);
        }
        String fromEnv = env.get("KTRA_TARGETS");
        if (fromEnv != null && !fromEnv.isBlank()) {
            return Path.of(fromEnv);
        }
        String kettleHome = env.get("KETTLE_HOME");
        Path base = kettleHome != null && !kettleHome.isBlank() ? Path.of(kettleHome)
                : Path.of(System.getProperty("user.home"));
        return base.resolve(".kettle").resolve("ktra-targets.json");
    }

    public Map<String, Target> load() throws IOException {
        Map<String, Target> out = new TreeMap<>();
        if (!Files.exists(file)) {
            return out;
        }
        JsonNode root = JSON.readTree(Files.readString(file, StandardCharsets.UTF_8));
        int version = root.path("version").asInt(-1);
        if (version != VERSION) {
            throw new IOException("Unsupported targets file version " + version + " in " + file);
        }
        Iterator<Map.Entry<String, JsonNode>> it = root.path("targets").fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            Kind kind = Kind.valueOf(e.getValue().path("kind").asText("").toUpperCase(java.util.Locale.ROOT));
            Map<String, String> options = new LinkedHashMap<>();
            e.getValue().path("options").fields().forEachRemaining(o -> options.put(o.getKey(), o.getValue().asText()));
            out.put(e.getKey(), new Target(e.getKey(), kind, options));
        }
        return out;
    }

    /** Checks a target and adds or replaces it. */
    public void put(Target target, boolean replace) throws IOException {
        validate(target);
        Map<String, Target> all = load();
        if (all.containsKey(target.name()) && !replace) {
            throw new IllegalArgumentException("A target named '" + target.name() + "' exists. Use --replace true");
        }
        all.put(target.name(), target);
        save(all);
    }

    /** Removes a target. Returns false when there was none with that name. */
    public boolean remove(String name) throws IOException {
        Map<String, Target> all = load();
        if (all.remove(name) == null) {
            return false;
        }
        save(all);
        return true;
    }

    private void save(Map<String, Target> all) throws IOException {
        ObjectNode root = JSON.createObjectNode();
        root.put("version", VERSION);
        ObjectNode targets = root.putObject("targets");
        for (Target t : all.values()) {
            ObjectNode node = targets.putObject(t.name());
            node.put("kind", t.kind().name().toLowerCase(java.util.Locale.ROOT));
            ObjectNode options = node.putObject("options");
            new TreeMap<>(t.options()).forEach(options::put);
        }
        Path parent = file.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        Path tmp = Files.createTempFile(parent, ".ktra-targets", ".tmp");
        try {
            restrict(tmp);
            Files.writeString(tmp, JSON.writeValueAsString(root) + "\n", StandardCharsets.UTF_8);
            try {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    /** Only the owner can read the file. It holds no credential, but it names where they are. */
    private static void restrict(Path p) {
        try {
            Files.setPosixFilePermissions(p, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException | IOException ignored) {
            // Not a POSIX file system. The file holds references only, so this is a nicety.
        }
    }

    /**
     * A name that is also a run configuration name in Spoon, and a file name in the Pentaho metastore. Characters
     * that are not valid in a file name are refused.
     */
    static void validateName(String name) {
        if (name == null || name.isBlank() || name.length() > 100 || !name.equals(name.strip())) {
            throw new IllegalArgumentException("A target name must be 1 to 100 characters, without leading or "
                    + "trailing spaces");
        }
        for (char c : name.toCharArray()) {
            if (c < 0x20 || "/\\:*?\"<>|".indexOf(c) >= 0) {
                throw new IllegalArgumentException("A target name cannot contain / \\ : * ? \" < > | or control "
                        + "characters");
            }
        }
    }

    static void validate(Target t) {
        validateName(t.name());
        Set<String> allowed = t.kind() == Kind.DATABRICKS ? DATABRICKS_KEYS : FLINK_KEYS;
        for (Map.Entry<String, String> e : t.options().entrySet()) {
            if (t.kind() == Kind.FLINK && e.getKey().startsWith(Cli.SECRET_PREFIX)) {
                String name = e.getKey().substring(Cli.SECRET_PREFIX.length());
                if (!name.matches("[A-Za-z0-9_.\\-]+")) {
                    throw new IllegalArgumentException("The secret name '" + name + "' may only have letters, digits, "
                            + "'.', '_' and '-'");
                }
                new Secret.Ref(e.getValue());
                continue;
            }
            if (!allowed.contains(e.getKey())) {
                throw new IllegalArgumentException("The option --" + e.getKey() + " is not a " + t.kind()
                        .name().toLowerCase(java.util.Locale.ROOT) + " target option. Allowed: "
                        + allowedList(allowed));
            }
            if (BOOLEAN_KEYS.contains(e.getKey()) && !List.of("true", "false").contains(e.getValue())) {
                throw new IllegalArgumentException("--" + e.getKey() + " must be true or false");
            }
        }
        if (t.kind() == Kind.DATABRICKS) {
            String host = required(t, "host");
            new StatementClient(URI.create(host), () -> null, required(t, "warehouse"));
            ref(t, "token-ref");
            ref(t, "secret-ref");
            if (t.options().containsKey("secret-ref") && !t.options().containsKey("client-id")) {
                throw new IllegalArgumentException("--secret-ref needs --client-id");
            }
        } else {
            new GatewayClient(URI.create(required(t, "gateway")), null,
                    "true".equals(t.options().get("allow-insecure-http")));
            ref(t, "gateway-token-ref");
            positive(t, "parallelism");
            String mode = t.options().getOrDefault("mode", "batch");
            if (!mode.equals("batch") && !mode.equals("streaming")) {
                throw new IllegalArgumentException("--mode must be batch or streaming");
            }
            new LowerOptions(null, t.options().get("monitor-interval"), t.options().get("rollover-interval"));
            LowerOptions.KafkaDelivery.parse(t.options().get("kafka-delivery"));
            new LowerOptions(null, null, null, null, t.options().get("kafka-transactional-id-prefix"));
            String checkpoint = t.options().get("checkpoint-interval");
            if (checkpoint != null) {
                new LowerOptions(null, checkpoint, null);
            }
        }
        positive(t, "timeout-minutes");
    }

    private static String allowedList(Set<String> allowed) {
        return String.join(", ", new java.util.TreeSet<>(allowed));
    }

    private static String required(Target t, String key) {
        String v = t.options().get(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("A " + t.kind().name().toLowerCase(java.util.Locale.ROOT)
                    + " target needs --" + key);
        }
        return v;
    }

    private static void ref(Target t, String key) {
        String v = t.options().get(key);
        if (v != null) {
            new Secret.Ref(v);
        }
    }

    private static void positive(Target t, String key) {
        String v = t.options().get(key);
        if (v == null) {
            return;
        }
        try {
            if (Integer.parseInt(v) <= 0) {
                throw new NumberFormatException();
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + key + " must be a positive whole number");
        }
    }
}
