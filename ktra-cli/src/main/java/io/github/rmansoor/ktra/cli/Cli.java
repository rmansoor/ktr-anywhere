// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import io.github.rmansoor.ktra.compiler.CompileResult;
import io.github.rmansoor.ktra.compiler.CompileOptions;
import io.github.rmansoor.ktra.compiler.KtrCompiler;
import io.github.rmansoor.ktra.compiler.SchemaSidecar;
import io.github.rmansoor.ktra.compiler.TableInputRef;
import io.github.rmansoor.ktra.databricks.SchemaResolver;
import io.github.rmansoor.ktra.flink.GatewayClient;
import io.github.rmansoor.ktra.flink.GatewayRunner;
import io.github.rmansoor.ktra.databricks.Auth;
import io.github.rmansoor.ktra.databricks.ProgramRunner;
import io.github.rmansoor.ktra.secret.Secret;
import io.github.rmansoor.ktra.databricks.StatementClient;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.PlanJson;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.LowerOptions;
import io.github.rmansoor.ktra.sql.SqlBackend;
import io.github.rmansoor.ktra.sql.SqlProgram;

import java.io.PrintStream;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** The command line. Credentials are only accepted as references (env:NAME or file:/path), never as values. */
public final class Cli {

    static final String USAGE = """
            usage: ktra <command> <file.ktr> [options]

            commands:
              check   Compile and print every diagnostic. Exit 1 when the transformation cannot run.
              corpus  How much of a folder of transformations ktra can run, and what blocks the rest:
                        ktra corpus DIR [--tsv FILE] [--top N] [--cannot REGEX]
                      Compiles every .ktr under DIR and runs nothing. --cannot names blockers that can never be
                      removed (such as "JavaScript|Java"), so the list of what to build next skips them.
              plan    Print the engine-neutral plan as JSON.
              sql     Print the Spark SQL. Option: --dialect databricks (default) | spark
              run     Run on a Databricks SQL warehouse (serverless works), or with --target flink on a Flink
                      cluster. On Databricks it checks the Table Input schemas first.
              jobs    List the jobs on a Flink cluster (--gateway, or --target-name NAME for a saved Flink target).
              stop    Stop a Flink job: ktra stop JOBID --gateway URL [--savepoint true], or --target-name NAME for a saved Flink target.
              window  Save Group By windows next to the file (NAME.ktra.json), so runs from Spoon use them too:
                        ktra window FILE.ktr "STEP=1 min,time=Timestamp,delay=5 s"   (STEP= removes; none lists)
              schema  Read the columns of every Table Input query from the warehouse and save them next to the
                      file (NAME.ktra.json). Needs the same options as run, and changes nothing else.
              target  Saved run targets, used by --target-name and by the Spoon plugin:
                        ktra target list [--json true]
                        ktra target show NAME
                        ktra target add NAME --kind databricks|flink [--replace true] [run options]
                        ktra target remove NAME

            options:
              -P name=value        Set a transformation parameter (repeatable).
              --params-file PATH   Read parameters from a properties file (name=value lines). -P wins over it.
                                   Use it for values that must not show in the process list.
              --target-name NAME   Use the options of a saved target. Options on the command line win.
              --targets PATH       The targets file. Default $KTRA_TARGETS, else ktra-targets.json in the Kettle
                                   directory ($KETTLE_HOME/.kettle or ~/.kettle).
              --host URL           Workspace URL, for run. Or env DATABRICKS_HOST.
              --warehouse ID       SQL warehouse ID, for run. Or env DATABRICKS_WAREHOUSE_ID.
              --token-ref REF      Where the access token is: env:NAME or file:/path. Default env:DATABRICKS_TOKEN.
              --client-id ID       Use OAuth machine-to-machine with this service principal ID.
              --secret-ref REF     Where the OAuth client secret is. Default env:DATABRICKS_CLIENT_SECRET.
              --timeout-minutes N  Cancel a statement that runs longer than N minutes. Default 60.
              --target flink       Run the Flink SQL on a Flink cluster through its SQL Gateway.
              --gateway URL        The SQL Gateway URL, for --target flink. Or env FLINK_SQL_GATEWAY.
              --gateway-token-ref REF
                                   Bearer token for a gateway behind an authenticating proxy (env:NAME or file:/path).
              --allow-insecure-http true
                                   Accept a plain http gateway on another machine. The gateway has no login of its own.
              --parallelism N      Flink parallelism.default for the run.
              --mode streaming     With --target flink: keep running and read new files as they appear. The input
                                   file name is then the directory to watch. Default is batch.
              --monitor-interval D How often the directory is scanned, such as "10 s". Streaming only.
              --rollover-interval D
                                   How long an output part file stays open at most, such as "1 min".
              --from-savepoint PATH
                                   Start a streaming run from a savepoint made by 'ktra stop JOBID --savepoint true',
                                   so files that were already read are not read again.
              --checkpoint-interval D
                                   How often Flink checkpoints, such as "30 s". Output files appear after one.
              --allow-foreign-connections true
                                   Accept Table Input and Output on a connection that is not a Databricks connection.
              --window STEP=SIZE[,time=FIELD][,delay=D][,start=NAME][,end=NAME]
                                   A tumbling window for the Group By step STEP in a streaming run (repeatable), such
                                   as "Count=1 min" (processing time) or "Count=1 min,time=Timestamp,delay=5 s" (event
                                   time: a date field of a CSV or text input, or the Kafka timestamp field). The output
                                   gets window_start and window_end after the group fields. Rows later than the delay
                                   are dropped. Saved windows (ktra window) are used too; this option wins.
              --secret NAME=REF    Where the value of the password variable NAME is: env:VAR or file:/path
                                   (repeatable). Kafka passwords in the transformation must be variables, such as
                                   ${KAFKA_PASSWORD}; ktra takes their values only from these references.
              --kafka-delivery at-least-once|exactly-once
                                   The guarantee of Kafka Producer Output on Flink. Default at-least-once.
                                   exactly-once needs --mode streaming, and readers need isolation.level=read_committed.
              --flink-functions-jar PATH
                                   Flink: add ktra-flink-functions.jar to the session (a path or URL the SQL Gateway
                                   can read). Numbers are then written exactly as Kettle writes them, with any
                                   DecimalFormat pattern. Without it, common patterns are written out in SQL.
              --flink-functions true
                                   The same, when the jar is already in Flink's lib folder.
              --kafka-transactional-id-prefix P
                                   exactly-once: the start of the Kafka transactional IDs. Default ktra-<name of the
                                   transformation>. It must stay the same when the job restarts, and differ between
                                   jobs that run at the same time.
            """;

    /** The option that names a secret: {@code --secret NAME=REF} is kept as {@code secret.NAME = REF}. */
    static final String SECRET_PREFIX = "secret.";
    private static final java.util.regex.Pattern SECRET_NAME = java.util.regex.Pattern.compile("[A-Za-z0-9_.\\-]+");

    /** Values that must not be printed, found while the run binds secrets. */
    private final List<String> hidden = new ArrayList<>();

    private final PrintStream out;
    private final PrintStream err;

    public Cli(PrintStream out, PrintStream err) {
        this.out = out;
        this.err = err;
    }

    public int run(String[] args) {
        if (args.length >= 1 && (args[0].equals("jobs") || args[0].equals("stop"))) {
            return jobCommand(args);
        }
        if (args.length >= 1 && args[0].equals("target")) {
            return targetCommand(args);
        }
        if (args.length >= 1 && args[0].equals("corpus")) {
            return corpusCommand(args);
        }
        if (args.length < 2) {
            err.print(USAGE);
            return 2;
        }
        String command = args[0];
        Path file = Path.of(args[1]);
        Map<String, String> params = new LinkedHashMap<>();
        Map<String, String> opts = new LinkedHashMap<>();
        List<String> windowArgs = new ArrayList<>();
        for (int i = 2; i < args.length; i++) {
            String a = args[i];
            if (a.equals("-P") && i + 1 < args.length) {
                String kv = args[++i];
                int eq = kv.indexOf('=');
                if (eq <= 0) {
                    err.println("Parameter must look like name=value: " + kv);
                    return 2;
                }
                params.put(kv.substring(0, eq), kv.substring(eq + 1));
            } else if (a.equals("--secret") && i + 1 < args.length) {
                if (!putSecret(opts, args[++i])) {
                    return 2;
                }
            } else if (a.equals("--window") && i + 1 < args.length) {
                String kv = args[++i];
                int eq = kv.indexOf('=');
                if (eq <= 0) {
                    err.println("--window must look like STEP=SIZE[,time=FIELD][,delay=D], such as \"Count=1 min\"");
                    return 2;
                }
                opts.put(WINDOW_PREFIX + kv.substring(0, eq), kv.substring(eq + 1));
            } else if (command.equals("window") && !a.startsWith("--")) {
                windowArgs.add(a);
            } else if (a.startsWith("--") && i + 1 < args.length) {
                opts.put(a.substring(2), args[++i]);
            } else {
                err.println("Unexpected argument: " + a);
                err.print(USAGE);
                return 2;
            }
        }
        try {
            if (opts.containsKey("params-file")) {
                java.util.Properties props = new java.util.Properties();
                try (java.io.Reader in = java.nio.file.Files.newBufferedReader(Path.of(opts.get("params-file")),
                        java.nio.charset.StandardCharsets.UTF_8)) {
                    props.load(in);
                }
                for (String name : props.stringPropertyNames()) {
                    params.putIfAbsent(name, props.getProperty(name));
                }
            }
            if (opts.containsKey("target-name")) {
                Map<String, String> merged = withTarget(opts);
                if (merged == null) {
                    return 2;
                }
                opts.clear();
                opts.putAll(merged);
            }
            if (command.equals("schema")) {
                return schema(file, params, opts);
            }
            if (command.equals("window")) {
                return saveWindows(file, windowArgs);
            }
            Map<String, String> windows = new LinkedHashMap<>();
            opts.forEach((k, v) -> {
                if (k.startsWith(WINDOW_PREFIX)) {
                    windows.put(k.substring(WINDOW_PREFIX.length()), v);
                }
            });
            CompileOptions options = new CompileOptions(SchemaSidecar.load(SchemaSidecar.pathFor(file)),
                    "true".equalsIgnoreCase(opts.get("allow-foreign-connections")), windows);
            CompileResult r = KtrCompiler.compile(file, params, options);
            r.diagnostics().forEach(d -> err.println(d));
            if (r.hasErrors()) {
                err.println("The transformation cannot run on this engine yet.");
                return 1;
            }
            switch (command) {
                case "check" -> {
                    if ("streaming".equalsIgnoreCase(opts.getOrDefault("mode", "batch"))) {
                        List<Diagnostic> rules = io.github.rmansoor.ktra.sql.StreamingRules.check(r.plan());
                        rules.forEach(d -> err.println(d));
                        if (rules.stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR)) {
                            err.println("The transformation cannot run in streaming mode.");
                            return 1;
                        }
                    }
                    out.println("OK: " + r.plan().nodes().size() + " steps, " + r.plan().sinks().size() + " output(s)");
                    return 0;
                }
                case "plan" -> {
                    out.println(PlanJson.toJson(r.plan()));
                    return 0;
                }
                case "sql" -> {
                    Dialect d = Dialect.valueOf(opts.getOrDefault("dialect", "databricks").toUpperCase(Locale.ROOT));
                    SqlProgram p = SqlBackend.lower(r.plan(), d, lowerOptions(opts));
                    p.diagnostics().forEach(x -> err.println(x));
                    out.print(p.toScript());
                    return 0;
                }
                case "run" -> {
                    return "flink".equalsIgnoreCase(opts.getOrDefault("target", "databricks"))
                            ? runOnFlink(r, opts) : runOnDatabricks(file, params, r, opts);
                }
                default -> {
                    err.println("Unknown command: " + command);
                    err.print(USAGE);
                    return 2;
                }
            }
        } catch (Exception e) {
            err.println(redact("Error: " + describe(e)));
            return 1;
        }
    }

    /** The option that holds a window: {@code --window STEP=SPEC} is kept as {@code window.STEP = SPEC}. */
    static final String WINDOW_PREFIX = "window.";

    /**
     * {@code ktra window FILE.ktr STEP=SPEC ...}: saves windows in the transformation's .ktra.json file, so that every
     * run, from Spoon too, uses them. {@code STEP=} removes the window of a step.
     */
    private int saveWindows(Path file, List<String> specs) throws java.io.IOException {
        Path sidecarFile = SchemaSidecar.pathFor(file);
        SchemaSidecar sidecar = SchemaSidecar.load(sidecarFile);
        Map<String, String> windows = new java.util.TreeMap<>(sidecar.windows());
        if (specs.isEmpty()) {
            windows.forEach((k, v) -> out.println(k + "=" + v));
            if (windows.isEmpty()) {
                out.println("No windows in " + sidecarFile);
            }
            return 0;
        }
        for (String kv : specs) {
            int eq = kv.indexOf('=');
            if (eq <= 0) {
                err.println("A window must look like STEP=SIZE[,time=FIELD][,delay=D], or STEP= to remove it");
                return 2;
            }
            String step = kv.substring(0, eq);
            String spec = kv.substring(eq + 1).trim();
            if (spec.isEmpty()) {
                windows.remove(step);
                continue;
            }
            try {
                io.github.rmansoor.ktra.compiler.WindowSpec.parse(spec);
            } catch (IllegalArgumentException e) {
                err.println("Window of '" + step + "': " + e.getMessage());
                return 2;
            }
            windows.put(step, spec);
        }
        CompileResult check = KtrCompiler.compile(file, Map.of(), new CompileOptions(sidecar, true, windows));
        List<Diagnostic> wrong = check.diagnostics().stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR
                && d.message().contains("not a Group By step")).toList();
        if (!wrong.isEmpty()) {
            wrong.forEach(d -> err.println(d));
            return 1;
        }
        new SchemaSidecar(sidecar.version(), sidecar.steps(), windows).save(sidecarFile);
        out.println("Saved " + windows.size() + " window(s) in " + sidecarFile);
        return 0;
    }

    /** Reads {@code NAME=REF} of --secret into {@code opts}, or prints why not and returns false. */
    private boolean putSecret(Map<String, String> opts, String kv) {
        int eq = kv.indexOf('=');
        String name = eq > 0 ? kv.substring(0, eq) : "";
        if (!SECRET_NAME.matcher(name).matches()) {
            err.println("--secret must look like NAME=env:VAR or NAME=file:/path");
            return false;
        }
        try {
            new Secret.Ref(kv.substring(eq + 1));
        } catch (IllegalArgumentException e) {
            err.println("--secret " + name + ": " + e.getMessage());
            return false;
        }
        opts.put(SECRET_PREFIX + name, kv.substring(eq + 1));
        return true;
    }

    /** {@code text} with every secret value of this run replaced. */
    String redact(String text) {
        String out = text;
        for (String v : hidden) {
            out = out.replace(v, "*****");
        }
        return out;
    }

    /** The lowering options given by the run options. */
    private static LowerOptions lowerOptions(Map<String, String> opts) {
        boolean streaming = "streaming".equalsIgnoreCase(opts.getOrDefault("mode", "batch"));
        LowerOptions base = streaming
                ? LowerOptions.streaming(opts.get("monitor-interval"), opts.get("rollover-interval"))
                : LowerOptions.batch();
        String functions = opts.getOrDefault("flink-functions", "false");
        if (!functions.equals("true") && !functions.equals("false")) {
            throw new IllegalArgumentException("--flink-functions must be true or false");
        }
        return base.withKafka(LowerOptions.KafkaDelivery.parse(opts.get("kafka-delivery")),
                opts.get("kafka-transactional-id-prefix"))
                .withFlinkFunctions(functions.equals("true"), opts.get("flink-functions-jar"));
    }

    /**
     * The program with the value of every secret it uses, read from the --secret references. Returns null after
     * printing which secrets have no reference. The values are remembered, so that no output shows them.
     */
    private SqlProgram bindSecrets(SqlProgram program, Map<String, String> opts) throws java.io.IOException {
        java.util.TreeSet<String> names = new java.util.TreeSet<>();
        program.setup().forEach(x -> names.addAll(io.github.rmansoor.ktra.sql.SecretMarkers.names(x)));
        program.statements().forEach(x -> names.addAll(io.github.rmansoor.ktra.sql.SecretMarkers.names(x.sql())));
        if (names.isEmpty()) {
            return program;
        }
        List<String> missing = names.stream().filter(n -> !opts.containsKey(SECRET_PREFIX + n)).toList();
        if (!missing.isEmpty()) {
            err.println("The transformation needs the password variable(s) " + missing + ". Give each one with "
                    + "--secret NAME=env:VAR or --secret NAME=file:/path, or save it on the target");
            return null;
        }
        Map<String, String> values = new LinkedHashMap<>();
        for (String n : names) {
            String v;
            try {
                v = new Secret.Ref(opts.get(SECRET_PREFIX + n)).resolve().value();
            } catch (java.io.IOException e) {
                throw new java.io.IOException("The secret " + n + ": " + e.getMessage(), e);
            }
            values.put(n, v);
            hidden.add(v);
            hidden.add(v.replace("'", "''"));
            hidden.add(v.replace("\\", "\\\\").replace("\"", "\\\"").replace("'", "''"));
        }
        java.util.function.Function<String, String> bind = sql ->
                io.github.rmansoor.ktra.sql.SecretMarkers.bind(sql, values::get);
        return new SqlProgram(program.dialect(), program.setup().stream().map(bind).toList(),
                program.statements().stream().map(x -> new SqlProgram.SinkStatement(x.sinkId(), bind.apply(x.sql())))
                        .toList(), program.diagnostics());
    }

    private static TargetStore store(Map<String, String> opts) {
        return new TargetStore(TargetStore.resolve(opts.get("targets"), System.getenv()));
    }

    /** The options of the named target, with the command line options on top, or null after an error. */
    private Map<String, String> withTarget(Map<String, String> opts) throws java.io.IOException {
        TargetStore store = store(opts);
        String name = opts.get("target-name");
        TargetStore.Target t = store.load().get(name);
        if (t == null) {
            err.println("There is no target named '" + name + "' in " + store.file());
            return null;
        }
        Map<String, String> merged = new LinkedHashMap<>(t.options());
        merged.putAll(opts);
        String wanted = t.kind() == TargetStore.Kind.FLINK ? "flink" : "databricks";
        String given = opts.getOrDefault("target", wanted);
        if (!given.equalsIgnoreCase(wanted)) {
            err.println("The target '" + name + "' is a " + wanted + " target, but --target " + given + " was given");
            return null;
        }
        merged.put("target", wanted);
        return merged;
    }

    /** {@code target list|show|add|remove}. */
    private int targetCommand(String[] args) {
        if (args.length < 2) {
            err.print(USAGE);
            return 2;
        }
        String sub = args[1];
        boolean named = sub.equals("show") || sub.equals("add") || sub.equals("remove");
        int first = named ? 3 : 2;
        if (named && (args.length < 3 || args[2].startsWith("--"))) {
            err.println("ktra target " + sub + " needs a target name");
            return 2;
        }
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = first; i < args.length; i++) {
            if (args[i].equals("--secret") && i + 1 < args.length) {
                if (!putSecret(opts, args[++i])) {
                    return 2;
                }
            } else if (args[i].startsWith("--") && i + 1 < args.length) {
                opts.put(args[i].substring(2), args[++i]);
            } else {
                err.println("Unexpected argument: " + args[i]);
                return 2;
            }
        }
        try {
            TargetStore store = store(opts);
            switch (sub) {
                case "list" -> {
                    var all = store.load();
                    if ("true".equalsIgnoreCase(opts.get("json"))) {
                        var json = new com.fasterxml.jackson.databind.ObjectMapper();
                        var array = json.createArrayNode();
                        for (TargetStore.Target t : all.values()) {
                            var node = array.addObject();
                            node.put("name", t.name());
                            node.put("kind", t.kind().name().toLowerCase(Locale.ROOT));
                            var o = node.putObject("options");
                            new java.util.TreeMap<>(t.options()).forEach(o::put);
                        }
                        out.println(json.writeValueAsString(array));
                    } else if (all.isEmpty()) {
                        out.println("No targets in " + store.file());
                    } else {
                        for (TargetStore.Target t : all.values()) {
                            String where = t.kind() == TargetStore.Kind.FLINK ? t.options().get("gateway")
                                    : t.options().get("host");
                            out.println(t.name() + "  " + t.kind().name().toLowerCase(Locale.ROOT) + "  " + where);
                        }
                    }
                    return 0;
                }
                case "show" -> {
                    TargetStore.Target t = store.load().get(args[2]);
                    if (t == null) {
                        err.println("There is no target named '" + args[2] + "' in " + store.file());
                        return 1;
                    }
                    out.println("name: " + t.name());
                    out.println("kind: " + t.kind().name().toLowerCase(Locale.ROOT));
                    new java.util.TreeMap<>(t.options()).forEach((k, v) -> out.println(k.startsWith(SECRET_PREFIX)
                            ? "--secret " + k.substring(SECRET_PREFIX.length()) + "=" + v : "--" + k + " " + v));
                    return 0;
                }
                case "add" -> {
                    String kind = opts.remove("kind");
                    boolean replace = "true".equalsIgnoreCase(opts.remove("replace"));
                    opts.remove("targets");
                    if (kind == null) {
                        err.println("ktra target add needs --kind databricks or --kind flink");
                        return 2;
                    }
                    TargetStore.Kind k;
                    try {
                        k = TargetStore.Kind.valueOf(kind.toUpperCase(Locale.ROOT));
                    } catch (IllegalArgumentException e) {
                        err.println("--kind must be databricks or flink");
                        return 2;
                    }
                    store.put(new TargetStore.Target(args[2], k, opts), replace);
                    out.println("Saved target '" + args[2] + "' in " + store.file());
                    return 0;
                }
                case "remove" -> {
                    if (!store.remove(args[2])) {
                        err.println("There is no target named '" + args[2] + "' in " + store.file());
                        return 1;
                    }
                    out.println("Removed target '" + args[2] + "'");
                    return 0;
                }
                default -> {
                    err.println("Unknown target command: " + sub);
                    err.print(USAGE);
                    return 2;
                }
            }
        } catch (Exception e) {
            err.println("Error: " + describe(e));
            return 1;
        }
    }

    /** Runs {@code action} when the JVM is asked to stop, such as by SIGTERM, while {@code body} runs. */
    private static <T> T cancelOnShutdown(java.util.concurrent.Callable<T> body, Runnable action) throws Exception {
        Thread hook = new Thread(action, "ktra-cancel");
        Runtime.getRuntime().addShutdownHook(hook);
        try {
            return body.call();
        } finally {
            try {
                Runtime.getRuntime().removeShutdownHook(hook);
            } catch (IllegalStateException ignored) {
                // The JVM is shutting down already, and the hook is running.
            }
        }
    }

    private static GatewayClient gatewayClient(Map<String, String> opts) {
        String url = opts.getOrDefault("gateway", System.getenv("FLINK_SQL_GATEWAY"));
        if (url == null) {
            return null;
        }
        Secret.Ref tokenRef = opts.containsKey("gateway-token-ref")
                ? new Secret.Ref(opts.get("gateway-token-ref")) : null;
        return new GatewayClient(URI.create(url),
                tokenRef == null ? null : () -> {
                    try {
                        return tokenRef.resolve();
                    } catch (java.io.IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                }, "true".equalsIgnoreCase(opts.get("allow-insecure-http")));
    }

    /** {@code corpus DIR}: the score of a folder of transformations. Runs nothing. */
    private int corpusCommand(String[] args) {
        if (args.length < 2 || args[1].startsWith("--")) {
            err.print(USAGE);
            return 2;
        }
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 2; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) {
                opts.put(args[i].substring(2), args[++i]);
            } else {
                err.println("Unexpected argument: " + args[i]);
                return 2;
            }
        }
        Path dir = Path.of(args[1]);
        if (!java.nio.file.Files.isDirectory(dir)) {
            err.println("Not a folder: " + dir);
            return 2;
        }
        try {
            int top = Integer.parseInt(opts.getOrDefault("top", "15"));
            java.util.regex.Pattern cannot = opts.containsKey("cannot")
                    ? java.util.regex.Pattern.compile(opts.get("cannot")) : null;
            List<Corpus.FileResult> results = Corpus.analyzeAll(dir);
            if (results.isEmpty()) {
                err.println("No .ktr files under " + dir);
                return 1;
            }
            Corpus.print(out, dir, results, cannot, top);
            if (opts.containsKey("tsv")) {
                Corpus.writeTsv(Path.of(opts.get("tsv")), results);
                out.println();
                out.println("One line per file: " + opts.get("tsv"));
            }
            return 0;
        } catch (NumberFormatException | java.util.regex.PatternSyntaxException e) {
            err.println("Bad option: " + e.getMessage());
            return 2;
        } catch (java.io.IOException e) {
            err.println("Cannot read " + dir + ": " + e.getMessage());
            return 1;
        }
    }

    /** {@code jobs} and {@code stop JOBID}: they take no transformation file. */
    private int jobCommand(String[] args) {
        try {
            boolean stop = args[0].equals("stop");
            int first = stop ? 2 : 1;
            if (stop && args.length < 2) {
                err.print(USAGE);
                return 2;
            }
            Map<String, String> opts = new LinkedHashMap<>();
            for (int i = first; i < args.length; i++) {
                if (args[i].startsWith("--") && i + 1 < args.length) {
                    opts.put(args[i].substring(2), args[++i]);
                } else {
                    err.println("Unexpected argument: " + args[i]);
                    return 2;
                }
            }
            if (opts.containsKey("target-name")) {
                // The gateway, its token and the other options of a saved Flink target.
                Map<String, String> merged = withTarget(opts);
                if (merged == null) {
                    return 2;
                }
                if (!"flink".equals(merged.get("target"))) {
                    err.println(args[0] + " works on Flink targets. '" + opts.get("target-name")
                            + "' is a Databricks target");
                    return 2;
                }
                opts.clear();
                opts.putAll(merged);
            }
            GatewayClient client = gatewayClient(opts);
            if (client == null) {
                err.println(args[0] + " needs --gateway (or FLINK_SQL_GATEWAY), or --target-name of a Flink target");
                return 2;
            }
            io.github.rmansoor.ktra.flink.JobControl control = new io.github.rmansoor.ktra.flink.JobControl(client);
            List<List<String>> rows = stop
                    ? control.stop(args[1], "true".equalsIgnoreCase(opts.get("savepoint"))) : control.jobs();
            rows.forEach(row -> out.println(String.join("  ", row.stream().map(String::valueOf).toList())));
            if (stop) {
                out.println("Stop requested for " + args[1]);
            }
            return 0;
        } catch (Exception e) {
            err.println("Error: " + describe(e));
            return 1;
        }
    }

    private int runOnFlink(CompileResult r, Map<String, String> opts) throws Exception {
        GatewayClient client = gatewayClient(opts);
        if (client == null) {
            err.println("run --target flink needs --gateway (or FLINK_SQL_GATEWAY)");
            return 2;
        }
        boolean streaming = "streaming".equalsIgnoreCase(opts.getOrDefault("mode", "batch"));
        SqlProgram program = SqlBackend.lower(r.plan(), Dialect.FLINK, lowerOptions(opts));
        program.diagnostics().forEach(x -> err.println(x));
        program = bindSecrets(program, opts);
        if (program == null) {
            return 2;
        }
        SqlProgram bound = program;
        Map<String, String> flinkOptions = new java.util.LinkedHashMap<>();
        if (opts.containsKey("parallelism")) {
            flinkOptions.put("parallelism.default", opts.get("parallelism"));
        }
        if (opts.containsKey("from-savepoint")) {
            if (!streaming) {
                err.println("--from-savepoint is for --mode streaming");
                return 2;
            }
            flinkOptions.put("execution.state-recovery.path", opts.get("from-savepoint"));
        }
        GatewayRunner runner = new GatewayRunner(client, flinkOptions, Duration.ofSeconds(1),
                Duration.ofMinutes(Long.parseLong(opts.getOrDefault("timeout-minutes", "60"))),
                streaming ? opts.getOrDefault("checkpoint-interval", "30 s") : null);
        GatewayRunner.Listener listener = new GatewayRunner.Listener() {
            @Override
            public void state(String sinkId, GatewayClient.State state) {
                out.println("[" + sinkId + "] " + state);
            }
        };
        GatewayRunner.Result res = cancelOnShutdown(() -> runner.run(bound, listener), runner::cancel);
        if (streaming && res.succeeded()) {
            res.sinks().forEach(x -> out.println("[" + x.sinkId() + "] job " + x.jobId()
                    + " is running. Stop it with: ktra stop " + x.jobId() + " --gateway ..."));
        }
        res.sinks().stream().filter(x -> x.state() != GatewayClient.State.FINISHED)
                .forEach(x -> err.println(redact("[" + x.sinkId() + "] " + x.state()
                        + (x.error() == null ? "" : ": " + x.error()))));
        return res.succeeded() ? 0 : 1;
    }

    /** The workspace and client described by the command line options. */
    private record Workspace(URI host, StatementClient client) {
    }

    /** Builds the client from the options, or returns null after printing what is missing. */
    private Workspace workspace(Map<String, String> opts, String command) {
        String host = opts.getOrDefault("host", System.getenv("DATABRICKS_HOST"));
        String warehouse = opts.getOrDefault("warehouse", System.getenv("DATABRICKS_WAREHOUSE_ID"));
        if (host == null || warehouse == null) {
            err.println(command + " needs --host and --warehouse (or DATABRICKS_HOST and DATABRICKS_WAREHOUSE_ID)");
            return null;
        }
        URI hostUri = URI.create(host);
        Auth auth;
        if (opts.containsKey("client-id")) {
            auth = Auth.oauthM2m(hostUri, opts.get("client-id"),
                    new Secret.Ref(opts.getOrDefault("secret-ref", "env:DATABRICKS_CLIENT_SECRET")));
        } else {
            auth = Auth.pat(new Secret.Ref(opts.getOrDefault("token-ref", "env:DATABRICKS_TOKEN")));
        }
        return new Workspace(hostUri, new StatementClient(hostUri, auth, warehouse));
    }

    /** Reads the columns of every Table Input query from the warehouse and saves them next to the file. */
    private int schema(Path file, Map<String, String> params, Map<String, String> opts) throws Exception {
        List<TableInputRef> refs = KtrCompiler.tableInputs(file, params);
        if (refs.isEmpty()) {
            out.println("There is no Table Input step in " + file.getFileName() + ". Nothing to do.");
            return 0;
        }
        Workspace ws = workspace(opts, "schema");
        if (ws == null) {
            return 2;
        }
        String mismatch = SchemaResolver.hostMismatch(refs, ws.host());
        if (mismatch != null && !"true".equalsIgnoreCase(opts.get("allow-host-mismatch"))) {
            err.println(mismatch);
            err.println("Use --allow-host-mismatch true to go on.");
            return 1;
        }
        Path sidecarFile = SchemaSidecar.pathFor(file);
        SchemaSidecar sidecar = SchemaSidecar.load(sidecarFile);
        SchemaResolver resolver = new SchemaResolver(ws.client());
        for (TableInputRef ref : refs) {
            SchemaSidecar.Entry entry = resolver.capture(ref);
            List<String> changes = sidecar.steps().containsKey(ref.step())
                    ? SchemaResolver.compare(ref.step(), sidecar.steps().get(ref.step()).fields(), entry.fields())
                    : List.of();
            out.println("[" + ref.step() + "]");
            entry.fields().forEach(c -> out.println("  " + c.name() + "  " + c.source() + "  ->  " + c.type()));
            changes.forEach(c -> out.println("  changed: " + c));
            sidecar = sidecar.with(ref.step(), entry);
        }
        sidecar.save(sidecarFile);
        out.println("Wrote " + sidecarFile.getFileName());
        return 0;
    }

    private int runOnDatabricks(Path file, Map<String, String> params, CompileResult r, Map<String, String> opts)
            throws Exception {
        Workspace ws = workspace(opts, "run");
        if (ws == null) {
            return 2;
        }
        List<TableInputRef> refs = KtrCompiler.tableInputs(file, params);
        if (!refs.isEmpty()) {
            String mismatch = SchemaResolver.hostMismatch(refs, ws.host());
            if (mismatch != null && !"true".equalsIgnoreCase(opts.get("allow-host-mismatch"))) {
                err.println(mismatch);
                err.println("Use --allow-host-mismatch true to go on.");
                return 1;
            }
            List<String> drift = new SchemaResolver(ws.client()).drift(refs,
                    SchemaSidecar.load(SchemaSidecar.pathFor(file)));
            if (!drift.isEmpty()) {
                err.println("The tables have changed since the schema was saved:");
                drift.forEach(d -> err.println("  " + d));
                err.println("Run 'ktra schema', review the change, and commit the new schema file.");
                return 1;
            }
            out.println("Schema check: OK");
        }
        SqlProgram program = SqlBackend.lower(r.plan(), Dialect.DATABRICKS);
        program.diagnostics().forEach(x -> err.println(x));
        ProgramRunner runner = new ProgramRunner(ws.client(), Duration.ofSeconds(2),
                Duration.ofMinutes(Long.parseLong(opts.getOrDefault("timeout-minutes", "60"))));
        ProgramRunner.Listener listener = new ProgramRunner.Listener() {
            @Override
            public void submitted(String sinkId, String statementId) {
                out.println("[" + sinkId + "] submitted " + statementId);
            }

            @Override
            public void state(String sinkId, StatementClient.State state) {
                out.println("[" + sinkId + "] " + state);
            }
        };
        ProgramRunner.Result res = cancelOnShutdown(() -> runner.run(program, listener), () -> {
            try {
                runner.cancel();
            } catch (java.io.IOException ignored) {
                // Best effort: the statement times out on the warehouse otherwise.
            }
        });
        List<String> failures = new ArrayList<>();
        res.sinks().stream().filter(s -> s.state() != StatementClient.State.SUCCEEDED)
                .forEach(s -> failures.add("[" + s.sinkId() + "] " + s.state()
                        + (s.error() == null ? "" : ": " + s.error())));
        failures.forEach(err::println);
        return res.succeeded() ? 0 : 1;
    }

    static String describe(Diagnostic d) {
        return d.toString();
    }

    /** The first message in the chain of causes, or the name of the error when none has one. */
    static String describe(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null && !t.getMessage().isBlank()) {
                return t.getMessage();
            }
        }
        return e.getClass().getSimpleName();
    }
}
