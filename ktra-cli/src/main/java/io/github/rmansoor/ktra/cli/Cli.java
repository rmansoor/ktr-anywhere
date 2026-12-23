package io.github.rmansoor.ktra.cli;

import io.github.rmansoor.ktra.compiler.CompileResult;
import io.github.rmansoor.ktra.compiler.KtrCompiler;
import io.github.rmansoor.ktra.databricks.Auth;
import io.github.rmansoor.ktra.databricks.ProgramRunner;
import io.github.rmansoor.ktra.databricks.Secret;
import io.github.rmansoor.ktra.databricks.StatementClient;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.PlanJson;
import io.github.rmansoor.ktra.spark.Dialect;
import io.github.rmansoor.ktra.spark.SparkSqlBackend;
import io.github.rmansoor.ktra.spark.SqlProgram;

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
              plan    Print the engine-neutral plan as JSON.
              sql     Print the Spark SQL. Option: --dialect databricks (default) | spark
              run     Run on a Databricks SQL warehouse (serverless works).

            options:
              -P name=value        Set a transformation parameter (repeatable).
              --host URL           Workspace URL, for run. Or env DATABRICKS_HOST.
              --warehouse ID       SQL warehouse ID, for run. Or env DATABRICKS_WAREHOUSE_ID.
              --token-ref REF      Where the access token is: env:NAME or file:/path. Default env:DATABRICKS_TOKEN.
              --client-id ID       Use OAuth machine-to-machine with this service principal ID.
              --secret-ref REF     Where the OAuth client secret is. Default env:DATABRICKS_CLIENT_SECRET.
              --timeout-minutes N  Cancel a statement that runs longer than N minutes. Default 60.
            """;

    private final PrintStream out;
    private final PrintStream err;

    public Cli(PrintStream out, PrintStream err) {
        this.out = out;
        this.err = err;
    }

    public int run(String[] args) {
        if (args.length < 2) {
            err.print(USAGE);
            return 2;
        }
        String command = args[0];
        Path file = Path.of(args[1]);
        Map<String, String> params = new LinkedHashMap<>();
        Map<String, String> opts = new LinkedHashMap<>();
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
            } else if (a.startsWith("--") && i + 1 < args.length) {
                opts.put(a.substring(2), args[++i]);
            } else {
                err.println("Unexpected argument: " + a);
                err.print(USAGE);
                return 2;
            }
        }
        try {
            CompileResult r = KtrCompiler.compile(file, params);
            r.diagnostics().forEach(d -> err.println(d));
            if (r.hasErrors()) {
                err.println("The transformation cannot run on this engine yet.");
                return 1;
            }
            switch (command) {
                case "check" -> {
                    out.println("OK: " + r.plan().nodes().size() + " steps, " + r.plan().sinks().size() + " output(s)");
                    return 0;
                }
                case "plan" -> {
                    out.println(PlanJson.toJson(r.plan()));
                    return 0;
                }
                case "sql" -> {
                    Dialect d = Dialect.valueOf(opts.getOrDefault("dialect", "databricks").toUpperCase(Locale.ROOT));
                    SqlProgram p = SparkSqlBackend.lower(r.plan(), d);
                    p.diagnostics().forEach(x -> err.println(x));
                    out.print(p.toScript());
                    return 0;
                }
                case "run" -> {
                    return runOnDatabricks(r, opts);
                }
                default -> {
                    err.println("Unknown command: " + command);
                    err.print(USAGE);
                    return 2;
                }
            }
        } catch (Exception e) {
            err.println("Error: " + e.getMessage());
            return 1;
        }
    }

    private int runOnDatabricks(CompileResult r, Map<String, String> opts) throws Exception {
        String host = opts.getOrDefault("host", System.getenv("DATABRICKS_HOST"));
        String warehouse = opts.getOrDefault("warehouse", System.getenv("DATABRICKS_WAREHOUSE_ID"));
        if (host == null || warehouse == null) {
            err.println("run needs --host and --warehouse (or DATABRICKS_HOST and DATABRICKS_WAREHOUSE_ID)");
            return 2;
        }
        URI hostUri = URI.create(host);
        Auth auth;
        if (opts.containsKey("client-id")) {
            auth = Auth.oauthM2m(hostUri, opts.get("client-id"),
                    new Secret.Ref(opts.getOrDefault("secret-ref", "env:DATABRICKS_CLIENT_SECRET")));
        } else {
            auth = Auth.pat(new Secret.Ref(opts.getOrDefault("token-ref", "env:DATABRICKS_TOKEN")));
        }
        SqlProgram program = SparkSqlBackend.lower(r.plan(), Dialect.DATABRICKS);
        program.diagnostics().forEach(x -> err.println(x));
        ProgramRunner runner = new ProgramRunner(new StatementClient(hostUri, auth, warehouse),
                Duration.ofSeconds(2), Duration.ofMinutes(Long.parseLong(opts.getOrDefault("timeout-minutes", "60"))));
        ProgramRunner.Result res = runner.run(program, new ProgramRunner.Listener() {
            @Override
            public void submitted(String sinkId, String statementId) {
                out.println("[" + sinkId + "] submitted " + statementId);
            }

            @Override
            public void state(String sinkId, StatementClient.State state) {
                out.println("[" + sinkId + "] " + state);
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
}
