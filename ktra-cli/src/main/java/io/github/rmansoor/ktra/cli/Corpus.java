// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import io.github.rmansoor.ktra.compiler.CompileResult;
import io.github.rmansoor.ktra.compiler.KtrCompiler;
import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.PlanException;
import io.github.rmansoor.ktra.sql.Dialect;
import io.github.rmansoor.ktra.sql.SqlBackend;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * How much of a folder of transformations ktra can run. Each {@code .ktr} is compiled and lowered to Databricks SQL
 * (nothing is run, and nothing is sent anywhere). The result is a score for the folder, the reasons files are
 * refused counted by file, and a greedy answer to "which blockers, removed one at a time, unlock the most files".
 *
 * <p>Two kinds of error are not counted as blockers, because the user fixes them in minutes without a code change:
 * a path variable that has no value (no parameters are given here), and a Table Input or Database Lookup whose
 * columns are not saved yet ({@code ktra schema}). They are reported as "setup".
 */
final class Corpus {

    /** The outcome for one file. {@code blockers} and {@code setup} are keys from {@link #key}. */
    record FileResult(Path file, Set<String> blockers, Set<String> setup, int steps) {
        boolean clean() {
            return blockers.isEmpty() && setup.isEmpty();
        }

        /** Compiles once the setup items are done: nothing in ktra stands in the way. */
        boolean runnableAfterSetup() {
            return blockers.isEmpty();
        }
    }

    /** One pick of the greedy search: the blocker, the files it unlocked on its own turn, and the running total. */
    record Pick(String blocker, int unlocked, int totalRunnable) {
    }

    private static final Pattern SETUP = Pattern.compile(
            "still has a variable with no value|columns of this query are not known|changed since the schema was saved"
                    + "|columns of the looked-up table are not known|lookup changed since the schema was saved");

    private static final Pattern CONNECTION = Pattern.compile("^The connection '[^']*' is a ([A-Z0-9_]+) connection");

    private static final Pattern STEP_TYPE = Pattern.compile("^Step type '([^']*)' is not supported yet");

    /** "Field 'x': ..." and similar: the name of the thing is the user's, the rest is the reason. */
    private static final Pattern ENTITY_PREFIX = Pattern.compile(
            "^(Field|Aggregate|Calculation|Column|Key|Value|Input|Output|Condition|Case|Mapping|Meta-data of) '[^']*'[:,]? ?");

    private Corpus() {
    }

    /** Compiles and lowers one file. Never throws: a file that cannot be read is a blocker too. */
    static FileResult analyze(Path file) {
        Set<String> blockers = new LinkedHashSet<>();
        Set<String> setup = new LinkedHashSet<>();
        int steps = 0;
        try {
            CompileResult r = KtrCompiler.compile(file, Map.of());
            for (Diagnostic d : r.diagnostics()) {
                if (d.severity() == Diagnostic.Severity.ERROR) {
                    (SETUP.matcher(d.message()).find() ? setup : blockers).add(key(d.message()));
                }
            }
            if (r.plan() != null) {
                steps = r.plan().nodes().size();
                if (blockers.isEmpty()) {
                    try {
                        SqlBackend.lower(r.plan(), Dialect.DATABRICKS);
                    } catch (PlanException | IllegalArgumentException | IllegalStateException e) {
                        blockers.add("lowering: " + normalize(String.valueOf(e.getMessage())));
                    }
                }
            }
        } catch (IOException e) {
            blockers.add("cannot read the file");
        } catch (RuntimeException e) {
            blockers.add("compiler failed: " + e.getClass().getSimpleName());
        }
        return new FileResult(file, blockers, setup, steps);
    }

    /** The reason of an error with the user's names taken out, so the same reason in two files counts once. */
    static String key(String message) {
        var m = STEP_TYPE.matcher(message);
        if (m.find()) {
            return "step type " + m.group(1);
        }
        var conn = CONNECTION.matcher(message);
        if (conn.find()) {
            return "connection to a " + conn.group(1) + " database (the query would run on Databricks)";
        }
        if (message.contains("still has a variable with no value")) {
            return "a file path has a variable with no value (give it with -P)";
        }
        String rest = ENTITY_PREFIX.matcher(message).replaceFirst("");
        return normalize(rest);
    }

    private static String normalize(String s) {
        String t = s.replaceAll("\\s+", " ").trim();
        // Numbers and long values are the user's; the words around them are the reason.
        t = t.replaceAll("[0-9]+", "N");
        return t.length() > 110 ? t.substring(0, 107) + "..." : t;
    }

    static List<Path> find(Path dir) throws IOException {
        try (Stream<Path> s = Files.walk(dir)) {
            return s.filter(p -> p.getFileName().toString().endsWith(".ktr")).sorted().toList();
        }
    }

    static List<FileResult> analyzeAll(Path dir) throws IOException {
        return find(dir).parallelStream().map(Corpus::analyze).sorted(Comparator.comparing(FileResult::file)).toList();
    }

    /** Files by blocker, most files first. */
    static Map<String, Integer> histogram(List<FileResult> results, boolean setup) {
        Map<String, Integer> counts = new TreeMap<>();
        for (FileResult r : results) {
            for (String k : setup ? r.setup() : r.blockers()) {
                counts.merge(k, 1, Integer::sum);
            }
        }
        List<Map.Entry<String, Integer>> sorted = new ArrayList<>(counts.entrySet());
        sorted.sort(Map.Entry.<String, Integer>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()));
        Map<String, Integer> out = new LinkedHashMap<>();
        sorted.forEach(e -> out.put(e.getKey(), e.getValue()));
        return out;
    }

    /**
     * Greedy search: remove, one at a time, the blocker that unlocks the most files, and when no single blocker
     * unlocks a file (every blocked file still needs two or more), the one that sits in the most blocked files. A
     * blocker that matches {@code cannotRemove} is never picked (scripts and the like never become SQL), so a file that
     * has one stays blocked. Stops after {@code limit} picks or when nothing is left to remove.
     */
    static List<Pick> greedy(List<FileResult> results, Pattern cannotRemove, int limit) {
        Set<String> removed = new LinkedHashSet<>();
        List<Pick> picks = new ArrayList<>();
        int total = (int) results.stream().filter(FileResult::runnableAfterSetup).count();
        for (int i = 0; i < limit; i++) {
            Map<String, int[]> score = new TreeMap<>();   // blocker -> {files it unlocks now, blocked files it is in}
            for (FileResult r : results) {
                Set<String> left = new LinkedHashSet<>(r.blockers());
                left.removeAll(removed);
                if (left.isEmpty() || left.stream().anyMatch(b -> cannotRemove != null
                        && cannotRemove.matcher(b).find())) {
                    continue;   // runs already, or can never run
                }
                for (String b : left) {
                    int[] sc = score.computeIfAbsent(b, k -> new int[2]);
                    sc[1]++;
                    if (left.size() == 1) {
                        sc[0]++;
                    }
                }
            }
            String best = null;
            for (Map.Entry<String, int[]> e : score.entrySet()) {
                if (best == null || e.getValue()[0] > score.get(best)[0]
                        || (e.getValue()[0] == score.get(best)[0] && e.getValue()[1] > score.get(best)[1])) {
                    best = e.getKey();
                }
            }
            if (best == null) {
                break;
            }
            removed.add(best);
            total += score.get(best)[0];
            picks.add(new Pick(best, score.get(best)[0], total));
        }
        return picks;
    }

    /** The summary, as text. {@code top} limits the blocker lists. */
    static void print(PrintStream out, Path dir, List<FileResult> results, Pattern cannotRemove, int top) {
        int n = results.size();
        long clean = results.stream().filter(FileResult::clean).count();
        long afterSetup = results.stream().filter(FileResult::runnableAfterSetup).count();
        out.println("Corpus: " + dir + "  (" + n + " transformations; nothing was run)");
        out.println();
        out.printf("  compile as they are ..................... %4d  (%s)%n", clean, pct(clean, n));
        out.printf("  compile after setup (parameters, schema)  %4d  (%s)%n", afterSetup, pct(afterSetup, n));
        out.printf("  blocked by something ktra does not do ... %4d  (%s)%n", n - afterSetup, pct(n - afterSetup, n));
        out.println();
        out.println("Blockers, by the number of files that have them (a file can have several):");
        histogram(results, false).entrySet().stream().limit(top)
                .forEach(e -> out.printf("  %4d  %s%n", e.getValue(), e.getKey()));
        Map<String, Integer> setup = histogram(results, true);
        if (!setup.isEmpty()) {
            out.println();
            out.println("Setup, not counted as blockers:");
            setup.entrySet().stream().limit(top).forEach(e -> out.printf("  %4d  %s%n", e.getValue(), e.getKey()));
        }
        List<Pick> picks = greedy(results, cannotRemove, top);
        out.println();
        out.println("Remove these one at a time, best first (files unlocked, then the total that would run):");
        long runnable = afterSetup;
        out.printf("  %4s  %4d  (%s)  today%n", "", runnable, pct(runnable, n));
        for (Pick p : picks) {
            out.printf("  +%-3d  %4d  (%s)  %s%n", p.unlocked(), p.totalRunnable(), pct(p.totalRunnable(), n),
                    p.blocker());
        }
    }

    static void writeTsv(Path file, List<FileResult> results) throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add("file\tsteps\tstate\tblockers\tsetup");
        for (FileResult r : results) {
            String state = r.clean() ? "compiles" : r.runnableAfterSetup() ? "needs setup" : "blocked";
            lines.add(r.file() + "\t" + r.steps() + "\t" + state + "\t" + String.join(" | ", r.blockers()) + "\t"
                    + String.join(" | ", r.setup()));
        }
        Files.write(file, lines);
    }

    private static String pct(long part, long whole) {
        return whole == 0 ? "-" : String.format("%.0f%%", 100.0 * part / whole);
    }
}
