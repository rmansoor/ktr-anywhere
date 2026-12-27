// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Diagnostic;
import io.github.rmansoor.ktra.ir.Edge;
import io.github.rmansoor.ktra.ir.Node;
import io.github.rmansoor.ktra.ir.Plan;
import io.github.rmansoor.ktra.ir.PlanException;
import io.github.rmansoor.ktra.ir.SchemaInference;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Compiles a Kettle transformation (.ktr) into a {@link Plan}.
 *
 * <p>Anything the first release cannot run exactly as Kettle would is reported as an ERROR diagnostic, with the
 * step name. The compiler never guesses. Differences that are safe but visible are reported as WARN.
 */
public final class KtrCompiler {

    private KtrCompiler() {
    }

    /** Compiles a file. The schema file next to it (NAME.ktra.json) is used when it exists. */
    public static CompileResult compile(Path ktr, Map<String, String> parameters) throws IOException {
        return compile(ktr, parameters, new CompileOptions(SchemaSidecar.load(SchemaSidecar.pathFor(ktr)), false));
    }

    public static CompileResult compile(Path ktr, Map<String, String> parameters, CompileOptions options)
            throws IOException {
        try (InputStream in = Files.newInputStream(ktr)) {
            Document doc;
            try {
                doc = Xml.parse(in);
            } catch (Exception e) {
                return new CompileResult(null,
                        List.of(Diagnostic.error(null, "Cannot read the transformation XML: " + e.getMessage())));
            }
            return new Run(doc.getDocumentElement(), ktr.getFileName().toString().replaceFirst("\\.ktr$", ""),
                    parameters, options, ktr.toAbsolutePath().getParent()).execute();
        }
    }

    public static CompileResult compile(InputStream in, String fallbackName, Map<String, String> parameters) {
        return compile(in, fallbackName, parameters, CompileOptions.defaults());
    }

    /** The Table Input steps of a file, with their queries and connections. */
    public static List<TableInputRef> tableInputs(Path ktr, Map<String, String> parameters) throws IOException {
        try (InputStream in = Files.newInputStream(ktr)) {
            Map<String, String> values = new HashMap<>();
            Path dir = ktr.toAbsolutePath().getParent();
            if (dir != null) {
                values.put("Internal.Entry.Current.Directory", dir.toString());
                values.put("Internal.Transformation.Filename.Directory", dir.toString());
            }
            values.putAll(parameters);
            return TableSteps.scan(Xml.parse(in).getDocumentElement(), values);
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Cannot read the transformation XML: " + e.getMessage(), e);
        }
    }

    public static CompileResult compile(InputStream in, String fallbackName, Map<String, String> parameters,
                                        CompileOptions options) {
        Document doc;
        try {
            doc = Xml.parse(in);
        } catch (Exception e) {
            return new CompileResult(null,
                    List.of(Diagnostic.error(null, "Cannot read the transformation XML: " + e.getMessage())));
        }
        return new Run(doc.getDocumentElement(), fallbackName, parameters, options, null).execute();
    }

    /** A step as read from the file. */
    record StepInfo(String name, String type, Element el, boolean distribute) {
    }

    /**
     * Whether a step distributes its rows, read as StepMeta.loadXML in PDI 10.1 does: a missing or empty
     * tag means distribute, otherwise only Y in any case (not trimmed) does.
     */
    static boolean distributes(String tag) {
        return tag == null || tag.isEmpty() || "Y".equalsIgnoreCase(tag);
    }

    private static final class Run {
        private final Element root;
        private final String fallbackName;
        private final Map<String, String> parameters;
        /** The default values of the parameters in the file, by name. */
        private final Map<String, String> defaults = new java.util.LinkedHashMap<>();
        private final List<Diagnostic> diags = new ArrayList<>();
        private final Map<String, StepInfo> steps = new LinkedHashMap<>();
        private final CompileOptions options;
        /** The folder of the transformation file, or null when it was read from a stream. */
        private final Path baseDir;
        /** True for a sub-transformation of a Kafka consumer. Its input step is replaced by the Kafka source. */
        private final boolean isSub;
        private final int depth;
        private Vars vars;
        private String subInputStep;

        Run(Element root, String fallbackName, Map<String, String> parameters, CompileOptions options, Path baseDir) {
            this(root, fallbackName, parameters, options, baseDir, false, 0);
        }

        Run(Element root, String fallbackName, Map<String, String> parameters, CompileOptions options, Path baseDir,
            boolean isSub, int depth) {
            this.root = root;
            this.fallbackName = fallbackName;
            this.parameters = parameters;
            this.options = options;
            this.baseDir = baseDir;
            this.isSub = isSub;
            this.depth = depth;
        }

        /** The nodes and edges, before the plan is checked as a whole. */
        private record Partial(String name, List<Node> nodes, List<Edge> edges) {
        }

        CompileResult execute() {
            Partial p = partial();
            if (p == null) {
                return new CompileResult(null, diags);
            }
            for (String v : vars.unresolved()) {
                diags.add(Diagnostic.warn(null, "Variable '" + v + "' is not defined and was left as written. "
                        + "Pass it with a parameter"));
            }
            // A path with a variable that has no value would be read or written under that literal name.
            for (Node n : p.nodes()) {
                String path = switch (n) {
                    case Node.CsvSource c -> c.path();
                    case Node.TextSink t -> t.path();
                    default -> null;
                };
                if (path != null && (path.contains("${") || path.contains("%%"))) {
                    diags.add(Diagnostic.error(n.id(), "The path '" + path + "' still has a variable with no value. "
                            + "Pass it with a parameter (-P NAME=...)"));
                }
            }
            for (String step : options.windows().keySet()) {
                boolean groupBy = p.nodes().stream().anyMatch(n -> n.id().equals(step) && n instanceof Node.GroupBy);
                if (!groupBy) {
                    diags.add(Diagnostic.error(step, "A window is given for '" + step + "', which is not a Group By "
                            + "step of this transformation"));
                }
            }
            if (diags.stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR)) {
                return new CompileResult(null, diags);
            }
            Plan plan = new Plan(Plan.CURRENT_VERSION, p.name(), p.nodes(), p.edges());
            try {
                SchemaInference.infer(plan);
            } catch (PlanException e) {
                diags.add(Diagnostic.error(null, e.getMessage()));
                return new CompileResult(null, diags);
            }
            if (!isSub) {
                warnRelativeDefaults(plan);
            }
            return new CompileResult(plan, diags);
        }

        /**
         * A file path that comes from a parameter that still has its default, when that default is a relative path.
         * A cluster, a SQL warehouse or a Flink job does not read files relative to the folder of the transformation,
         * so such a run fails with a message about the path. This names the parameter and the step.
         */
        private void warnRelativeDefaults(Plan plan) {
            for (Node n : plan.nodes()) {
                String path = switch (n) {
                    case Node.CsvSource c -> c.path();
                    case Node.TextSink t -> t.path();
                    default -> null;
                };
                if (path == null) {
                    continue;
                }
                for (Map.Entry<String, String> d : defaults.entrySet()) {
                    String value = d.getValue().trim();
                    boolean unchanged = !parameters.containsKey(d.getKey());
                    if (unchanged && !value.isEmpty() && isRelative(value) && path.contains(value)) {
                        diags.add(Diagnostic.warn(n.id(), "The path '" + path + "' comes from the parameter "
                                + d.getKey() + ", which still has its default value '" + value + "', a relative "
                                + "path. A cluster or warehouse does not read paths relative to this file. Give the "
                                + "parameter a full path: -P " + d.getKey() + "=... (in Spoon: Run dialog, "
                                + "Parameters tab)"));
                        break;
                    }
                }
            }
        }

        private static boolean isRelative(String p) {
            return !(p.startsWith("/") || p.contains("://") || p.matches("(?i)[a-z]:[\\\\/].*") || p.startsWith("~"));
        }

        /** Reads the steps and hops. Returns null when the file is not a transformation. */
        private Partial partial() {
            java.util.Set<Element> touched = Xml.pushTracking();
            try {
                return partial(touched);
            } finally {
                Xml.popTracking();
            }
        }

        private Partial partial(java.util.Set<Element> touched) {
            if (!"transformation".equals(root.getTagName())) {
                diags.add(Diagnostic.error(null, "The file is not a transformation (root element <"
                        + root.getTagName() + ">)"));
                return null;
            }
            Map<String, String> values = new HashMap<>();
            if (baseDir != null) {
                values.put("Internal.Entry.Current.Directory", baseDir.toString());
                values.put("Internal.Transformation.Filename.Directory", baseDir.toString());
            }
            // Kettle reads the parameters inside <info>, and ignores a <parameters> anywhere else.
            Element params = Xml.child(Xml.child(root, "info"), "parameters");
            if (Xml.child(root, "parameters") != null) {
                diags.add(Diagnostic.warn(null, "<parameters> is outside <info>, so Kettle does not see these "
                        + "parameters, and neither does ktra. Move it into <info>"));
            }
            for (Element p : Xml.children(params, "parameter")) {
                String name = Xml.text(p, "name");
                String dflt = Xml.text(p, "default_value");
                if (!Xml.isBlank(name) && dflt != null) {
                    values.put(name, dflt);
                    defaults.put(name.trim(), dflt);
                }
            }
            values.putAll(parameters);
            vars = new Vars(values);

            Element info = Xml.child(root, "info");
            String name = info == null ? null : Xml.text(info, "name");
            if (Xml.isBlank(name)) {
                name = fallbackName;
            }

            for (Element s : Xml.children(root, "step")) {
                String stepName = Xml.text(s, "name", "").trim();
                String type = Xml.text(s, "type", "").trim();
                if (steps.containsKey(stepName)) {
                    diags.add(Diagnostic.error(stepName, "Duplicate step name"));
                    continue;
                }
                steps.put(stepName, new StepInfo(stepName, type, s, distributes(Xml.text(s, "distribute"))));
                refuseSettingsThatChangeTheResult(stepName, type, s);
            }
            refuseErrorHandling();

            Steps converter = new Steps(vars, diags, steps, options, TableSteps.connections(root));
            List<Node> nodes = new ArrayList<>();
            List<Edge> extraEdges = new ArrayList<>();
            Map<String, Node> converted = new HashMap<>();
            /** For a Kafka consumer: the node inside its sub-transformation that the following hops start from. */
            Map<String, String> exit = new HashMap<>();
            for (StepInfo s : steps.values()) {
                Node n;
                if (isSub && (s.type().equals("RowsFromResult") || s.type().equals("RecordsFromStream"))) {
                    if (subInputStep != null) {
                        diags.add(Diagnostic.error(s.name(), "The sub-transformation has more than one step that "
                                + "gets the rows of the stream. Only one is supported"));
                    }
                    subInputStep = s.name();
                    n = new Node.Select(s.name(), List.of(), List.of(), true);
                } else if (s.type().equals("KafkaConsumerInput")) {
                    n = converter.convert(s);
                    if (n instanceof Node.KafkaSource source) {
                        inlineSubTransformation(s, source, nodes, extraEdges, converted, exit);
                    }
                } else {
                    n = converter.convert(s);
                }
                if (n != null) {
                    nodes.add(n);
                    converted.put(s.name(), n);
                }
            }
            if (isSub && subInputStep == null) {
                diags.add(Diagnostic.error(null, "The sub-transformation has no 'Get rows from result' or 'Get "
                        + "records from stream' step, so it cannot receive the Kafka messages"));
            }

            List<Edge> edges = buildEdges(converted, exit);
            edges.addAll(extraEdges);
            reportUnreadSettings(touched, converted);
            return new Partial(nameOf(), nodes, edges);
        }

        /** Steps that run as several copies without changing the result: they work on one row at a time. */
        private static final java.util.Set<String> ROW_BY_ROW = java.util.Set.of("FilterRows", "SelectValues",
                "Calculator", "Constant", "ValueMapper", "IfNull", "StringOperations", "ReplaceString", "ConcatFields",
                "SwitchCase", "NumberRange", "Dummy");

        /**
         * Settings of a step that Kettle applies and that change what it does: copies, partitioning and clustering.
         * They used to be dropped without a word. Now each is refused until it is implemented.
         */
        private void refuseSettingsThatChangeTheResult(String stepName, String type, Element s) {
            String copies = Xml.text(s, "copies", "1").trim();
            int n = 1;
            try {
                n = Integer.parseInt(vars.apply(copies));
            } catch (NumberFormatException e) {
                diags.add(Diagnostic.error(stepName, "The number of copies '" + copies + "' is not a number"));
            }
            if (n > 1 && !ROW_BY_ROW.contains(type)) {
                diags.add(Diagnostic.error(stepName, "The step runs in " + n + " copies. Kettle runs each copy with its "
                        + "own state (counters, files, lookups, order), ktra runs the step once, so the result would "
                        + "differ. Set the number of copies to 1"));
            }
            Element part = Xml.child(s, "partitioning");
            String method = part == null ? "none" : Xml.text(part, "method", "none").trim();
            if (!method.equalsIgnoreCase("none") && !method.isEmpty()) {
                diags.add(Diagnostic.error(stepName, "Step partitioning ('" + method + "') is not supported"));
            }
            if (!Xml.isBlank(Xml.text(s, "cluster_schema"))) {
                diags.add(Diagnostic.error(stepName, "A cluster schema on a step is not supported"));
            }
        }

        /**
         * Error handling of a step (the error hop). Kettle sends only the rows that failed to the error step, with
         * error fields added. ktra has no failed rows to send, so it would treat the hop as a plain copy hop and send
         * every row. Refused until it is implemented.
         */
        private void refuseErrorHandling() {
            for (Element handling : Xml.children(root, "step_error_handling")) {
                for (Element error : Xml.children(handling, "error")) {
                    if (Xml.yes(error, "is_enabled")) {
                        String source = Xml.text(error, "source_step", "").trim();
                        diags.add(Diagnostic.error(source, "The step has error handling (an error hop to '"
                                + Xml.text(error, "target_step", "").trim() + "'). Kettle sends only the rows that fail "
                                + "to that step; ktra does not implement it and would send every row. Remove the error "
                                + "handling, or run this transformation in Kettle"));
                    }
                }
            }
        }

        /** Names that Kettle writes into every step and that do not change what it does here. */
        private static final java.util.Set<String> INERT = java.util.Set.of("GUI", "xloc", "yloc", "draw",
                "description", "distribute", "custom_distribution", "copies", "partitioning", "method", "schema_name",
                "cluster_schema", "remotesteps", "input", "output",
                // Checked with Pan on PDI 10.1: CSV Input with lazy conversion on and off gives the same text
                // for numbers, integers and dates that go straight to a Text File Output.
                "lazy_conversion", "lazy_conversion_active");

        /** Settings of one step type that have no effect in ktra, by step type and path. */
        private static final Map<String, java.util.Set<String>> INERT_BY_TYPE = Map.of(
                // Concat Fields shares the settings of Text File Output; it writes no file, so a line format is moot.
                "ConcatFields", java.util.Set.of("format"));

        /**
         * What Kettle gives each setting of a new step, by step type and path (from PDI 10.1, see
         * scripts/kettle-step-defaults.sh). A setting that nothing read and that is still at its default is not worth a
         * warning: it is what the step does anyway.
         */
        private static final Map<String, String> KETTLE_DEFAULTS = loadDefaults();

        private static Map<String, String> loadDefaults() {
            Map<String, String> m = new HashMap<>();
            try (java.io.InputStream in = KtrCompiler.class.getResourceAsStream("kettle-step-defaults.tsv")) {
                if (in != null) {
                    for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8)
                            .split("\n")) {
                        String[] p = line.split("\t", 3);
                        if (p.length == 3) {
                            m.put(p[0] + "\t" + p[1], p[2]);
                        }
                    }
                }
            } catch (java.io.IOException e) {
                // Without the defaults every unread setting with a value is reported.
            }
            return m;
        }

        /** Step types that read their XML without the helpers in {@link Xml}: all their settings are read. */
        private static final java.util.Set<String> OWN_READERS = java.util.Set.of("KafkaConsumerInput",
                "KafkaProducerOutput");

        /**
         * Settings in a step that nothing in the compiler read. They have no effect in ktra, and Kettle would apply
         * them, so a run can differ without any other sign. One warning per step lists them.
         */
        private void reportUnreadSettings(java.util.Set<Element> touched, Map<String, Node> converted) {
            for (StepInfo s : steps.values()) {
                if (!converted.containsKey(s.name()) || OWN_READERS.contains(s.type())) {
                    continue;
                }
                Map<String, String> unread = new java.util.LinkedHashMap<>();
                collectUnread(s.type(), s.el(), touched, "", unread);
                if (!unread.isEmpty()) {
                    String shown = unread.entrySet().stream().limit(6)
                            .map(e -> e.getKey() + "=" + abbreviate(e.getValue()))
                            .collect(java.util.stream.Collectors.joining(", "));
                    diags.add(Diagnostic.warn(s.name(), "ktra does not read these settings, so they have no effect "
                            + "here, and Kettle would apply them: " + shown
                            + (unread.size() > 6 ? " and " + (unread.size() - 6) + " more" : "")));
                }
            }
        }

        private static String abbreviate(String v) {
            String t = v.trim().replaceAll("\\s+", " ");
            return t.length() > 24 ? t.substring(0, 21) + "..." : t;
        }

        private static void collectUnread(String type, Element e, java.util.Set<Element> touched, String path,
                                          Map<String, String> out) {
            Map<String, Integer> count = new HashMap<>();
            for (org.w3c.dom.Node n = e.getFirstChild(); n != null; n = n.getNextSibling()) {
                if (n instanceof Element c) {
                    count.merge(c.getTagName(), 1, Integer::sum);
                }
            }
            for (org.w3c.dom.Node n = e.getFirstChild(); n != null; n = n.getNextSibling()) {
                if (!(n instanceof Element c) || INERT.contains(c.getTagName())) {
                    continue;
                }
                // A list of fields, keys or values is checked by the converter of the step, item by item.
                if (count.get(c.getTagName()) > 1 || LIST_ITEMS.contains(c.getTagName())) {
                    continue;
                }
                boolean leaf = !hasElementChild(c);
                if (touched.contains(c)) {
                    if (!leaf) {
                        collectUnread(type, c, touched, path + c.getTagName() + "/", out);
                    }
                } else if (leaf) {
                    String text = c.getTextContent();
                    String dflt = KETTLE_DEFAULTS.get(type + "\t" + path + c.getTagName());
                    boolean atDefault = dflt != null && dflt.trim().equalsIgnoreCase(text.trim());
                    boolean inert = INERT_BY_TYPE.getOrDefault(type, java.util.Set.of())
                            .contains(path + c.getTagName());
                    if (!Xml.isBlank(text) && !atDefault && !inert) {
                        out.putIfAbsent(path + c.getTagName(), text);
                    }
                } else {
                    collectUnread(type, c, touched, path + c.getTagName() + "/", out);
                }
            }
        }

        private static final java.util.Set<String> LIST_ITEMS = java.util.Set.of("field", "key", "value", "condition",
                "calculation", "meta", "remove", "mapping");

        private static boolean hasElementChild(Element e) {
            for (org.w3c.dom.Node n = e.getFirstChild(); n != null; n = n.getNextSibling()) {
                if (n instanceof Element) {
                    return true;
                }
            }
            return false;
        }

        private String nameOf() {
            Element info = Xml.child(root, "info");
            String name = info == null ? null : Xml.text(info, "name");
            return Xml.isBlank(name) ? fallbackName : name;
        }

        /**
         * A Kafka consumer hands its messages to a sub-transformation. The sub-transformation is read here and its
         * steps become part of this plan. Its input step receives the Kafka rows, and the rows that leave the
         * consumer come from the step named in SUB_STEP.
         */
        private void inlineSubTransformation(StepInfo s, Node.KafkaSource source, List<Node> nodes,
                                             List<Edge> extraEdges, Map<String, Node> converted,
                                             Map<String, String> exit) {
            String raw = vars.apply(Xml.text(s.el(), "transformationPath"));
            if (Xml.isBlank(raw)) {
                diags.add(Diagnostic.error(s.name(), "The Kafka consumer has no transformation to run on the "
                        + "messages"));
                return;
            }
            if (raw.contains("${") || raw.contains("%%")) {
                diags.add(Diagnostic.error(s.name(), "The path of the sub-transformation, '" + raw + "', has a "
                        + "variable that is not defined"));
                return;
            }
            if (depth >= 3) {
                diags.add(Diagnostic.error(s.name(), "Sub-transformations are nested too deeply"));
                return;
            }
            Path file = Path.of(raw);
            if (!file.isAbsolute() && baseDir != null) {
                file = baseDir.resolve(file).normalize();
            }
            Document doc;
            try (InputStream in = Files.newInputStream(file)) {
                doc = Xml.parse(in);
            } catch (Exception e) {
                diags.add(Diagnostic.error(s.name(), "Cannot read the sub-transformation '" + file + "': "
                        + e.getMessage()));
                return;
            }
            Run sub = new Run(doc.getDocumentElement(), file.getFileName().toString(), parameters, options,
                    file.toAbsolutePath().getParent(), true, depth + 1);
            Partial sp = sub.partial();
            diags.addAll(sub.diags);
            sub.vars.unresolved().forEach(v -> diags.add(Diagnostic.warn(s.name(), "Variable '" + v
                    + "' in the sub-transformation is not defined")));
            if (sp == null || sub.subInputStep == null) {
                return;
            }
            for (Node n : sp.nodes()) {
                if (steps.containsKey(n.id()) || n.id().equals(source.id())) {
                    diags.add(Diagnostic.error(s.name(), "The step name '" + n.id() + "' is used in the "
                            + "transformation and in its sub-transformation. Rename one of them"));
                    return;
                }
            }
            nodes.addAll(sp.nodes());
            sp.nodes().forEach(n -> converted.put(n.id(), n));
            extraEdges.addAll(sp.edges());
            extraEdges.add(new Edge(source.id(), Edge.OUT, sub.subInputStep, Edge.IN));
            String subStep = Xml.text(s.el(), "SUB_STEP", "").trim();
            if (!subStep.isEmpty()) {
                if (!converted.containsKey(subStep) || !sp.nodes().stream().anyMatch(n -> n.id().equals(subStep))) {
                    diags.add(Diagnostic.error(s.name(), "The result step '" + subStep + "' is not a step of the "
                            + "sub-transformation"));
                    return;
                }
                exit.put(s.name(), subStep);
            }
        }

        private record Hop(String from, String to) {
        }

        private List<Edge> buildEdges(Map<String, Node> converted, Map<String, String> exit) {
            List<Hop> hops = new ArrayList<>();
            Element order = Xml.child(root, "order");
            for (Element h : Xml.children(order, "hop")) {
                String from = Xml.text(h, "from", "").trim();
                String to = Xml.text(h, "to", "").trim();
                String enabled = Xml.text(h, "enabled", "Y").trim();
                if (!"Y".equalsIgnoreCase(enabled)) {
                    diags.add(Diagnostic.warn(from, "The hop to '" + to + "' is disabled and was ignored"));
                    continue;
                }
                if (!steps.containsKey(from) || !steps.containsKey(to)) {
                    diags.add(Diagnostic.error(null, "Hop " + from + " -> " + to + " refers to an unknown step"));
                    continue;
                }
                hops.add(new Hop(from, to));
            }

            Map<String, Integer> fanOut = new HashMap<>();
            Map<String, Integer> fanIn = new HashMap<>();
            for (Hop h : hops) {
                fanOut.merge(h.from(), 1, Integer::sum);
                fanIn.merge(h.to(), 1, Integer::sum);
            }

            List<Edge> edges = new ArrayList<>();
            for (Hop h : hops) {
                String fromId = exit.getOrDefault(h.from(), h.from());
                Node from = converted.get(fromId);
                Node to = converted.get(h.to());
                if (from == null || to == null) {
                    continue; // the unsupported step has its own error
                }
                StepInfo fromInfo = steps.get(h.from());
                if (from instanceof Node.KafkaSource) {
                    diags.add(Diagnostic.error(h.from(), "No rows leave this Kafka consumer, because it has no result "
                            + "step. Set the result step of the consumer to a step of its sub-transformation"));
                    continue;
                }
                if (!fromId.equals(h.from()) && (from instanceof Node.Filter || from instanceof Node.Switch
                        || from instanceof Node.Sink)) {
                    diags.add(Diagnostic.error(h.from(), "The result step '" + fromId + "' of the consumer must be a "
                            + "step with one output"));
                    continue;
                }
                if (from instanceof Node.Sink) {
                    diags.add(Diagnostic.error(h.from(), "An output step with an outgoing hop is not supported"));
                    continue;
                }
                String fromPort = Edge.OUT;
                if (from instanceof Node.Filter) {
                    String trueTo = Xml.text(fromInfo.el(), "send_true_to", "").trim();
                    String falseTo = Xml.text(fromInfo.el(), "send_false_to", "").trim();
                    boolean isTrue = h.to().equals(trueTo);
                    boolean isFalse = h.to().equals(falseTo);
                    if (trueTo.isEmpty() && falseTo.isEmpty()) {
                        // No targets: Kettle sends the rows that match to the next steps and drops the others.
                        isTrue = true;
                    }
                    if (isTrue == isFalse) {
                        diags.add(Diagnostic.error(h.from(), "The hop to '" + h.to() + "' must be the 'send true' or "
                                + "'send false' target of the filter, and not both"));
                        continue;
                    }
                    fromPort = isTrue ? Edge.TRUE : Edge.FALSE;
                } else if (from instanceof Node.Switch sw) {
                    boolean isCase = sw.targets().contains(h.to());
                    boolean isDefault = h.to().equals(sw.defaultTarget());
                    if (isCase == isDefault) {
                        diags.add(Diagnostic.error(h.from(), isCase
                                ? "The step '" + h.to() + "' is both a case target and the default target, which "
                                + "would send it two inputs"
                                : "The hop to '" + h.to() + "' is not a case target or the default target of the "
                                + "switch"));
                        continue;
                    }
                    fromPort = isDefault ? Edge.DEFAULT : Edge.CASE_PREFIX + h.to();
                } else if (fanOut.getOrDefault(h.from(), 0) > 1 && fromInfo.distribute()) {
                    diags.add(Diagnostic.error(h.from(), "The step sends rows to several steps in 'distribute' mode, "
                            + "which splits the rows between them in an arbitrary way. Change it to 'copy'"));
                    continue;
                }
                String toPort = Edge.IN;
                if (to instanceof Node.Join) {
                    StepInfo joinInfo = steps.get(h.to());
                    String left = Xml.text(joinInfo.el(), "step1", "").trim();
                    String right = Xml.text(joinInfo.el(), "step2", "").trim();
                    if (h.from().equals(left) && !h.from().equals(right)) {
                        toPort = Edge.LEFT;
                    } else if (h.from().equals(right) && !h.from().equals(left)) {
                        toPort = Edge.RIGHT;
                    } else {
                        diags.add(Diagnostic.error(h.to(), "Cannot tell which join input the hop from '" + h.from()
                                + "' feeds. Set both input steps in the join"));
                        continue;
                    }
                } else if (to instanceof Node.StreamLookup) {
                    String lookupFrom = Xml.text(steps.get(h.to()).el(), "from", "").trim();
                    toPort = h.from().equals(lookupFrom) ? Edge.LOOKUP : Edge.IN;
                } else if (to instanceof Node.Append) {
                    StepInfo appendInfo = steps.get(h.to());
                    String head = Xml.text(appendInfo.el(), "head_name", "").trim();
                    String tail = Xml.text(appendInfo.el(), "tail_name", "").trim();
                    if (h.from().equals(head) && !h.from().equals(tail)) {
                        toPort = Edge.HEAD;
                    } else if (h.from().equals(tail) && !h.from().equals(head)) {
                        toPort = Edge.TAIL;
                    } else {
                        diags.add(Diagnostic.error(h.to(), "Cannot tell which input the hop from '" + h.from()
                                + "' is. Set both the head and the tail step"));
                        continue;
                    }
                } else if (fanIn.getOrDefault(h.to(), 0) > 1) {
                    diags.add(Diagnostic.error(h.to(), "The step has several incoming hops. Merging rows from "
                            + "several steps is not supported yet"));
                    continue;
                }
                edges.add(new Edge(fromId, fromPort, h.to(), toPort));
            }
            return edges;
        }
    }
}
