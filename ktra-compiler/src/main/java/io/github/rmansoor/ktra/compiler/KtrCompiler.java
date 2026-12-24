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
            return compile(in, ktr.getFileName().toString().replaceFirst("\\.ktr$", ""), parameters, options);
        }
    }

    public static CompileResult compile(InputStream in, String fallbackName, Map<String, String> parameters) {
        return compile(in, fallbackName, parameters, CompileOptions.defaults());
    }

    /** The Table Input steps of a file, with their queries and connections. */
    public static List<TableInputRef> tableInputs(Path ktr, Map<String, String> parameters) throws IOException {
        try (InputStream in = Files.newInputStream(ktr)) {
            return TableSteps.scan(Xml.parse(in).getDocumentElement(), parameters);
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
        return new Run(doc.getDocumentElement(), fallbackName, parameters, options).execute();
    }

    /** A step as read from the file. */
    record StepInfo(String name, String type, Element el, boolean distribute) {
    }

    private static final class Run {
        private final Element root;
        private final String fallbackName;
        private final Map<String, String> parameters;
        private final List<Diagnostic> diags = new ArrayList<>();
        private final Map<String, StepInfo> steps = new LinkedHashMap<>();
        private final CompileOptions options;
        private Vars vars;

        Run(Element root, String fallbackName, Map<String, String> parameters, CompileOptions options) {
            this.root = root;
            this.fallbackName = fallbackName;
            this.parameters = parameters;
            this.options = options;
        }

        CompileResult execute() {
            if (!"transformation".equals(root.getTagName())) {
                diags.add(Diagnostic.error(null, "The file is not a transformation (root element <"
                        + root.getTagName() + ">)"));
                return new CompileResult(null, diags);
            }
            Map<String, String> values = new HashMap<>();
            Element params = Xml.child(root, "parameters");
            for (Element p : Xml.children(params, "parameter")) {
                String name = Xml.text(p, "name");
                String dflt = Xml.text(p, "default_value");
                if (!Xml.isBlank(name) && dflt != null) {
                    values.put(name, dflt);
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
                steps.put(stepName, new StepInfo(stepName, type, s, !"N".equalsIgnoreCase(
                        Xml.text(s, "distribute", "Y").trim())));
            }

            Steps converter = new Steps(vars, diags, steps, options, TableSteps.connections(root));
            List<Node> nodes = new ArrayList<>();
            Map<String, Node> converted = new HashMap<>();
            for (StepInfo s : steps.values()) {
                Node n = converter.convert(s);
                if (n != null) {
                    nodes.add(n);
                    converted.put(s.name(), n);
                }
            }

            List<Edge> edges = buildEdges(converted);
            for (String v : vars.unresolved()) {
                diags.add(Diagnostic.warn(null, "Variable '" + v + "' is not defined and was left as written. "
                        + "Pass it with a parameter"));
            }

            if (diags.stream().anyMatch(d -> d.severity() == Diagnostic.Severity.ERROR)) {
                return new CompileResult(null, diags);
            }
            Plan plan = new Plan(Plan.CURRENT_VERSION, name, nodes, edges);
            try {
                SchemaInference.infer(plan);
            } catch (PlanException e) {
                diags.add(Diagnostic.error(null, e.getMessage()));
                return new CompileResult(null, diags);
            }
            return new CompileResult(plan, diags);
        }

        private record Hop(String from, String to) {
        }

        private List<Edge> buildEdges(Map<String, Node> converted) {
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
                Node from = converted.get(h.from());
                Node to = converted.get(h.to());
                if (from == null || to == null) {
                    continue; // the unsupported step has its own error
                }
                StepInfo fromInfo = steps.get(h.from());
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
                edges.add(new Edge(h.from(), fromPort, h.to(), toPort));
            }
            return edges;
        }
    }
}
