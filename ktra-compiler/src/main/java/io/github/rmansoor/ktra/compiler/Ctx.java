// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.Diagnostic;
import org.w3c.dom.Element;

import java.util.List;
import java.util.Map;

/** Shared state and helpers for the step converters. */
final class Ctx {

    final Vars vars;
    final List<Diagnostic> diags;
    final Map<String, KtrCompiler.StepInfo> steps;
    final CompileOptions options;
    final Map<String, Conn> connections;

    /** A database connection of the transformation. Only the type and host are used. */
    record Conn(String name, String type, String server) {
    }

    Ctx(Vars vars, List<Diagnostic> diags, Map<String, KtrCompiler.StepInfo> steps, CompileOptions options,
        Map<String, Conn> connections) {
        this.vars = vars;
        this.diags = diags;
        this.steps = steps;
        this.options = options;
        this.connections = connections;
    }

    void error(String step, String message) {
        diags.add(Diagnostic.error(step, message));
    }

    void warn(String step, String message) {
        diags.add(Diagnostic.warn(step, message));
    }

    void info(String step, String message) {
        diags.add(Diagnostic.info(step, message));
    }

    /** Text of a child with variables substituted; null when absent. */
    String text(Element parent, String name) {
        return vars.apply(Xml.text(parent, name));
    }

    String text(Element parent, String name, String dflt) {
        String t = text(parent, name);
        return t == null ? dflt : t;
    }

    /** The type of the step that feeds this one, or null when there is not exactly one. */
    String upstreamType(String stepName) {
        return upstreamType(stepName, null);
    }

    String upstreamType(String stepName, String onlyFrom) {
        Element order = Xml.child(rootOf(steps.get(stepName).el()), "order");
        String found = null;
        int count = 0;
        for (Element h : Xml.children(order, "hop")) {
            if (stepName.equals(Xml.text(h, "to", "").trim())) {
                String from = Xml.text(h, "from", "").trim();
                if (onlyFrom == null || onlyFrom.equals(from)) {
                    count++;
                    KtrCompiler.StepInfo info = steps.get(from);
                    found = info == null ? null : info.type();
                }
            }
        }
        return count == 1 ? found : null;
    }

    private static Element rootOf(Element e) {
        return e.getOwnerDocument().getDocumentElement();
    }
}
