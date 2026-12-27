// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

/** Small, safe XML helpers. DOCTYPE and external entities are refused, so a hostile file cannot read local files. */
final class Xml {

    private Xml() {
    }

    /**
     * Elements the compiler has read, while a compile runs. Whatever a step has and nothing read is a setting that
     * ktra does not know, and so does not apply: {@link KtrCompiler} reports it. One set per compile; a
     * sub-transformation compiled inside another pushes its own.
     */
    private static final ThreadLocal<java.util.ArrayDeque<java.util.Set<Element>>> TRACK =
            ThreadLocal.withInitial(java.util.ArrayDeque::new);

    static java.util.Set<Element> pushTracking() {
        java.util.Set<Element> s = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        TRACK.get().push(s);
        return s;
    }

    static void popTracking() {
        TRACK.get().pop();
    }

    private static void touch(Element e) {
        java.util.Set<Element> s = TRACK.get().peek();
        if (s != null) {
            s.add(e);
        }
    }

    static Document parse(InputStream in) throws Exception {
        DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
        f.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        f.setFeature("http://xml.org/sax/features/external-general-entities", false);
        f.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        f.setXIncludeAware(false);
        f.setExpandEntityReferences(false);
        DocumentBuilder b = f.newDocumentBuilder();
        return b.parse(new InputSource(in));
    }

    static List<Element> children(Element parent, String name) {
        List<Element> out = new ArrayList<>();
        if (parent == null) {
            return out;
        }
        NodeList nodes = parent.getChildNodes();
        for (int i = 0; i < nodes.getLength(); i++) {
            Node n = nodes.item(i);
            if (n instanceof Element e && e.getTagName().equals(name)) {
                touch(e);
                out.add(e);
            }
        }
        return out;
    }

    static Element child(Element parent, String name) {
        List<Element> all = children(parent, name);
        return all.isEmpty() ? null : all.get(0);
    }

    /** Text of a direct child, or null when the child is absent. An empty child gives "". */
    static String text(Element parent, String name) {
        Element c = child(parent, name);
        return c == null ? null : c.getTextContent();
    }

    static String text(Element parent, String name, String dflt) {
        String t = text(parent, name);
        return t == null ? dflt : t;
    }

    static boolean yes(Element parent, String name) {
        String t = text(parent, name);
        return t != null && t.trim().equalsIgnoreCase("Y");
    }

    /** A flag that is true for Y, yes or true in any case, as some Kettle steps read it. Missing is false. */
    static boolean flag(Element parent, String name) {
        String t = text(parent, name);
        return t != null && (t.trim().equalsIgnoreCase("Y") || t.trim().equalsIgnoreCase("yes")
                || t.trim().equalsIgnoreCase("true"));
    }

    static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
