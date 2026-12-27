// SPDX-License-Identifier: Apache-2.0
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.plugins.PluginInterface;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.w3c.dom.Element;
import org.w3c.dom.Node;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.ByteArrayInputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Adds to each step of a .ktr the top-level elements that Kettle writes for a new step of that type and that the file
 * does not have, with Kettle's own default values. Elements the file has are not changed. Run by
 * scripts/kettle-defaults.sh with the classes of a PDI install.
 */
public class FillKettleDefaults {

    private static final Pattern STEP = Pattern.compile("(?s)\n  <step>.*?\n  </step>");

    public static void main(String[] args) throws Exception {
        KettleEnvironment.init(false);
        PluginRegistry registry = PluginRegistry.getInstance();
        for (String file : args) {
            Path p = Path.of(file);
            String text = Files.readString(p, StandardCharsets.UTF_8);
            StringBuilder out = new StringBuilder();
            Matcher m = STEP.matcher(text);
            int added = 0;
            while (m.find()) {
                String block = m.group();
                Element step = parse(block.strip());
                String type = childText(step, "type");
                PluginInterface plugin = registry.findPluginWithId(StepPluginType.class, type);
                if (plugin == null) {
                    System.out.println(file + ": no Kettle plugin for step type " + type + ", left as it is");
                    m.appendReplacement(out, Matcher.quoteReplacement(block));
                    continue;
                }
                StepMetaInterface meta = (StepMetaInterface) registry.loadClass(plugin);
                meta.setDefault();
                // As in Spoon: a step belongs to a step and a transformation, which some steps need to write XML.
                StepMeta parent = new StepMeta(type, childText(step, "name"), meta);
                parent.setParentTransMeta(new TransMeta());
                meta.setParentStepMeta(parent);
                Element defaults;
                try {
                    defaults = parse("<step>" + meta.getXML() + "</step>");
                } catch (Exception | LinkageError e) {
                    System.out.println(file + ": cannot write a default " + type + " step (" + e + "), left as it is");
                    m.appendReplacement(out, Matcher.quoteReplacement(block));
                    continue;
                }
                Set<String> present = new HashSet<>();
                for (Node n = step.getFirstChild(); n != null; n = n.getNextSibling()) {
                    if (n instanceof Element e) {
                        present.add(e.getTagName());
                    }
                }
                List<String> missing = new ArrayList<>();
                for (Node n = defaults.getFirstChild(); n != null; n = n.getNextSibling()) {
                    if (n instanceof Element e && present.add(e.getTagName())) {
                        missing.add("    " + serialize(e));
                    }
                }
                added += missing.size();
                String insert = missing.isEmpty() ? "" : String.join("\n", missing) + "\n";
                int gui = block.indexOf("\n    <GUI>");
                String filled = gui < 0 ? block.replace("\n  </step>", "\n" + insert + "  </step>")
                        : block.substring(0, gui + 1) + insert + block.substring(gui + 1);
                m.appendReplacement(out, Matcher.quoteReplacement(filled));
            }
            m.appendTail(out);
            Files.writeString(p, out.toString(), StandardCharsets.UTF_8);
            System.out.println(file + ": added " + added + " element(s)");
        }
    }

    private static Element parse(String xml) throws Exception {
        return DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))).getDocumentElement();
    }

    private static String childText(Element e, String name) {
        for (Node n = e.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element c && c.getTagName().equals(name)) {
                return c.getTextContent().trim();
            }
        }
        return "";
    }

    private static String serialize(Element e) throws Exception {
        var t = TransformerFactory.newInstance().newTransformer();
        t.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "yes");
        StringWriter w = new StringWriter();
        t.transform(new DOMSource(e), new StreamResult(w));
        return w.toString().trim();
    }
}
