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
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * Writes, for every step type of a PDI install, the value Kettle gives each setting of a new step, as lines of
 * "TYPE TAB path TAB value". ktra's compiler uses the file to tell a setting it does not read and that is still at its
 * default (nothing to report) from one that was changed (a result that may differ). Run by
 * scripts/kettle-step-defaults.sh with the classes of a PDI install.
 */
public class DumpKettleDefaults {

    public static void main(String[] args) throws Exception {
        KettleEnvironment.init(false);
        PluginRegistry registry = PluginRegistry.getInstance();
        TreeSet<String> lines = new TreeSet<>();
        int types = 0;
        int failed = 0;
        for (PluginInterface plugin : registry.getPlugins(StepPluginType.class)) {
            String id = plugin.getIds()[0];
            try {
                StepMetaInterface meta = (StepMetaInterface) registry.loadClass(plugin);
                meta.setDefault();
                StepMeta parent = new StepMeta(id, "default", meta);
                parent.setParentTransMeta(new TransMeta());
                meta.setParentStepMeta(parent);
                Element step = DocumentBuilderFactory.newInstance().newDocumentBuilder()
                        .parse(new ByteArrayInputStream(("<step>" + meta.getXML() + "</step>")
                                .getBytes(StandardCharsets.UTF_8))).getDocumentElement();
                leaves(id, step, "", lines);
                types++;
            } catch (Exception | LinkageError e) {
                failed++;
            }
        }
        Files.writeString(Path.of(args[0]), String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
        System.out.println(types + " step types, " + failed + " could not be written as a default step, "
                + lines.size() + " settings -> " + args[0]);
    }

    /** Leaf elements with their path from the step. Elements that repeat are skipped: they are lists of fields. */
    private static void leaves(String type, Element e, String path, TreeSet<String> out) {
        List<Element> children = new ArrayList<>();
        for (Node n = e.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element c) {
                children.add(c);
            }
        }
        for (Element c : children) {
            long same = children.stream().filter(x -> x.getTagName().equals(c.getTagName())).count();
            if (same > 1) {
                continue;
            }
            boolean leaf = true;
            for (Node n = c.getFirstChild(); n != null; n = n.getNextSibling()) {
                if (n instanceof Element) {
                    leaf = false;
                    break;
                }
            }
            if (leaf) {
                out.add(type + "\t" + path + c.getTagName() + "\t" + c.getTextContent().trim().replace('\n', ' '));
            } else {
                leaves(type, c, path + c.getTagName() + "/", out);
            }
        }
    }
}
