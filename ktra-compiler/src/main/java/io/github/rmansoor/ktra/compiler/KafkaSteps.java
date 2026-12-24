package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Node;
import org.w3c.dom.Element;
import org.w3c.dom.NamedNodeMap;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Kafka Consumer Input and Kafka Producer Output, on a broker given by its address. */
final class KafkaSteps {

    private static final Pattern SERVERS =
            Pattern.compile("[A-Za-z0-9._\\-]+:[0-9]{1,5}(,[A-Za-z0-9._\\-]+:[0-9]{1,5})*");
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._\\-]+");

    private KafkaSteps() {
    }

    /** The options of the step, or null after reporting an unsupported one. Only a few are understood. */
    private static Map<String, String> advanced(Ctx c, KtrCompiler.StepInfo s) {
        Map<String, String> out = new LinkedHashMap<>();
        Element adv = Xml.child(s.el(), "advancedConfig");
        boolean ok = true;
        if (adv != null) {
            for (Element e : childElements(adv)) {
                String key;
                String value;
                if (e.getTagName().equals("option")) {
                    NamedNodeMap a = e.getAttributes();
                    key = a.getNamedItem("property") == null ? "" : a.getNamedItem("property").getTextContent();
                    value = a.getNamedItem("value") == null ? "" : a.getNamedItem("value").getTextContent();
                } else {
                    key = e.getTagName();
                    value = e.getTextContent();
                }
                value = c.vars.apply(value);
                boolean allowed = (key.equals("auto.offset.reset")
                        && (value.equals("earliest") || value.equals("latest")))
                        || (key.equals("security.protocol") && value.equals("PLAINTEXT"));
                if (!allowed) {
                    c.error(s.name(), "The Kafka option '" + key + "' is not supported. Only auto.offset.reset "
                            + "(earliest or latest) and security.protocol=PLAINTEXT are. Encrypted and logged-in "
                            + "connections are not supported yet");
                    ok = false;
                }
                out.put(key, value);
            }
        }
        return ok ? out : null;
    }

    private static List<Element> childElements(Element parent) {
        List<Element> out = new ArrayList<>();
        for (org.w3c.dom.Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element e) {
                out.add(e);
            }
        }
        return out;
    }

    /** The broker address, or null after reporting why it cannot be used. */
    private static String servers(Ctx c, KtrCompiler.StepInfo s) {
        String type = Xml.text(s.el(), "connectionType", "DIRECT").trim();
        if (!type.equalsIgnoreCase("DIRECT")) {
            c.error(s.name(), "A named cluster connection is not supported. Use a direct connection with the broker "
                    + "address, such as host:9092");
            return null;
        }
        String servers = c.text(s.el(), "directBootstrapServers", "").trim();
        if (!SERVERS.matcher(servers).matches()) {
            c.error(s.name(), "The broker address '" + servers + "' must look like host:9092, or several of them "
                    + "separated by commas");
            return null;
        }
        return servers;
    }

    static Node consumer(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        String servers = servers(c, s);
        Map<String, String> options = advanced(c, s);
        boolean ok = servers != null && options != null;
        List<String> topics = new ArrayList<>();
        for (Element t : Xml.children(el, "topic")) {
            String name = c.vars.apply(t.getTextContent()).trim();
            if (!NAME.matcher(name).matches()) {
                c.error(s.name(), "The topic name '" + name + "' is not valid");
                ok = false;
            } else {
                topics.add(name);
            }
        }
        if (topics.isEmpty() && ok) {
            c.error(s.name(), "No topic");
            ok = false;
        }
        String group = c.text(el, "consumerGroup", "").trim();
        if (!NAME.matcher(group).matches()) {
            c.error(s.name(), "The consumer group '" + group + "' is not valid");
            ok = false;
        }
        List<Node.KafkaField> fields = new ArrayList<>();
        for (Element f : Xml.children(el, "OutputField")) {
            String kafkaName = f.getAttribute("kafkaName").trim().toUpperCase(Locale.ROOT);
            try {
                Node.KafkaColumn column = Node.KafkaColumn.valueOf(kafkaName);
                fields.add(new Node.KafkaField(f.getTextContent().trim(), column,
                        DataType.fromKettle(f.getAttribute("type"))));
            } catch (IllegalArgumentException e) {
                c.error(s.name(), "The output field '" + f.getTextContent().trim() + "' (" + f.getAttribute("kafkaName")
                        + ", " + f.getAttribute("type") + ") is not supported. Binary keys and messages are not");
                ok = false;
            }
        }
        if (Xml.isBlank(Xml.text(el, "batchSize")) && Xml.isBlank(Xml.text(el, "batchDuration"))) {
            c.info(s.name(), "A Kafka consumer in Kettle runs its sub-transformation on batches. Here the rows flow "
                    + "on continuously, so the batch size and duration do not apply");
        } else {
            c.info(s.name(), "The batch size and duration are ignored: the rows flow on continuously");
        }
        if (!ok) {
            return null;
        }
        return new Node.KafkaSource(s.name(), servers, topics, group, options.get("auto.offset.reset"), fields);
    }

    static Node producer(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        String servers = servers(c, s);
        Map<String, String> options = advanced(c, s);
        boolean ok = servers != null && options != null;
        String topic = c.text(el, "topic", "").trim();
        if (!NAME.matcher(topic).matches()) {
            c.error(s.name(), "The topic name '" + topic + "' is not valid");
            ok = false;
        }
        String key = c.text(el, "keyField", "").trim();
        String message = c.text(el, "messageField", "").trim();
        if (message.isEmpty()) {
            c.error(s.name(), "No message field");
            ok = false;
        }
        return ok ? new Node.KafkaSink(s.name(), servers, topic, key.isEmpty() ? null : key, message) : null;
    }
}
