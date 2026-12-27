// SPDX-License-Identifier: Apache-2.0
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
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Kafka Consumer Input and Kafka Producer Output, on a broker given by its address. */
final class KafkaSteps {

    private static final Pattern SERVERS =
            Pattern.compile("[A-Za-z0-9._\\-]+:[0-9]{1,5}(,[A-Za-z0-9._\\-]+:[0-9]{1,5})*");
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._\\-]+");

    private KafkaSteps() {
    }

    /** The advanced options of a step, as read: offset reset and security settings. */
    private record Options(String offsetReset, Node.KafkaSecurity security) {
    }

    private static final Set<String> PROTOCOLS = Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final Set<String> MECHANISMS = Set.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");
    private static final Set<String> STORE_TYPES = Set.of("JKS", "PKCS12");
    /** Options whose value is a password, so it must be a variable that names a secret. */
    private static final Set<String> PASSWORDS = Set.of("ssl.truststore.password", "ssl.keystore.password",
            "ssl.key.password");
    private static final Set<String> LOCATIONS = Set.of("ssl.truststore.location", "ssl.keystore.location");
    private static final String SUPPORTED = "auto.offset.reset, isolation.level (consumer), security.protocol, "
            + "sasl.mechanism, sasl.jaas.config, ssl.truststore.location, ssl.truststore.type, "
            + "ssl.truststore.password, ssl.keystore.location, ssl.keystore.type, ssl.keystore.password, "
            + "ssl.key.password, ssl.endpoint.identification.algorithm";
    /** A whole value that is one variable: ${NAME} or %%NAME%%. */
    private static final Pattern SECRET_REF = Pattern.compile("\\$\\{([A-Za-z0-9_.\\-]+)}|%%([A-Za-z0-9_.\\-]+)%%");
    private static final Pattern JAAS = Pattern.compile("\\s*([A-Za-z0-9_.$]+)\\s+required((?:\\s+[A-Za-z0-9_.]+\\s*=\\s*"
            + "\"(?:[^\"\\\\]|\\\\.)*\")*)\\s*;\\s*", Pattern.DOTALL);
    private static final Pattern JAAS_OPTION = Pattern.compile("([A-Za-z0-9_.]+)\\s*=\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");

    /**
     * The options of the step, or null after reporting a problem. Passwords are never read from the transformation:
     * each must be a variable, such as ${KAFKA_PASSWORD}, and the variable names a secret that is given at run time.
     */
    private static Options advanced(Ctx c, KtrCompiler.StepInfo s, boolean consumer) {
        Map<String, String> raw = new LinkedHashMap<>();
        Element adv = Xml.child(s.el(), "advancedConfig");
        if (adv != null) {
            for (Element e : childElements(adv)) {
                if (e.getTagName().equals("option")) {
                    NamedNodeMap a = e.getAttributes();
                    raw.put(a.getNamedItem("property") == null ? "" : a.getNamedItem("property").getTextContent(),
                            a.getNamedItem("value") == null ? "" : a.getNamedItem("value").getTextContent());
                } else {
                    raw.put(e.getTagName(), e.getTextContent());
                }
            }
        }
        boolean ok = true;
        String offsetReset = null;
        Map<String, String> props = new LinkedHashMap<>();
        Map<String, String> secretProps = new LinkedHashMap<>();
        String user = null;
        String passwordSecret = null;
        String jaasModule = null;
        for (Map.Entry<String, String> e : raw.entrySet()) {
            String key = e.getKey().trim();
            String value = c.vars.apply(e.getValue()).trim();
            switch (key) {
                case "auto.offset.reset" -> {
                    if (value.equals("earliest") || value.equals("latest")) {
                        offsetReset = value;
                    } else {
                        ok = bad(c, s, "auto.offset.reset must be earliest or latest, not '" + value + "'");
                    }
                }
                case "isolation.level" -> {
                    if (!consumer) {
                        ok = bad(c, s, "isolation.level is an option of Kafka Consumer Input only");
                    } else if (value.equals("read_committed") || value.equals("read_uncommitted")) {
                        props.put(key, value);
                    } else {
                        ok = bad(c, s, "isolation.level must be read_committed or read_uncommitted");
                    }
                }
                case "security.protocol" -> {
                    String v = value.toUpperCase(Locale.ROOT);
                    if (PROTOCOLS.contains(v)) {
                        props.put(key, v);
                    } else {
                        ok = bad(c, s, "security.protocol must be one of " + new TreeSet<>(PROTOCOLS) + ", not '"
                                + value + "'");
                    }
                }
                case "sasl.mechanism" -> {
                    String v = value.toUpperCase(Locale.ROOT);
                    if (MECHANISMS.contains(v)) {
                        props.put(key, v);
                    } else {
                        ok = bad(c, s, "sasl.mechanism must be one of " + new TreeSet<>(MECHANISMS) + ", not '"
                                + value + "'. Kerberos (GSSAPI) and OAUTHBEARER are not supported");
                    }
                }
                case "sasl.jaas.config" -> {
                    // Read before variables are put in, so that the password stays a reference.
                    Matcher m = JAAS.matcher(e.getValue());
                    if (!m.matches()) {
                        ok = bad(c, s, "sasl.jaas.config must look like: org.apache.kafka.common.security.plain."
                                + "PlainLoginModule required username=\"NAME\" password=\"${KAFKA_PASSWORD}\";");
                        break;
                    }
                    String module = m.group(1);
                    if (module.equals("PlainLoginModule") || module.endsWith(".security.plain.PlainLoginModule")) {
                        jaasModule = "PLAIN";
                    } else if (module.equals("ScramLoginModule")
                            || module.endsWith(".security.scram.ScramLoginModule")) {
                        jaasModule = "SCRAM";
                    } else {
                        ok = bad(c, s, "The login module " + module + " is not supported. Use PlainLoginModule or "
                                + "ScramLoginModule");
                        break;
                    }
                    Matcher o = JAAS_OPTION.matcher(m.group(2));
                    while (o.find()) {
                        String v = o.group(2).replaceAll("\\\\(.)", "$1");
                        switch (o.group(1)) {
                            case "username" -> user = c.vars.apply(v);
                            case "password" -> {
                                passwordSecret = secretName(c, s, "the password in sasl.jaas.config", v);
                                ok &= passwordSecret != null;
                            }
                            default -> ok = bad(c, s, "The sasl.jaas.config option '" + o.group(1)
                                    + "' is not supported. Only username and password are");
                        }
                    }
                    if (user == null || user.isBlank() || passwordSecret == null) {
                        ok = ok && bad(c, s, "sasl.jaas.config needs a username and a password");
                    }
                }
                case "ssl.truststore.type", "ssl.keystore.type" -> {
                    String v = value.toUpperCase(Locale.ROOT);
                    if (STORE_TYPES.contains(v)) {
                        props.put(key, v);
                    } else {
                        ok = bad(c, s, key + " must be JKS or PKCS12, not '" + value + "'");
                    }
                }
                case "ssl.endpoint.identification.algorithm" -> {
                    if (value.isEmpty() || value.equalsIgnoreCase("https")) {
                        props.put(key, value.toLowerCase(Locale.ROOT));
                    } else {
                        ok = bad(c, s, key + " must be https, or empty to turn the host name check off");
                    }
                }
                default -> {
                    if (LOCATIONS.contains(key)) {
                        if (value.isEmpty()) {
                            ok = bad(c, s, key + " is empty");
                        } else {
                            props.put(key, value);
                        }
                    } else if (PASSWORDS.contains(key)) {
                        String name = secretName(c, s, key, e.getValue());
                        if (name == null) {
                            ok = false;
                        } else {
                            secretProps.put(key, name);
                        }
                    } else {
                        ok = bad(c, s, "The Kafka option '" + key + "' is not supported. Supported: " + SUPPORTED);
                    }
                }
            }
        }
        String protocol = props.getOrDefault("security.protocol", "PLAINTEXT");
        boolean sasl = protocol.startsWith("SASL_");
        boolean tls = protocol.equals("SSL") || protocol.equals("SASL_SSL");
        String mechanism = props.get("sasl.mechanism");
        if (ok && sasl && (mechanism == null || jaasModule == null)) {
            ok = bad(c, s, "security.protocol " + protocol + " needs sasl.mechanism and sasl.jaas.config");
        }
        if (ok && !sasl && (mechanism != null || jaasModule != null)) {
            ok = bad(c, s, "sasl.mechanism and sasl.jaas.config need security.protocol SASL_SSL or SASL_PLAINTEXT");
        }
        if (ok && sasl && !mechanism.startsWith(jaasModule)) {
            ok = bad(c, s, "sasl.mechanism " + mechanism + " needs the "
                    + (mechanism.equals("PLAIN") ? "PlainLoginModule" : "ScramLoginModule") + " in sasl.jaas.config");
        }
        boolean anySsl = props.keySet().stream().anyMatch(k -> k.startsWith("ssl."))
                || secretProps.keySet().stream().anyMatch(k -> k.startsWith("ssl."));
        if (ok && anySsl && !tls) {
            ok = bad(c, s, "The ssl. options need security.protocol SSL or SASL_SSL");
        }
        if (ok && props.containsKey("ssl.keystore.location") && !secretProps.containsKey("ssl.keystore.password")) {
            ok = bad(c, s, "ssl.keystore.location needs ssl.keystore.password");
        }
        if (ok && protocol.equals("SASL_PLAINTEXT")) {
            c.warn(s.name(), "security.protocol SASL_PLAINTEXT sends the password without encryption. Use SASL_SSL");
        }
        if (!ok) {
            return null;
        }
        Node.KafkaSecurity security = props.isEmpty() && secretProps.isEmpty() && user == null
                ? Node.KafkaSecurity.NONE : new Node.KafkaSecurity(props, secretProps, user, passwordSecret);
        return new Options(offsetReset, security);
    }

    private static boolean bad(Ctx c, KtrCompiler.StepInfo s, String message) {
        c.error(s.name(), message);
        return false;
    }

    /**
     * The name of the secret in a password value, which must be one variable, or null after reporting why not. A
     * parameter with that name is not used: a password is only taken from a secret reference.
     */
    private static String secretName(Ctx c, KtrCompiler.StepInfo s, String what, String rawValue) {
        String v = rawValue == null ? "" : rawValue.trim();
        Matcher m = SECRET_REF.matcher(v);
        if (!m.matches()) {
            String why = v.startsWith("Encrypted ") ? " An encrypted Kettle password cannot be used either." : "";
            c.error(s.name(), "The value of " + what + " must be a variable, such as ${KAFKA_PASSWORD}, and not the "
                    + "password itself." + why + " Classic Kettle reads the variable from kettle.properties; ktra "
                    + "reads it from a secret reference: --secret KAFKA_PASSWORD=env:NAME or file:/path");
            return null;
        }
        String name = m.group(1) != null ? m.group(1) : m.group(2);
        if (c.vars.has(name)) {
            c.info(s.name(), name + " is a password, so its value is taken from --secret " + name + "=..., not from "
                    + "the parameters");
        }
        return name;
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
        Options options = advanced(c, s, true);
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
        return new Node.KafkaSource(s.name(), servers, topics, group, options.offsetReset(), fields,
                options.security());
    }

    static Node producer(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        String servers = servers(c, s);
        Options options = advanced(c, s, false);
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
        return ok ? new Node.KafkaSink(s.name(), servers, topic, key.isEmpty() ? null : key, message,
                options.security()) : null;
    }
}
