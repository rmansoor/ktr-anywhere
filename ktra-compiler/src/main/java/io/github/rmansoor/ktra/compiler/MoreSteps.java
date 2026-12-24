package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Node;
import org.w3c.dom.Element;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Dummy, Add Constants, If Null, Value Mapper, String Operations, Replace in String and Append Streams. */
final class MoreSteps {

    private MoreSteps() {
    }

    /** Dummy passes every row on. */
    static Node dummy(Ctx c, KtrCompiler.StepInfo s) {
        return new Node.Select(s.name(), List.of(), List.of(), true);
    }

    static Node append(Ctx c, KtrCompiler.StepInfo s) {
        return new Node.Append(s.name());
    }

    static Node constant(Ctx c, KtrCompiler.StepInfo s) {
        List<Node.Calc> calcs = new ArrayList<>();
        boolean ok = true;
        for (Element f : Xml.children(Xml.child(s.el(), "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            DataType type = DataType.fromKettle(Xml.text(f, "type", "String"));
            String value = c.text(f, "nullif");
            boolean emptyString = Xml.yes(f, "set_empty_string");
            String dec = Xml.text(f, "decimal", "");
            if ((type == DataType.NUMBER || type == DataType.BIGNUMBER) && !dec.isEmpty() && !dec.equals(".")) {
                c.error(s.name(), "Field '" + name + "': decimal symbol '" + dec + "' is not supported");
                ok = false;
                continue;
            }
            String text;
            if (Xml.isBlank(value)) {
                if (emptyString && type != DataType.STRING) {
                    c.error(s.name(), "Field '" + name + "': 'set empty string' only works for text fields");
                    ok = false;
                    continue;
                }
                text = emptyString ? "" : null;
            } else {
                text = value;
            }
            if (type == DataType.DATE) {
                c.error(s.name(), "Field '" + name + "': date constants are not supported yet");
                ok = false;
                continue;
            }
            if (text != null && !validConstant(type, text)) {
                c.error(s.name(), "Field '" + name + "': '" + text + "' is not a valid " + type + " value");
                ok = false;
                continue;
            }
            calcs.add(new Node.Calc(name, new Expr.Lit(type, text), type, false));
        }
        return ok ? new Node.Calculator(s.name(), calcs) : null;
    }

    private static boolean validConstant(DataType type, String text) {
        try {
            switch (type) {
                case INTEGER -> Long.parseLong(text.trim());
                case NUMBER -> Double.parseDouble(text.trim());
                case BIGNUMBER -> new java.math.BigDecimal(text.trim());
                case BOOLEAN -> {
                    return text.trim().matches("(?i)y|n|yes|no|true|false|1|0");
                }
                default -> {
                }
            }
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    static Node ifNull(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        if (!Xml.yes(el, "selectFields")) {
            c.error(s.name(), "Only 'Fields' mode is supported. 'Value types' and 'all fields' modes are not");
            return null;
        }
        List<Node.RewriteOp> ops = new ArrayList<>();
        boolean ok = true;
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            String value = c.text(f, "value");
            if (Xml.yes(f, "set_empty_string")) {
                c.error(s.name(), "Field '" + name + "': 'Set empty string' is not supported");
                ok = false;
            } else if (Xml.isBlank(value)) {
                c.error(s.name(), "Field '" + name + "': there is no replacement value");
                ok = false;
            } else {
                if (!Xml.isBlank(Xml.text(f, "mask"))) {
                    c.warn(s.name(), "Field '" + name + "': the conversion mask is ignored");
                }
                ops.add(new Node.FillNull(name, value));
            }
        }
        if (ops.isEmpty() && ok) {
            c.error(s.name(), "No fields");
            ok = false;
        }
        return ok ? new Node.Rewrite(s.name(), ops) : null;
    }

    static Node valueMapper(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        String field = Xml.text(el, "field_to_use", "").trim();
        String target = Xml.text(el, "target_field", "").trim();
        String dflt = c.text(el, "non_match_default");
        List<Node.ValueMapping> maps = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            maps.add(new Node.ValueMapping(c.text(f, "source_value", ""), c.text(f, "target_value", "")));
        }
        if (field.isEmpty()) {
            c.error(s.name(), "No field to use");
            return null;
        }
        long empties = maps.stream().filter(m -> m.source().isEmpty()).count();
        if (empties > 1) {
            c.error(s.name(), "Only one empty source value is allowed");
            return null;
        }
        return new Node.Rewrite(s.name(), List.of(new Node.MapValues(field, target.isEmpty() ? null : target, maps,
                Xml.isBlank(dflt) ? null : dflt)));
    }

    static Node stringOperations(Ctx c, KtrCompiler.StepInfo s) {
        List<Node.RewriteOp> ops = new ArrayList<>();
        boolean ok = true;
        for (Element f : Xml.children(Xml.child(s.el(), "fields"), "field")) {
            String in = Xml.text(f, "in_stream_name", "").trim();
            String out = Xml.text(f, "out_stream_name", "").trim();
            String[][] unsupported = {{"padding_type", "none"}, {"init_cap", "no"}, {"mask_xml", "none"},
                    {"digits", "none"}, {"remove_special_characters", "none"}};
            for (String[] u : unsupported) {
                String v = Xml.text(f, u[0], u[1]).trim().toLowerCase(Locale.ROOT);
                if (!v.isEmpty() && !v.equals(u[1]) && !v.equals("n")) {
                    c.error(s.name(), "Field '" + in + "': the option '" + u[0] + "' (" + v + ") is not supported");
                    ok = false;
                }
            }
            Node.Trim trim = switch (Xml.text(f, "trim_type", "none").trim().toLowerCase(Locale.ROOT)) {
                case "left" -> Node.Trim.LEFT;
                case "right" -> Node.Trim.RIGHT;
                case "both" -> Node.Trim.BOTH;
                default -> Node.Trim.NONE;
            };
            Node.CaseMode mode = switch (Xml.text(f, "lower_upper", "none").trim().toLowerCase(Locale.ROOT)) {
                case "lower" -> Node.CaseMode.LOWER;
                case "upper" -> Node.CaseMode.UPPER;
                default -> Node.CaseMode.NONE;
            };
            ops.add(new Node.StringFn(in, out.isEmpty() ? null : out, trim, mode));
        }
        if (ops.isEmpty() && ok) {
            c.error(s.name(), "No fields");
            ok = false;
        }
        if (ok && Xml.children(Xml.child(s.el(), "fields"), "field").stream()
                .anyMatch(f -> Xml.text(f, "trim_type", "none").trim().equalsIgnoreCase("none")
                        && Xml.text(f, "lower_upper", "none").trim().equalsIgnoreCase("none"))) {
            c.info(s.name(), "A field with no trim and no case change is copied unchanged");
        }
        c.info(s.name(), "Trim removes spaces. Other white space such as tabs is kept");
        return ok ? new Node.Rewrite(s.name(), ops) : null;
    }

    static Node replaceString(Ctx c, KtrCompiler.StepInfo s) {
        List<Node.RewriteOp> ops = new ArrayList<>();
        boolean ok = true;
        for (Element f : Xml.children(Xml.child(s.el(), "fields"), "field")) {
            String in = Xml.text(f, "in_stream_name", "").trim();
            String out = Xml.text(f, "out_stream_name", "").trim();
            String search = c.text(f, "replace_string", "");
            String by = c.text(f, "replace_by_string", "");
            boolean regex = Xml.yes(f, "use_regex");
            if (Xml.isBlank(Xml.text(f, "case_sensitive")) ? false : !Xml.yes(f, "case_sensitive")) {
                c.error(s.name(), "Field '" + in + "': case-insensitive replacement is not supported");
                ok = false;
            }
            if (Xml.yes(f, "whole_word")) {
                c.error(s.name(), "Field '" + in + "': 'whole word' is not supported");
                ok = false;
            }
            if (!Xml.isBlank(Xml.text(f, "replace_field_by_string"))) {
                c.error(s.name(), "Field '" + in + "': replacing by the value of a field is not supported");
                ok = false;
            }
            if (search.isEmpty()) {
                c.error(s.name(), "Field '" + in + "': the text to search is empty");
                ok = false;
            }
            if (Xml.yes(f, "set_empty_string")) {
                by = "";
            } else if (by.isEmpty()) {
                c.error(s.name(), "Field '" + in + "': an empty replacement without 'set empty string' has a "
                        + "special meaning in Kettle (the value becomes NULL when it matches) and is not supported");
                ok = false;
            }
            if (!regex && (by.contains("$") || by.contains("\\"))) {
                c.error(s.name(), "Field '" + in + "': Kettle reads $ and \\ in the replacement text as special "
                        + "characters even for plain text search. This is not supported");
                ok = false;
            }
            ops.add(new Node.ReplaceText(in, out.isEmpty() ? null : out, search, by, regex));
        }
        if (ops.isEmpty() && ok) {
            c.error(s.name(), "No fields");
            ok = false;
        }
        return ok ? new Node.Rewrite(s.name(), ops) : null;
    }
}
