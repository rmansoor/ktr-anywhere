// SPDX-License-Identifier: Apache-2.0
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
        List<Node.Calc> calcs = constantFields(c, s);
        return calcs == null ? null : new Node.Calculator(s.name(), calcs);
    }

    /**
     * Row Generator ("Generate Rows"): a number of rows with constant fields, read as Add Constants reads its
     * fields. Never-ending generation is refused.
     */
    static Node rowGenerator(Ctx c, KtrCompiler.StepInfo s) {
        if (Xml.yes(s.el(), "never_ending")) {
            c.error(s.name(), "Never-ending row generation is not supported yet");
            return null;
        }
        long rows;
        try {
            rows = Long.parseLong(c.text(s.el(), "limit", "10").trim());
        } catch (NumberFormatException e) {
            c.error(s.name(), "The row limit is not a number");
            return null;
        }
        if (rows < 0) {
            c.error(s.name(), "The row limit is negative");
            return null;
        }
        List<Node.Calc> calcs = constantFields(c, s);
        return calcs == null ? null : new Node.RowGenerator(s.name(), rows, calcs);
    }

    /** Add Sequence with Kettle's counter. A database sequence is refused. */
    static Node sequence(Ctx c, KtrCompiler.StepInfo s) {
        if (Xml.yes(s.el(), "use_database")) {
            c.error(s.name(), "A database sequence is not supported; use the counter");
            return null;
        }
        if (!Xml.isBlank(Xml.text(s.el(), "counter_name"))) {
            c.warn(s.name(), "The counter name is ignored: each Add Sequence step counts on its own, where Kettle "
                    + "shares a named counter between steps");
        }
        String field = c.text(s.el(), "valuename", "").trim();
        if (field.isEmpty()) {
            c.error(s.name(), "The step has no value name");
            return null;
        }
        try {
            long start = Long.parseLong(c.text(s.el(), "start_at", "1").trim());
            long increment = Long.parseLong(c.text(s.el(), "increment_by", "1").trim());
            long max = Long.parseLong(c.text(s.el(), "max_value", "999999999").trim());
            if (increment == 0) {
                c.error(s.name(), "The increment is 0");
                return null;
            }
            return new Node.Sequence(s.name(), field, start, increment, max);
        } catch (NumberFormatException e) {
            c.error(s.name(), "Start, increment and maximum must be whole numbers");
            return null;
        }
    }

    private static List<Node.Calc> constantFields(Ctx c, KtrCompiler.StepInfo s) {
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
            // Kettle gives the constant the length, precision and format of its row.
            calcs.add(new Node.Calc(name, new Expr.Lit(type, text), type, false,
                    IoSteps.intOrNull(Xml.text(f, "length")), IoSteps.intOrNull(Xml.text(f, "precision")),
                    type == DataType.STRING || type == DataType.BOOLEAN ? null : c.text(f, "format")));
        }
        return ok ? calcs : null;
    }

    static boolean validConstant(DataType type, String text) {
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
            // Kettle writes these flags as yes/no and reads Y, yes or true. A missing flag is false, so a field
            // without case_sensitive is replaced ignoring case.
            boolean regex = Xml.flag(f, "use_regex");
            boolean caseInsensitive = !Xml.flag(f, "case_sensitive");
            boolean unicode = Xml.flag(f, "is_unicode");
            if (Xml.flag(f, "whole_word")) {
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
            ops.add(new Node.ReplaceText(in, out.isEmpty() ? null : out, search, by, regex, caseInsensitive,
                    unicode));
        }
        if (ops.isEmpty() && ok) {
            c.error(s.name(), "No fields");
            ok = false;
        }
        return ok ? new Node.Rewrite(s.name(), ops) : null;
    }

    static Node switchCase(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        if (Xml.yes(el, "use_contains")) {
            c.error(s.name(), "'Use string contains comparison' is not supported");
            return null;
        }
        DataType type = DataType.fromKettle(Xml.text(el, "case_value_type", "String"));
        if (type != DataType.STRING && type != DataType.INTEGER) {
            c.error(s.name(), "Case values of type " + type + " are not supported. Use String or Integer");
            return null;
        }
        String field = c.text(el, "fieldname", "").trim();
        List<Node.SwitchCase> cases = new ArrayList<>();
        for (Element cv : Xml.children(Xml.child(el, "cases"), "case")) {
            String value = c.text(cv, "value", "");
            String target = Xml.text(cv, "target_step", "").trim();
            if (target.isEmpty()) {
                c.error(s.name(), "A case has no target step");
                return null;
            }
            cases.add(new Node.SwitchCase(value.isEmpty() ? null : value, target));
        }
        String dflt = Xml.text(el, "default_target_step", "").trim();
        if (field.isEmpty()) {
            c.error(s.name(), "No field to switch on");
            return null;
        }
        return new Node.Switch(s.name(), field, type, cases, dflt.isEmpty() ? null : dflt);
    }

    static Node uniqueRows(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = true;
        if (Xml.yes(el, "reject_duplicate_row")) {
            c.error(s.name(), "'Redirect duplicate row' is not supported");
            ok = false;
        }
        // Spoon lists the compare fields (its Get button lists all of them). Listing every input field compares whole
        // rows, which is supported; that is checked where the input fields are known. Kettle ignores case when
        // case_insensitive is missing or not N.
        List<String> compare = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            compare.add(name);
            if (!"N".equalsIgnoreCase(Xml.text(f, "case_insensitive", "").trim())) {
                c.error(s.name(), "Field '" + name + "': comparing while ignoring case is not supported. Clear "
                        + "\"Ignore case\"");
                ok = false;
            }
        }
        String count = Xml.yes(el, "count_rows") ? Xml.text(el, "count_field", "").trim() : null;
        if (count != null && count.isEmpty()) {
            c.error(s.name(), "'Count rows' is on, but there is no count field name");
            ok = false;
        }
        if (!"SortRows".equals(c.upstreamType(s.name()))) {
            c.warn(s.name(), "Kettle removes only duplicates that are next to each other, so it needs sorted input. "
                    + "This engine removes all duplicates");
        }
        return ok ? new Node.Distinct(s.name(), count, compare) : null;
    }

    static Node numberRange(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        String in = Xml.text(el, "inputField", "").trim();
        String out = Xml.text(el, "outputField", "").trim();
        String fallback = c.text(el, "fallBackValue");
        List<Node.NumRule> rules = new ArrayList<>();
        for (Element r : Xml.children(Xml.child(el, "rules"), "rule")) {
            try {
                rules.add(new Node.NumRule(Double.parseDouble(Xml.text(r, "lower_bound", "").trim()),
                        Double.parseDouble(Xml.text(r, "upper_bound", "").trim()), c.text(r, "value")));
            } catch (NumberFormatException e) {
                c.error(s.name(), "A rule has a bound that is not a number");
                return null;
            }
        }
        if (in.isEmpty() || out.isEmpty()) {
            c.error(s.name(), "The input and output field names are required");
            return null;
        }
        return new Node.Rewrite(s.name(), List.of(new Node.NumberRange(in, out, rules,
                Xml.isBlank(fallback) ? null : fallback)));
    }

    static Node concatFields(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        Element file = Xml.child(el, "file");
        Element own = Xml.child(el, "ConcatFields");
        boolean ok = true;
        if (Xml.yes(el, "header") || Xml.yes(el, "footer")) {
            c.error(s.name(), "A header or footer line is not supported");
            ok = false;
        }
        if (file != null && Xml.yes(file, "pad")) {
            c.error(s.name(), "Padding fields to their length is not supported");
            ok = false;
        }
        String enc = c.text(el, "encoding");
        if (!Xml.isBlank(enc) && !enc.trim().equalsIgnoreCase("UTF-8") && !enc.trim().equalsIgnoreCase("UTF8")) {
            c.warn(s.name(), "Encoding '" + enc + "' is ignored");
        }
        String target = own == null ? "" : Xml.text(own, "targetFieldName", "").trim();
        if (target.isEmpty()) {
            c.error(s.name(), "No target field name");
            ok = false;
        }
        List<Node.ConcatField> fields = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            String[] refused = {"format", "currency", "decimal", "group"};
            for (String tag : refused) {
                if (!Xml.isBlank(Xml.text(f, tag))) {
                    c.error(s.name(), "Field '" + name + "': the option '" + tag + "' is not supported");
                    ok = false;
                }
            }
            if (!Xml.text(f, "trim_type", "none").trim().equalsIgnoreCase("none")) {
                c.error(s.name(), "Field '" + name + "': trimming is not supported");
                ok = false;
            }
            for (String tag : new String[] {"length", "precision"}) {
                String v = Xml.text(f, tag, "-1").trim();
                if (!v.isEmpty() && !v.startsWith("-") && !v.equals("0")) {
                    c.error(s.name(), "Field '" + name + "': a " + tag + " is not supported");
                    ok = false;
                }
            }
            String nullString = c.text(f, "nullif");
            fields.add(new Node.ConcatField(name, Xml.isBlank(nullString) ? null : nullString));
        }
        if (!ok) {
            return null;
        }
        return new Node.Concat(s.name(), target, c.text(el, "separator", ""), c.text(el, "enclosure", ""),
                Xml.yes(el, "enclosure_forced"), Xml.yes(el, "enclosure_fix_disabled"),
                file != null && Xml.yes(file, "fast_dump"), fields,
                own != null && Xml.yes(own, "removeSelectedFields"),
                own == null ? null : IoSteps.intOrNull(Xml.text(own, "targetFieldLength")));
    }

    /**
     * Stream Lookup: keys (stream field and lookup field) and values (lookup field, new name, default). The value
     * type must be the lookup field's type, which the plan checks; the default is checked against it later.
     */
    static Node streamLookup(Ctx c, KtrCompiler.StepInfo s) {
        Element lookup = Xml.child(s.el(), "lookup");
        if (Xml.isBlank(Xml.text(s.el(), "from"))) {
            c.error(s.name(), "The step to look values up in is not set");
            return null;
        }
        List<String> keys = new ArrayList<>();
        List<String> lookupKeys = new ArrayList<>();
        for (Element k : Xml.children(lookup, "key")) {
            keys.add(Xml.text(k, "name", "").trim());
            lookupKeys.add(Xml.text(k, "field", "").trim());
        }
        List<Node.LookupValue> values = new ArrayList<>();
        for (Element v : Xml.children(lookup, "value")) {
            String dflt = c.text(v, "default");
            values.add(new Node.LookupValue(Xml.text(v, "name", "").trim(), Xml.text(v, "rename", "").trim(),
                    Xml.isBlank(dflt) ? null : dflt));
        }
        return new Node.StreamLookup(s.name(), keys, lookupKeys, values);
    }
}
