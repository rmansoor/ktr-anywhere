// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Node;
import org.w3c.dom.Element;

import java.util.ArrayList;
import java.util.List;

/** Filter Rows, Select Values, Calculator and Sort Rows. */
final class RowSteps {

    private RowSteps() {
    }

    static Node filterRows(Ctx c, KtrCompiler.StepInfo s) {
        Element cond = Xml.child(Xml.child(s.el(), "compare"), "condition");
        if (cond == null) {
            c.error(s.name(), "The filter has no condition");
            return null;
        }
        return new Node.Filter(s.name(), new ConditionParser(c.vars).parse(cond));
    }

    static Node selectValues(Ctx c, KtrCompiler.StepInfo s) {
        Element fields = Xml.child(s.el(), "fields");
        List<Node.Selection> selections = new ArrayList<>();
        List<String> removes = new ArrayList<>();
        List<Node.MetaChange> metas = new ArrayList<>();
        boolean ok = true;
        for (Element f : Xml.children(fields, "field")) {
            String name = Xml.text(f, "name", "").trim();
            String rename = Xml.text(f, "rename");
            selections.add(new Node.Selection(name, Xml.isBlank(rename) ? null : rename.trim(),
                    changed(Xml.text(f, "length")), changed(Xml.text(f, "precision"))));
        }
        for (Element r : Xml.children(fields, "remove")) {
            removes.add(Xml.text(r, "name", "").trim());
        }
        for (Element m : Xml.children(fields, "meta")) {
            String name = Xml.text(m, "name", "").trim();
            String typeName = Xml.text(m, "type", "").trim();
            DataType type = null;
            if (!typeName.isEmpty() && !typeName.equalsIgnoreCase("None") && !typeName.equals("-")) {
                try {
                    type = DataType.fromKettle(typeName);
                } catch (IllegalArgumentException e) {
                    c.error(s.name(), "Meta-data of '" + name + "': " + e.getMessage());
                    ok = false;
                    continue;
                }
            }
            // Symbols, encodings, locales and storage change how text is read or written; not done yet.
            for (String option : List.of("decimal_symbol", "grouping_symbol", "currency_symbol", "encoding",
                    "date_format_locale", "date_format_timezone", "storage_type")) {
                if (!Xml.isBlank(Xml.text(m, option))) {
                    c.error(s.name(), "Meta-data of '" + name + "': the option " + option + " is not supported yet");
                    ok = false;
                }
            }
            if (Xml.yes(m, "lenient_string_to_number") || Xml.yes(m, "date_format_lenient")) {
                c.warn(s.name(), "Meta-data of '" + name + "': lenient conversion is read as strict, so a value "
                        + "Kettle would accept leniently can fail or be NULL");
            }
            String rename = Xml.text(m, "rename");
            metas.add(new Node.MetaChange(name, Xml.isBlank(rename) ? null : rename.trim(), type,
                    changed(Xml.text(m, "length")), changed(Xml.text(m, "precision")),
                    c.text(m, "conversion_mask", null)));
        }
        boolean unspecified = Xml.yes(fields, "select_unspecified");
        if (!ok) {
            return null;
        }
        return new Node.Select(s.name(), selections, removes, unspecified, metas);
    }

    /** A length or precision of Select Values: -2 (or none) keeps the field's own, -1 clears it. */
    private static Integer changed(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        try {
            int v = Integer.parseInt(text.trim());
            return v == -2 ? null : Math.max(v, -1);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Node calculator(Ctx c, KtrCompiler.StepInfo s) {
        List<Node.Calc> calcs = new ArrayList<>();
        boolean ok = true;
        for (Element calc : Xml.children(s.el(), "calculation")) {
            String field = Xml.text(calc, "field_name", "").trim();
            String kind = Xml.text(calc, "calc_type", "").trim();
            String a = c.text(calc, "field_a", "").trim();
            String b = c.text(calc, "field_b", "").trim();
            DataType type;
            try {
                type = DataType.fromKettle(Xml.text(calc, "value_type", ""));
            } catch (IllegalArgumentException e) {
                c.error(s.name(), "Calculation '" + field + "': " + e.getMessage());
                ok = false;
                continue;
            }
            Expr expr = calcExpr(c, s, field, kind, a, b, type);
            if (expr == null) {
                ok = false;
                continue;
            }
            // Kettle gives the result the length, precision and conversion mask of the calculation.
            calcs.add(new Node.Calc(field, expr, type, Xml.yes(calc, "remove"),
                    IoSteps.intOrNull(Xml.text(calc, "value_length")),
                    IoSteps.intOrNull(Xml.text(calc, "value_precision")), c.text(calc, "conversion_mask")));
        }
        return ok ? new Node.Calculator(s.name(), calcs) : null;
    }

    private static Expr calcExpr(Ctx c, KtrCompiler.StepInfo s, String field, String kind, String a, String b,
                                 DataType type) {
        switch (kind) {
            case "ADD":
                return new Expr.Bin(Expr.BinOp.ADD, new Expr.Col(a), new Expr.Col(b));
            case "SUBTRACT":
                return new Expr.Bin(Expr.BinOp.SUB, new Expr.Col(a), new Expr.Col(b));
            case "MULTIPLY":
                return new Expr.Bin(Expr.BinOp.MUL, new Expr.Col(a), new Expr.Col(b));
            case "DIVIDE":
                return new Expr.Bin(Expr.BinOp.DIV, new Expr.Col(a), new Expr.Col(b));
            case "COPY_OF_FIELD":
                return new Expr.Col(a);
            case "ABS":
                return new Expr.Call(Expr.Fn.ABS, List.of(new Expr.Col(a)));
            case "YEAR_OF_DATE":
                return new Expr.Call(Expr.Fn.YEAR, List.of(new Expr.Col(a)));
            case "MONTH_OF_DATE":
                return new Expr.Call(Expr.Fn.MONTH, List.of(new Expr.Col(a)));
            case "DAY_OF_MONTH":
                return new Expr.Call(Expr.Fn.DAY_OF_MONTH, List.of(new Expr.Col(a)));
            case "DAY_OF_YEAR":
                return new Expr.Call(Expr.Fn.DAY_OF_YEAR, List.of(new Expr.Col(a)));
            case "ADD_DAYS":
                return new Expr.Call(Expr.Fn.ADD_DAYS, List.of(new Expr.Col(a), new Expr.Col(b)));
            case "CONSTANT":
                return constant(c, s, field, a, type);
            default:
                c.error(s.name(), "Calculation '" + field + "': operation '" + kind + "' is not supported yet");
                return null;
        }
    }

    private static Expr constant(Ctx c, KtrCompiler.StepInfo s, String field, String text, DataType type) {
        try {
            switch (type) {
                case STRING:
                    break;
                case INTEGER:
                    Long.parseLong(text);
                    break;
                case NUMBER:
                    Double.parseDouble(text);
                    break;
                case BIGNUMBER:
                    new java.math.BigDecimal(text);
                    break;
                case BOOLEAN:
                    if (!text.matches("(?i)y|n|true|false")) {
                        throw new NumberFormatException("not a boolean");
                    }
                    text = text.equalsIgnoreCase("y") || text.equalsIgnoreCase("true") ? "true" : "false";
                    break;
                default:
                    c.error(s.name(), "Calculation '" + field + "': a constant of type " + type
                            + " is not supported yet");
                    return null;
            }
        } catch (NumberFormatException e) {
            c.error(s.name(), "Calculation '" + field + "': '" + text + "' is not a valid " + type + " constant");
            return null;
        }
        return new Expr.Lit(type, text);
    }

    static Node sortRows(Ctx c, KtrCompiler.StepInfo s) {
        boolean ok = true;
        if (Xml.yes(s.el(), "unique_rows")) {
            c.error(s.name(), "'Only pass unique rows' is not supported yet");
            ok = false;
        }
        List<Node.SortKey> keys = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(s.el(), "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            if (Xml.yes(f, "collator_enabled")) {
                c.error(s.name(), "Field '" + name + "': locale-aware (collator) sorting is not supported");
                ok = false;
            }
            keys.add(new Node.SortKey(name, Xml.yes(f, "ascending"), Xml.yes(f, "case_sensitive")));
        }
        if (keys.isEmpty()) {
            c.error(s.name(), "No sort fields");
            ok = false;
        }
        return ok ? new Node.Sort(s.name(), keys) : null;
    }
}
