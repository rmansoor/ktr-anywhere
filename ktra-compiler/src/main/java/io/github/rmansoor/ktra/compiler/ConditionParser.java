// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Expr;
import org.w3c.dom.Element;

import java.util.ArrayList;
import java.util.List;

/** Converts the {@code <condition>} element of a Filter Rows step into an {@link Expr}. */
final class ConditionParser {

    static final class Unsupported extends RuntimeException {
        Unsupported(String message) {
            super(message);
        }
    }

    private final Vars vars;

    ConditionParser(Vars vars) {
        this.vars = vars;
    }

    Expr parse(Element condition) {
        List<Element> nested = Xml.children(Xml.child(condition, "conditions"), "condition");
        Expr expr;
        if (!nested.isEmpty()) {
            expr = parse(nested.get(0));
            for (int i = 1; i < nested.size(); i++) {
                Element next = nested.get(i);
                Expr right = parse(next);
                expr = combine(expr, normalizeOperator(Xml.text(next, "operator")), right);
            }
        } else {
            expr = leaf(condition);
        }
        return Xml.yes(condition, "negated") ? new Expr.Not(expr) : expr;
    }

    private static String normalizeOperator(String op) {
        return op == null ? "" : op.trim().toUpperCase();
    }

    private static Expr combine(Expr left, String op, Expr right) {
        return switch (op) {
            case "AND" -> new Expr.Bin(Expr.BinOp.AND, left, right);
            case "OR" -> new Expr.Bin(Expr.BinOp.OR, left, right);
            case "AND NOT" -> new Expr.Bin(Expr.BinOp.AND, left, new Expr.Not(right));
            case "OR NOT" -> new Expr.Bin(Expr.BinOp.OR, left, new Expr.Not(right));
            case "XOR" -> new Expr.Bin(Expr.BinOp.NE, boolOf(left), boolOf(right));
            default -> throw new Unsupported("condition operator '" + op + "'");
        };
    }

    /** XOR as inequality of two truth values. Kettle leaves are two-valued, so this is exact. */
    private static Expr boolOf(Expr e) {
        return e;
    }

    private Expr leaf(Element c) {
        String fn = Xml.text(c, "function");
        String leftName = vars.apply(Xml.text(c, "leftvalue"));
        if (fn == null || Xml.isBlank(leftName)) {
            throw new Unsupported("a condition without a field or function");
        }
        fn = fn.trim().toUpperCase();
        Expr left = new Expr.Col(leftName);
        switch (fn) {
            case "IS NULL":
                return new Expr.IsNull(left, false);
            case "IS NOT NULL":
                return new Expr.IsNull(left, true);
            case "IN LIST": {
                Element value = Xml.child(c, "value");
                if (value == null || !Xml.isBlank(Xml.text(c, "rightvalue"))) {
                    throw new Unsupported("IN LIST against a field");
                }
                String text = vars.apply(Xml.text(value, "text"));
                return new Expr.InList(left, splitList(text));
            }
            default:
                break;
        }
        Expr right = rightSide(c);
        return switch (fn) {
            case "=" -> new Expr.Bin(Expr.BinOp.EQ, left, right);
            case "<>" -> new Expr.Bin(Expr.BinOp.NE, left, right);
            case "<" -> new Expr.Bin(Expr.BinOp.LT, left, right);
            case "<=" -> new Expr.Bin(Expr.BinOp.LE, left, right);
            case ">" -> new Expr.Bin(Expr.BinOp.GT, left, right);
            case ">=" -> new Expr.Bin(Expr.BinOp.GE, left, right);
            case "REGEXP" -> new Expr.StrTest(Expr.StrOp.REGEXP, left, right);
            case "LIKE" -> new Expr.StrTest(Expr.StrOp.LIKE, left, right);
            case "CONTAINS" -> new Expr.StrTest(Expr.StrOp.CONTAINS, left, right);
            case "STARTS WITH" -> new Expr.StrTest(Expr.StrOp.STARTS_WITH, left, right);
            case "ENDS WITH" -> new Expr.StrTest(Expr.StrOp.ENDS_WITH, left, right);
            default -> throw new Unsupported("condition function '" + fn + "'");
        };
    }

    private Expr rightSide(Element c) {
        String rightField = vars.apply(Xml.text(c, "rightvalue"));
        if (!Xml.isBlank(rightField)) {
            return new Expr.Col(rightField);
        }
        Element value = Xml.child(c, "value");
        if (value == null) {
            throw new Unsupported("a condition without a comparison value");
        }
        DataType type = DataType.fromKettle(Xml.text(value, "type", "String"));
        boolean isNull = Xml.yes(value, "isnull");
        String text = vars.apply(Xml.text(value, "text"));
        return new Expr.Lit(type, isNull ? null : text == null ? "" : text);
    }

    /** Splits on unescaped semicolons and removes backslashes, as the Kettle IN LIST function does. */
    static List<String> splitList(String text) {
        List<String> out = new ArrayList<>();
        if (text == null) {
            return out;
        }
        StringBuilder cur = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch == '\\' && i + 1 < text.length() && text.charAt(i + 1) == ';') {
                cur.append(';');
                i++;
            } else if (ch == ';') {
                out.add(cur.toString());
                cur.setLength(0);
            } else if (ch != '\\') {
                cur.append(ch);
            }
        }
        out.add(cur.toString());
        return out;
    }
}
