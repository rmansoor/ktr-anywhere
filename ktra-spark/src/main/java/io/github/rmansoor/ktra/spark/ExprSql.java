package io.github.rmansoor.ktra.spark;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Expr;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.PlanException;
import io.github.rmansoor.ktra.ir.SchemaInference;

import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Lowers an {@link Expr} to Spark SQL, keeping the Kettle rules documented on {@link Expr}: comparisons treat NULL as
 * the smallest value, string tests are false for NULL, and arithmetic takes the type of the left operand.
 */
final class ExprSql {

    private final List<Field> columns;
    private final String nodeId;

    ExprSql(List<Field> columns, String nodeId) {
        this.columns = columns;
        this.nodeId = nodeId;
    }

    private DataType typeOf(Expr e) {
        return SchemaInference.typeOf(e, columns, nodeId);
    }

    String sql(Expr e) {
        return switch (e) {
            case Expr.Col c -> Sql.q(c.name());
            case Expr.Lit l -> literal(l);
            case Expr.Cast c -> "CAST(" + sql(c.operand()) + " AS " + Sql.type(c.to()) + ")";
            case Expr.Not n -> "(NOT COALESCE(" + sql(n.operand()) + ", FALSE))";
            case Expr.IsNull n -> "(" + sql(n.operand()) + (n.negated() ? " IS NOT NULL)" : " IS NULL)");
            case Expr.Bin b -> bin(b);
            case Expr.Call c -> call(c);
            case Expr.StrTest t -> strTest(t);
            case Expr.InList i -> "COALESCE(CAST(" + sql(i.operand()) + " AS STRING) IN ("
                    + i.values().stream().map(Sql::str).collect(Collectors.joining(", ")) + "), FALSE)";
        };
    }

    static String literal(Expr.Lit l) {
        if (l.value() == null) {
            return "CAST(NULL AS " + Sql.type(l.type()) + ")";
        }
        return switch (l.type()) {
            case STRING -> Sql.str(l.value());
            case BOOLEAN -> l.value().equalsIgnoreCase("true") || l.value().equalsIgnoreCase("y") ? "TRUE" : "FALSE";
            case INTEGER -> {
                parseOrFail(() -> Long.parseLong(l.value().trim()), l);
                yield "CAST(" + Sql.str(l.value().trim()) + " AS BIGINT)";
            }
            case NUMBER -> {
                parseOrFail(() -> Double.parseDouble(l.value().trim()), l);
                yield "CAST(" + Sql.str(l.value().trim()) + " AS DOUBLE)";
            }
            case BIGNUMBER -> {
                parseOrFail(() -> new BigDecimal(l.value().trim()), l);
                yield "CAST(" + Sql.str(l.value().trim()) + " AS DECIMAL(38,18))";
            }
            case DATE -> "CAST(" + Sql.str(l.value()) + " AS TIMESTAMP)";
        };
    }

    private static void parseOrFail(Runnable parse, Expr.Lit l) {
        try {
            parse.run();
        } catch (NumberFormatException e) {
            throw new PlanException("'" + l.value() + "' is not a valid " + l.type() + " constant");
        }
    }

    /** The right operand converted to the type of the left operand, as Kettle does. */
    private String rightAs(DataType leftType, Expr right) {
        String r = sql(right);
        return typeOf(right) == leftType ? r : "CAST(" + r + " AS " + Sql.type(leftType) + ")";
    }

    private String bin(Expr.Bin b) {
        if (b.op() == Expr.BinOp.AND || b.op() == Expr.BinOp.OR) {
            String op = b.op() == Expr.BinOp.AND ? " AND " : " OR ";
            return "(COALESCE(" + sql(b.left()) + ", FALSE)" + op + "COALESCE(" + sql(b.right()) + ", FALSE))";
        }
        DataType lt = typeOf(b.left());
        String l = sql(b.left());
        String r = rightAs(lt, b.right());
        return switch (b.op()) {
            case ADD -> "(" + l + " + " + r + ")";
            case SUB -> "(" + l + " - " + r + ")";
            case MUL -> "(" + l + " * " + r + ")";
            case DIV -> lt == DataType.INTEGER ? "(" + l + " DIV " + r + ")" : "(" + l + " / " + r + ")";
            case EQ -> "(" + l + " <=> " + r + ")";
            case NE -> "(NOT (" + l + " <=> " + r + "))";
            case LT -> "COALESCE(" + l + " < " + r + ", (" + l + " IS NULL AND " + r + " IS NOT NULL))";
            case LE -> "COALESCE(" + l + " <= " + r + ", " + l + " IS NULL)";
            case GT -> "COALESCE(" + l + " > " + r + ", (" + l + " IS NOT NULL AND " + r + " IS NULL))";
            case GE -> "COALESCE(" + l + " >= " + r + ", " + r + " IS NULL)";
            default -> throw new PlanException("Unexpected operator " + b.op());
        };
    }

    private String call(Expr.Call c) {
        String a0 = sql(c.args().get(0));
        return switch (c.fn()) {
            case ABS -> "abs(" + a0 + ")";
            case YEAR -> "year(" + a0 + ")";
            case MONTH -> "month(" + a0 + ")";
            case DAY_OF_MONTH -> "dayofmonth(" + a0 + ")";
            case DAY_OF_YEAR -> "dayofyear(" + a0 + ")";
            case ADD_DAYS -> "timestampadd(DAY, CAST(" + sql(c.args().get(1)) + " AS INT), " + a0 + ")";
        };
    }

    private String strTest(Expr.StrTest t) {
        String l = "CAST(" + sql(t.left()) + " AS STRING)";
        String r = "CAST(" + sql(t.right()) + " AS STRING)";
        return switch (t.op()) {
            case CONTAINS -> "COALESCE(contains(" + l + ", " + r + "), FALSE)";
            case STARTS_WITH -> "COALESCE(startswith(" + l + ", " + r + "), FALSE)";
            case ENDS_WITH -> "COALESCE(endswith(" + l + ", " + r + "), FALSE)";
            case REGEXP -> "COALESCE(" + l + " RLIKE CONCAT('^(?:', " + r + ", ')$'), FALSE)";
            case LIKE -> "COALESCE(" + l + " RLIKE CONCAT('^(?:', replace(replace(" + r
                    + ", '%', '.*'), '?', '.'), ')$'), FALSE)";
        };
    }
}
