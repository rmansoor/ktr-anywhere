// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeName;

import java.util.List;
import java.util.Objects;

/**
 * Scalar expression of the plan.
 *
 * <p>Semantics follow Kettle, not SQL, where they differ:
 * <ul>
 *   <li>Comparisons ({@code EQ} to {@code GE}) treat NULL as the smallest value and NULL equal to NULL, and always
 *       return true or false, never NULL.</li>
 *   <li>String tests ({@link StrTest}) and {@link InList} return false when the left side is NULL.</li>
 *   <li>Arithmetic returns NULL when an operand is NULL. The result type is the type of the left operand, and
 *       integer division truncates.</li>
 * </ul>
 * Backends must lower these rules exactly. The parity tests check them.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "t")
@JsonSubTypes({
        @JsonSubTypes.Type(Expr.Col.class),
        @JsonSubTypes.Type(Expr.Lit.class),
        @JsonSubTypes.Type(Expr.Bin.class),
        @JsonSubTypes.Type(Expr.Not.class),
        @JsonSubTypes.Type(Expr.IsNull.class),
        @JsonSubTypes.Type(Expr.Call.class),
        @JsonSubTypes.Type(Expr.StrTest.class),
        @JsonSubTypes.Type(Expr.InList.class),
        @JsonSubTypes.Type(Expr.Cast.class)
})
public sealed interface Expr {

    enum BinOp { ADD, SUB, MUL, DIV, EQ, NE, LT, LE, GT, GE, AND, OR;
        public boolean isArithmetic() { return this == ADD || this == SUB || this == MUL || this == DIV; }
        public boolean isComparison() { return ordinal() >= EQ.ordinal() && ordinal() <= GE.ordinal(); }
    }

    enum StrOp { CONTAINS, STARTS_WITH, ENDS_WITH, LIKE, REGEXP }

    enum Fn { ABS, YEAR, MONTH, DAY_OF_MONTH, DAY_OF_YEAR, ADD_DAYS }

    @JsonTypeName("col")
    record Col(String name) implements Expr {
        public Col { Objects.requireNonNull(name, "name"); }
    }

    /** A constant. {@code value} is the canonical text form, or null for a NULL of the given type. */
    @JsonTypeName("lit")
    record Lit(DataType type, String value) implements Expr {
        public Lit { Objects.requireNonNull(type, "type"); }
    }

    @JsonTypeName("bin")
    record Bin(BinOp op, Expr left, Expr right) implements Expr {
        public Bin {
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
        }
    }

    @JsonTypeName("not")
    record Not(Expr operand) implements Expr {
        public Not { Objects.requireNonNull(operand, "operand"); }
    }

    @JsonTypeName("isNull")
    record IsNull(Expr operand, boolean negated) implements Expr {
        public IsNull { Objects.requireNonNull(operand, "operand"); }
    }

    @JsonTypeName("call")
    record Call(Fn fn, List<Expr> args) implements Expr {
        public Call {
            Objects.requireNonNull(fn, "fn");
            args = List.copyOf(args);
        }
    }

    @JsonTypeName("strTest")
    record StrTest(StrOp op, Expr left, Expr right) implements Expr {
        public StrTest {
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
        }
    }

    /** True when the left side, as text, equals one of the values. */
    @JsonTypeName("inList")
    record InList(Expr operand, List<String> values) implements Expr {
        public InList {
            Objects.requireNonNull(operand, "operand");
            values = List.copyOf(values);
        }
    }

    @JsonTypeName("cast")
    record Cast(Expr operand, DataType to) implements Expr {
        public Cast {
            Objects.requireNonNull(operand, "operand");
            Objects.requireNonNull(to, "to");
        }
    }
}
