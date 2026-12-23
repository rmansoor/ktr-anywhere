package io.github.rmansoor.ktra.ir;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeName;

import java.util.List;
import java.util.Objects;

/**
 * A node of the logical plan. Input ports: {@code in} (one input), or {@code left} and {@code right} for a join.
 * Output ports: {@code out}, or {@code true} and {@code false} for a filter.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(Node.CsvSource.class),
        @JsonSubTypes.Type(Node.Filter.class),
        @JsonSubTypes.Type(Node.Select.class),
        @JsonSubTypes.Type(Node.Calculator.class),
        @JsonSubTypes.Type(Node.Sort.class),
        @JsonSubTypes.Type(Node.GroupBy.class),
        @JsonSubTypes.Type(Node.Join.class),
        @JsonSubTypes.Type(Node.TextSink.class)
})
public sealed interface Node {

    String id();

    enum Trim { NONE, LEFT, RIGHT, BOTH }

    enum AggFn { SUM, AVERAGE, MIN, MAX, COUNT_NON_NULL, COUNT_ROWS, COUNT_DISTINCT }

    enum JoinType { INNER, LEFT_OUTER, RIGHT_OUTER, FULL_OUTER }

    /** A CSV column as read from the file. {@code format} is a date pattern for DATE columns, else null. */
    record CsvField(String name, DataType type, String format, Trim trim) {
        public CsvField {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
            trim = trim == null ? Trim.NONE : trim;
        }
    }

    record Selection(String name, String rename) {
        public Selection { Objects.requireNonNull(name, "name"); }
        public String outputName() { return rename == null || rename.isEmpty() ? name : rename; }
    }

    /** A calculated field. The result is cast to {@code type}. A {@code remove} field is dropped after the node. */
    record Calc(String field, Expr expr, DataType type, boolean remove) {
        public Calc {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(expr, "expr");
            Objects.requireNonNull(type, "type");
        }
    }

    record SortKey(String field, boolean ascending, boolean caseSensitive) {
        public SortKey { Objects.requireNonNull(field, "field"); }
    }

    record Agg(String name, String subject, AggFn fn) {
        public Agg {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(fn, "fn");
        }
    }

    @JsonTypeName("csvSource")
    record CsvSource(String id, String path, String delimiter, String enclosure, boolean header,
                     List<CsvField> fields) implements Node {
        public CsvSource {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(path, "path");
            delimiter = delimiter == null || delimiter.isEmpty() ? "," : delimiter;
            fields = List.copyOf(fields);
        }
    }

    @JsonTypeName("filter")
    record Filter(String id, Expr condition) implements Node {
        public Filter {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(condition, "condition");
        }
    }

    @JsonTypeName("select")
    record Select(String id, List<Selection> selections, List<String> removes, boolean keepUnspecified)
            implements Node {
        public Select {
            Objects.requireNonNull(id, "id");
            selections = List.copyOf(selections);
            removes = List.copyOf(removes);
        }
    }

    @JsonTypeName("calculator")
    record Calculator(String id, List<Calc> calcs) implements Node {
        public Calculator {
            Objects.requireNonNull(id, "id");
            calcs = List.copyOf(calcs);
        }
    }

    @JsonTypeName("sort")
    record Sort(String id, List<SortKey> keys) implements Node {
        public Sort {
            Objects.requireNonNull(id, "id");
            keys = List.copyOf(keys);
        }
    }

    @JsonTypeName("groupBy")
    record GroupBy(String id, List<String> groupFields, List<Agg> aggs) implements Node {
        public GroupBy {
            Objects.requireNonNull(id, "id");
            groupFields = List.copyOf(groupFields);
            aggs = List.copyOf(aggs);
        }
    }

    @JsonTypeName("join")
    record Join(String id, JoinType joinType, List<String> leftKeys, List<String> rightKeys) implements Node {
        public Join {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(joinType, "joinType");
            leftKeys = List.copyOf(leftKeys);
            rightKeys = List.copyOf(rightKeys);
        }
    }

    /**
     * Writes delimited text to a directory of part files. {@code fields} fixes the columns and their order; an empty
     * list writes all input columns.
     */
    @JsonTypeName("textSink")
    record TextSink(String id, String path, String delimiter, String enclosure, boolean header,
                    List<String> fields) implements Node {
        public TextSink {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(path, "path");
            delimiter = delimiter == null || delimiter.isEmpty() ? "," : delimiter;
            fields = List.copyOf(fields);
        }
    }
}
