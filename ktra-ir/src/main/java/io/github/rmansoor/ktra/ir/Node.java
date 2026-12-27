// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeName;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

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
        @JsonSubTypes.Type(Node.Rewrite.class),
        @JsonSubTypes.Type(Node.Append.class),
        @JsonSubTypes.Type(Node.Switch.class),
        @JsonSubTypes.Type(Node.Distinct.class),
        @JsonSubTypes.Type(Node.Concat.class),
        @JsonSubTypes.Type(Node.TableSource.class),
        @JsonSubTypes.Type(Node.TableSink.class),
        @JsonSubTypes.Type(Node.KafkaSource.class),
        @JsonSubTypes.Type(Node.KafkaSink.class),
        @JsonSubTypes.Type(Node.TextSink.class),
        @JsonSubTypes.Type(Node.RowGenerator.class),
        @JsonSubTypes.Type(Node.Sequence.class),
        @JsonSubTypes.Type(Node.UpsertSink.class),
        @JsonSubTypes.Type(Node.StreamLookup.class),
        @JsonSubTypes.Type(Node.DbLookup.class)
})
public sealed interface Node {

    String id();

    /** A node that ends a data flow by writing it somewhere. */
    sealed interface Sink extends Node permits TextSink, TableSink, KafkaSink, UpsertSink {
    }

    enum Trim { NONE, LEFT, RIGHT, BOTH }

    enum AggFn { SUM, AVERAGE, MIN, MAX, COUNT_NON_NULL, COUNT_ROWS, COUNT_DISTINCT }

    enum JoinType { INNER, LEFT_OUTER, RIGHT_OUTER, FULL_OUTER }

    /**
     * A CSV column as read from the file. {@code format} is Kettle's conversion mask: it reads a DATE column, and it
     * stays on the field, so a text output writes the value with it. {@code length} and {@code precision} also stay on
     * the field (see {@link Field}).
     */
    record CsvField(String name, DataType type, String format, Trim trim, Integer length, Integer precision) {
        public CsvField(String name, DataType type, String format, Trim trim) {
            this(name, type, format, trim, null, null);
        }

        public CsvField {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
            trim = trim == null ? Trim.NONE : trim;
        }
    }

    /** A field of the Select tab. A length or precision replaces the field's own (metadata only). */
    record Selection(String name, String rename, Integer length, Integer precision) {
        public Selection { Objects.requireNonNull(name, "name"); }
        public Selection(String name, String rename) { this(name, rename, null, null); }
        public String outputName() { return rename == null || rename.isEmpty() ? name : rename; }
    }

    /**
     * A change of the Meta-data tab, applied after the selection and the removal, to the field {@code name}.
     * {@code type} null keeps the type; a new type converts the value as Kettle does, with {@code mask} as the
     * conversion mask. The field keeps its length, precision and mask unless given here.
     */
    record MetaChange(String name, String rename, DataType type, Integer length, Integer precision, String mask) {
        public MetaChange {
            Objects.requireNonNull(name, "name");
            mask = mask == null || mask.isEmpty() ? null : mask;
        }
        public String outputName() { return rename == null || rename.isEmpty() ? name : rename; }
    }

    /** A calculated field. The result is cast to {@code type}. A {@code remove} field is dropped after the node. */
    /** One calculated field, with the length, precision and conversion mask Kettle gives it. */
    record Calc(String field, Expr expr, DataType type, boolean remove, Integer length, Integer precision,
                String mask) {
        public Calc {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(expr, "expr");
            Objects.requireNonNull(type, "type");
        }

        public Calc(String field, Expr expr, DataType type, boolean remove) {
            this(field, expr, type, remove, null, null, null);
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

    /**
     * Row Generator: {@code rows} rows, each with the same constant fields (Kettle's Generate Rows, not never-ending).
     * The fields are literals with the length, precision and mask of their row, as in Add Constants.
     */
    @JsonTypeName("rowGenerator")
    record RowGenerator(String id, long rows, List<Calc> fields) implements Node {
        public RowGenerator {
            Objects.requireNonNull(id, "id");
            fields = List.copyOf(fields);
            if (rows < 0) {
                throw new PlanException(id + ": the row count is negative");
            }
        }
    }

    /**
     * Add Sequence with Kettle's counter: {@code start}, then {@code increment} added per row in the order rows arrive;
     * past {@code max} (above it for a positive increment, below it for a negative one) it starts again.
     */
    @JsonTypeName("sequence")
    record Sequence(String id, String field, long start, long increment, long max) implements Node {
        public Sequence {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(field, "field");
            if (increment == 0) {
                throw new PlanException(id + ": the increment is 0");
            }
        }

        /** How many values come before the counter starts again (at least 1). */
        public long cycle() {
            long steps = Math.floorDiv(max - start, increment);
            return Math.max(1, steps + 1);
        }
    }

    /** A value of Stream Lookup: the lookup field, its new name, and the text used when no row matches. */
    record LookupValue(String field, String rename, String defaultText) {
        public LookupValue {
            Objects.requireNonNull(field, "field");
        }
        public String outputName() { return rename == null || rename.isEmpty() ? field : rename; }
    }

    /**
     * Stream Lookup: each row of the main input ({@link Edge#IN}) gets values from the row of the lookup input
     * ({@link Edge#LOOKUP}) with the same keys. As in Kettle: NULL keys match NULL keys, the last lookup row of a key
     * wins, no match gives the default, and a match with a NULL value gives NULL.
     */
    @JsonTypeName("streamLookup")
    record StreamLookup(String id, List<String> keys, List<String> lookupKeys, List<LookupValue> values)
            implements Node {
        public StreamLookup {
            Objects.requireNonNull(id, "id");
            keys = List.copyOf(keys);
            lookupKeys = List.copyOf(lookupKeys);
            values = List.copyOf(values);
        }
    }

    /**
     * A key of Database Lookup: table column, comparison and stream field ({@code stream2} is the upper bound of
     * BETWEEN). The comparison runs in the database, with its own NULL rules, as Kettle sends it there.
     */
    record DbKey(String column, String condition, String stream, String stream2) {
        public DbKey {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(condition, "condition");
        }
    }

    /** A value of Database Lookup: the table column, its new name, and the text used when no row is found. */
    record DbValue(String column, String rename, String defaultText) {
        public DbValue {
            Objects.requireNonNull(column, "column");
        }
        public String outputName() { return rename == null || rename.isEmpty() ? column : rename; }
    }

    /**
     * Database Lookup: each main row gets the values of the first table row (in {@code orderBy}, raw SQL as in the
     * step) that meets the key conditions, or the defaults. {@code fields} are the value fields with the metadata
     * Kettle takes from the database. {@code failOnMultiple} stops the run when a row finds more than one table row;
     * {@code eatRow} drops a main row that finds none.
     */
    @JsonTypeName("dbLookup")
    record DbLookup(String id, String table, List<DbKey> keys, List<DbValue> values, String orderBy,
                    boolean failOnMultiple, boolean eatRow, List<Field> fields) implements Node {
        public DbLookup {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(table, "table");
            keys = List.copyOf(keys);
            values = List.copyOf(values);
            fields = List.copyOf(fields);
            orderBy = orderBy == null || orderBy.isBlank() ? null : orderBy.trim();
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
    record Select(String id, List<Selection> selections, List<String> removes, boolean keepUnspecified,
                  List<MetaChange> metas) implements Node {
        public Select {
            Objects.requireNonNull(id, "id");
            selections = List.copyOf(selections);
            removes = List.copyOf(removes);
            metas = metas == null ? List.of() : List.copyOf(metas);
        }

        public Select(String id, List<Selection> selections, List<String> removes, boolean keepUnspecified) {
            this(id, selections, removes, keepUnspecified, List.of());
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
    /**
     * A tumbling window for a Group By on a stream. Kettle has no window, so it comes from the run options. Groups are
     * per window; the output has the window's start and end after the group fields.
     *
     * @param size       the window length, such as {@code 1 min}
     * @param timeField  null for processing time; else the event-time field: a date field of a CSV or text file
     *                   input, or the Kafka Consumer's timestamp field
     * @param delay      event time: how late a row may come, such as {@code 5 s}. Later rows are dropped
     * @param startField name of the window start field
     * @param endField   name of the window end field
     */
    record Window(String size, String timeField, String delay, String startField, String endField) {
        public Window {
            Objects.requireNonNull(size, "size");
            delay = delay == null ? "0 s" : delay;
            startField = startField == null || startField.isEmpty() ? "window_start" : startField;
            endField = endField == null || endField.isEmpty() ? "window_end" : endField;
        }
    }

    record GroupBy(String id, List<String> groupFields, List<Agg> aggs, Window window) implements Node {
        public GroupBy {
            Objects.requireNonNull(id, "id");
            groupFields = List.copyOf(groupFields);
            aggs = List.copyOf(aggs);
        }

        public GroupBy(String id, List<String> groupFields, List<Agg> aggs) {
            this(id, groupFields, aggs, null);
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

    /** One change to a column. {@code target} null means the column is changed in place and keeps its position. */
    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "op")
    @JsonSubTypes({
            @JsonSubTypes.Type(MapValues.class),
            @JsonSubTypes.Type(FillNull.class),
            @JsonSubTypes.Type(StringFn.class),
            @JsonSubTypes.Type(ReplaceText.class),
            @JsonSubTypes.Type(NumberRange.class)
    })
    sealed interface RewriteOp {
        String field();

        String target();
    }

    /** One source value and what it becomes. */
    record ValueMapping(String source, String result) {
    }

    /**
     * Kettle Value Mapper. The value is compared as text. An empty source value maps NULL and empty text. A value
     * with no mapping becomes {@code nonMatchDefault}, or is left alone when that is null. Allowed on text and
     * integer columns.
     */
    @JsonTypeName("mapValues")
    record MapValues(String field, String target, List<ValueMapping> mappings, String nonMatchDefault)
            implements RewriteOp {
        public MapValues {
            Objects.requireNonNull(field, "field");
            mappings = List.copyOf(mappings);
        }
    }

    /** Kettle If Null, for one field. {@code text} is converted to the type of the column. */
    @JsonTypeName("fillNull")
    record FillNull(String field, String text) implements RewriteOp {
        public FillNull {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(text, "text");
        }

        @Override
        public String target() {
            return null;
        }
    }

    /** Kettle String Operations: trim, then change case. Text columns only. */
    @JsonTypeName("stringFn")
    record StringFn(String field, String target, Trim trim, CaseMode caseMode) implements RewriteOp {
        public StringFn {
            Objects.requireNonNull(field, "field");
            trim = trim == null ? Trim.NONE : trim;
            caseMode = caseMode == null ? CaseMode.NONE : caseMode;
        }
    }

    /**
     * Kettle Replace in String. With {@code regex}, {@code search} is a Java regular expression and
     * {@code replacement} may use $1. Otherwise {@code search} is plain text. Text columns only.
     */
    @JsonTypeName("replaceText")
    /**
     * Kettle Replace in String for one field: a Java regular expression (or the literal text), replaced everywhere.
     * {@code caseInsensitive} ignores ASCII case, and {@code unicode} uses Unicode character classes, as Kettle's
     * pattern flags do.
     */
    record ReplaceText(String field, String target, String search, String replacement, boolean regex,
                       boolean caseInsensitive, boolean unicode) implements RewriteOp {
        public ReplaceText {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(search, "search");
            Objects.requireNonNull(replacement, "replacement");
        }

        public ReplaceText(String field, String target, String search, String replacement, boolean regex) {
            this(field, target, search, replacement, regex, false, false);
        }
    }

    /** One range rule: {@code lower <= x < upper} gives {@code value}. */
    record NumRule(double lower, double upper, String value) {
    }

    /**
     * Kettle Number Range. Creates the text field {@code target}. The values of all rules that match are joined with
     * a comma. When nothing matches, or the input is NULL, the result is {@code fallback}. Numeric columns only.
     */
    @JsonTypeName("numberRange")
    record NumberRange(String field, String target, List<NumRule> rules, String fallback) implements RewriteOp {
        public NumberRange {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(target, "target");
            rules = List.copyOf(rules);
        }
    }

    enum CaseMode { NONE, LOWER, UPPER }

    /** A case value and the step it goes to. A null value matches NULL. */
    record SwitchCase(String value, String target) {
        public SwitchCase {
            Objects.requireNonNull(target, "target");
        }
    }

    /**
     * Kettle Switch/Case: sends each row to the output of the case it equals, or to the default. Output ports are
     * {@code case:TARGET} for every target in {@code cases}, and {@code default}. A row goes to every target whose case
     * matches. A row that matches no case goes to the default target, if there is one, and is dropped otherwise.
     */
    @JsonTypeName("switch")
    record Switch(String id, String field, DataType valueType, List<SwitchCase> cases, String defaultTarget)
            implements Node {
        public Switch {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(valueType, "valueType");
            cases = List.copyOf(cases);
        }

        public List<String> targets() {
            return cases.stream().map(SwitchCase::target).distinct().toList();
        }
    }

    /** A field that is concatenated, and the text used when it is NULL (null means empty text). */
    record ConcatField(String name, String nullString) {
        public ConcatField { Objects.requireNonNull(name, "name"); }
    }

    /**
     * Kettle Concat Fields: joins fields into the new text field {@code target}. An empty field list means all fields.
     * Without {@code fastDump}, each value is rendered with the Kettle default masks, and enclosed when it contains the
     * separator or the enclosure (or always, with {@code enclosureForced}), with enclosures inside doubled. With
     * {@code fastDump}, values are plain text and are enclosed only when {@code enclosureForced}.
     */
    @JsonTypeName("concat")
    record Concat(String id, String target, String separator, String enclosure, boolean enclosureForced,
                  boolean enclosureFixDisabled, boolean fastDump, List<ConcatField> fields, boolean removeSelected,
                  Integer targetLength) implements Node {
        public Concat(String id, String target, String separator, String enclosure, boolean enclosureForced,
                      boolean enclosureFixDisabled, boolean fastDump, List<ConcatField> fields,
                      boolean removeSelected) {
            this(id, target, separator, enclosure, enclosureForced, enclosureFixDisabled, fastDump, fields,
                    removeSelected, null);
        }

        public Concat {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(target, "target");
            separator = separator == null ? "" : separator;
            enclosure = enclosure == null ? "" : enclosure;
            fields = List.copyOf(fields);
        }
    }

    /**
     * Removes duplicate rows, comparing all fields. With {@code countField}, adds the number of copies of each row
     * to the output.
     */
    @JsonTypeName("distinct")
    /**
     * Kettle Unique Rows on whole rows. {@code compareFields} are the fields the step lists. They must be all fields of
     * the input, which is checked where the input is known. An empty list means all fields.
     */
    record Distinct(String id, String countField, List<String> compareFields) implements Node {
        public Distinct {
            Objects.requireNonNull(id, "id");
            compareFields = compareFields == null ? List.of() : List.copyOf(compareFields);
        }

        public Distinct(String id, String countField) {
            this(id, countField, null);
        }
    }

    @JsonTypeName("rewrite")
    record Rewrite(String id, List<RewriteOp> ops) implements Node {
        public Rewrite {
            Objects.requireNonNull(id, "id");
            ops = List.copyOf(ops);
        }
    }

    /** Rows of the {@code head} input, then rows of the {@code tail} input. Both need the same columns and types. */
    @JsonTypeName("append")
    record Append(String id) implements Node {
        public Append {
            Objects.requireNonNull(id, "id");
        }
    }

    /** What a Kafka consumer field carries. */
    enum KafkaColumn { KEY, MESSAGE, TOPIC, PARTITION, OFFSET, TIMESTAMP }

    /**
     * An output field of a Kafka source. The type is the type of the field in the stream: text or integer for the key
     * and message (an integer is an 8-byte long, as Kafka's long serializer writes it), text for the topic, integer
     * for partition, offset and timestamp (milliseconds since 1970).
     */
    record KafkaField(String name, KafkaColumn column, DataType type) {
        public KafkaField {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(type, "type");
        }
    }

    /**
     * How a Kafka step connects and logs in. The plan holds no password: a password is the name of a secret, which is
     * given when the plan runs.
     *
     * @param properties         Kafka client properties with their values, such as {@code security.protocol},
     *                           {@code sasl.mechanism} or {@code ssl.truststore.location}
     * @param secretProperties   Kafka client properties whose value is a secret, such as
     *                           {@code ssl.truststore.password}, with the name of the secret
     * @param saslUsername       the user name of a SASL login, or null
     * @param saslPasswordSecret the name of the secret with the SASL password, or null
     */
    record KafkaSecurity(Map<String, String> properties, Map<String, String> secretProperties, String saslUsername,
                         String saslPasswordSecret) {
        public static final KafkaSecurity NONE = new KafkaSecurity(Map.of(), Map.of(), null, null);

        public KafkaSecurity {
            properties = properties == null ? Map.of() : Collections.unmodifiableMap(new TreeMap<>(properties));
            secretProperties = secretProperties == null ? Map.of()
                    : Collections.unmodifiableMap(new TreeMap<>(secretProperties));
        }

        /** The names of the secrets this connection needs. */
        public List<String> secretNames() {
            List<String> out = new ArrayList<>(secretProperties.values());
            if (saslPasswordSecret != null) {
                out.add(saslPasswordSecret);
            }
            return out.stream().distinct().sorted().toList();
        }
    }

    /**
     * Kettle Kafka Consumer Input: the messages of one or more topics. It does not end, so it needs a streaming run.
     * {@code offsetReset} (earliest or latest) is where to start when the group has no committed offset.
     */
    @JsonTypeName("kafkaSource")
    record KafkaSource(String id, String bootstrapServers, List<String> topics, String groupId, String offsetReset,
                       List<KafkaField> fields, KafkaSecurity security) implements Node {
        public KafkaSource {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(bootstrapServers, "bootstrapServers");
            topics = List.copyOf(topics);
            fields = List.copyOf(fields);
            security = security == null ? KafkaSecurity.NONE : security;
        }

        public KafkaSource(String id, String bootstrapServers, List<String> topics, String groupId,
                           String offsetReset, List<KafkaField> fields) {
            this(id, bootstrapServers, topics, groupId, offsetReset, fields, null);
        }
    }

    /**
     * Kettle Kafka Producer Output: sends the {@code messageField} of every row to a topic, with the value of
     * {@code keyField} as the key, when there is one. An empty key is sent as no key.
     */
    @JsonTypeName("kafkaSink")
    record KafkaSink(String id, String bootstrapServers, String topic, String keyField, String messageField,
                     KafkaSecurity security) implements Sink {
        public KafkaSink {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(bootstrapServers, "bootstrapServers");
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(messageField, "messageField");
            security = security == null ? KafkaSecurity.NONE : security;
        }

        public KafkaSink(String id, String bootstrapServers, String topic, String keyField, String messageField) {
            this(id, bootstrapServers, topic, keyField, messageField, null);
        }
    }

    /**
     * Kettle Table Input: the rows of a query on the warehouse. {@code fields} is the schema of the query, captured
     * when the plan was made, because the query result type is not known from the SQL text. The query is wrapped in
     * casts to these types, so a table that has changed fails the run instead of giving other types.
     */
    @JsonTypeName("tableSource")
    record TableSource(String id, String sql, List<Field> fields, int limit) implements Node {
        public TableSource {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(sql, "sql");
            fields = List.copyOf(fields);
        }
    }

    /** One column of the target table and the stream field that fills it. */
    record ColumnMapping(String column, String stream) {
        public ColumnMapping {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(stream, "stream");
        }
    }

    /** A key of Insert/Update: the table column and the stream field. {@code nullSafe} is Kettle's "= ~NULL". */
    record UpsertKey(String column, String stream, boolean nullSafe) {
        public UpsertKey {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(stream, "stream");
        }
    }

    /** A value of Insert/Update: the table column, the stream field, and whether a found row gets it. */
    record UpsertValue(String column, String stream, boolean update) {
        public UpsertValue {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(stream, "stream");
        }
    }

    /**
     * Kettle Insert/Update: a row whose keys are found in the table gets its update values; another row is inserted
     * with all values. With {@code updateBypassed} found rows are left as they are.
     */
    @JsonTypeName("upsertSink")
    record UpsertSink(String id, String table, List<UpsertKey> keys, List<UpsertValue> values, boolean updateBypassed)
            implements Sink {
        public UpsertSink {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(table, "table");
            keys = List.copyOf(keys);
            values = List.copyOf(values);
        }
    }

    /**
     * Kettle Table Output: inserts the rows into a table. {@code table} is the full dotted name. With {@code truncate},
     * the table content is replaced. Without column mappings, each stream field fills the table column with the same name.
     */
    @JsonTypeName("tableSink")
    record TableSink(String id, String table, boolean truncate, List<ColumnMapping> columns) implements Sink {
        public TableSink {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(table, "table");
            columns = List.copyOf(columns);
        }
    }

    /**
     * Writes delimited text to a directory of part files. {@code fields} fixes the columns and their order; an empty
     * list writes all input columns.
     */
    @JsonTypeName("textSink")
    /**
     * @param crlf lines end with CR LF (Kettle's DOS format, the default of a new step in Spoon), else LF
     */
    record TextSink(String id, String path, String delimiter, String enclosure, boolean header,
                    List<String> fields, List<OutputField> options, boolean crlf) implements Sink {
        public TextSink {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(path, "path");
            delimiter = delimiter == null || delimiter.isEmpty() ? "," : delimiter;
            fields = List.copyOf(fields);
            options = options == null ? List.of() : List.copyOf(options);
        }

        public TextSink(String id, String path, String delimiter, String enclosure, boolean header,
                        List<String> fields) {
            this(id, path, delimiter, enclosure, header, fields, null, false);
        }

        public TextSink(String id, String path, String delimiter, String enclosure, boolean header,
                        List<String> fields, List<OutputField> options) {
            this(id, path, delimiter, enclosure, header, fields, options, false);
        }

        /** The options of a listed field. A listed field without options has none, as an empty row in Spoon. */
        public OutputField option(String name) {
            return options.stream().filter(o -> o.name().equals(name)).findFirst()
                    .orElse(new OutputField(name, null, null, null));
        }
    }

    /**
     * The options of a field listed in Kettle's Text File Output. Kettle uses them instead of the stream's: the length
     * and precision always (an empty one is none), the format when it is not empty.
     */
    record OutputField(String name, String format, Integer length, Integer precision, String nullString) {
        public OutputField {
            Objects.requireNonNull(name, "name");
            format = format == null || format.isEmpty() ? null : format;
            length = length == null || length <= 0 ? null : length;
            precision = precision == null || precision < 0 ? null : precision;
            nullString = nullString == null || nullString.isEmpty() ? null : nullString;
        }

        public OutputField(String name, String format, Integer length, Integer precision) {
            this(name, format, length, precision, null);
        }
    }
}
