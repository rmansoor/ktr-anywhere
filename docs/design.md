# Design

## Goal

Run an existing Kettle transformation, unchanged, on Databricks serverless and on Apache Flink, in batch and in
streaming mode, and say before the run what will and will not work.

## Decisions

### 1. Compile to a plan, then to SQL

`.ktr` becomes a `Plan`: nodes, edges with named ports, typed schemas, and a small expression language (`Expr`).
Backends only see the plan. The plan has a versioned JSON form so other tools can read it.

### 2. SQL is the first target, not a Spark application

Databricks serverless compute does not run your own jars or arbitrary JVM code on executors. A Spark application that
embeds Kettle step classes, which is the usual design, cannot run there. SQL can.

| | Spark app with Kettle steps | Generated SQL |
|---|---|---|
| Serverless Databricks | no | yes, through the SQL Statement Execution API |
| Classic clusters | yes | yes |
| Flink | needs a second runtime | Flink SQL for the relational part |
| Arbitrary Kettle steps | yes | only steps that have a SQL form |

The last row is the price. Unsupported steps are reported by name. A later phase can add an opt-in path that runs
Kettle step code on classic compute for those steps, and the plan already has room for a node class that says so.

### 3. One statement per sink, each self-contained

A SQL warehouse statement does not see temporary views from another statement. Each sink therefore becomes one
`INSERT OVERWRITE DIRECTORY ... WITH <ctes> SELECT ...` that contains everything it needs. A node that feeds two sinks
is computed twice. That is simple and correct. Staging into a Delta table is the planned optimization.

### 4. Kettle semantics are part of the plan contract

Where Kettle and SQL disagree, the plan follows Kettle (see `Expr` Javadoc), and backends must lower it exactly:

- Comparisons are two-valued. NULL is the smallest value and equals NULL.
- Arithmetic returns the type of the left operand. Integer division truncates.
- Empty CSV cells are NULL for every type.
- A boolean text value is true for `Y`, `YES`, `TRUE`, `1` (any case), false for any other non-empty text.
- Text output uses `yyyy/MM/dd HH:mm:ss.SSS` for dates and `Y` / `N` for booleans.

Each rule has a test that runs on a local Spark.

### 5. Order is tracked, not assumed

A `WITH` clause does not keep row order, and the optimizer may drop an `ORDER BY` inside it. The lowering tracks which
sort keys still hold after each node and applies `ORDER BY` in the sink statement. If a later step breaks the order,
`ktra` warns.

### 6. Never guess

The compiler returns an error, with the step name, for anything it cannot reproduce: unsupported step types, steps
that send rows to several steps in "distribute" mode, several incoming hops, unsupported options (append, split,
compression, collation sort, a decimal symbol other than `.`, and so on).

### 7. Security

- Credentials are references (`env:`, `file:`). A value given where a reference is expected is refused, and its text
  is not repeated in the message.
- A credential is wrapped in `Secret`, whose `toString` is redacted. The `Authorization` header is never logged.
- The workspace URL must be `https`, with no user info, path or query.
- `.ktr` XML is parsed with DOCTYPE and external entities disabled.

## Flink

Flink is a dialect of the same SQL lowering. The plan, the CTEs and the Kettle rules are shared. Only the differences
are in `FlinkFlavor`: string escaping, `IS NOT DISTINCT FROM` for null-safe equality, `POSITION` and `RIGHT` for
contains and ends-with, `TO_DATE` for date patterns that have no time part, and DDL for sources and sinks, because Flink
reads and writes files through tables.

Batch runs today. It needs Flink 2.4 or later, the first release with `csv.ignore-first-line`. Flink's CSV writer cannot
write a header and quotes more eagerly than Kettle. Both are reported or documented. A global sort keeps its order by
writing with one sink task.

Streaming runs for transformations whose steps work row by row. The rules are in `StreamingRules` and are shown by
`ktra check --mode streaming`: a step that needs all rows (Sort, Unique Rows), needs a window (Group By) or has to
change rows it already sent (outer joins) is refused with the reason. An inner join is allowed with a warning about its
unbounded state.

The input is a watched directory (`source.monitor-interval`), and the output adds part files that are committed when a
checkpoint completes. A streaming run appends and never overwrites. Jobs are started through the SQL Gateway without
waiting, and are listed and stopped through it too.

A run can start from a savepoint (`--from-savepoint`), which stops files that were already read from being read again.
Restart from a savepoint, and recovery from a TaskManager crash, were tested on a real cluster with no row lost or
written twice (`scripts/flink-restart-test.sh`). That is for one cluster, one parallel task and a local file system, so
it is not a general guarantee.

Kafka input and output run on Flink streaming. Kettle's consumer hands batches to a sub-transformation, so the compiler
reads that file and makes its steps part of the plan (the input step receives the Kafka rows, `SUB_STEP` names the step
the following hops start from). All outputs of a streaming program run as one job, so one consumer reads each topic.
Delivery is at-least-once by default: offsets commit at checkpoints. With `--kafka-delivery exactly-once` the sink uses
transactions, and a reader with `isolation.level=read_committed` sees each message once. Kafka over SASL and SSL works,
with the secrets by reference. Tumbling windows for Group By work (processing or event time).

Not done: sliding and session windows, and a restart test with more than one parallel task or on object storage.

## Open questions

- Does the real Kettle engine agree with every rule in section 4? The Kettle source was read to derive them. A run
  of Kettle on the examples is the check, and the expected files should then come from it.
- Merge Join with NULL keys: answered. Real Kettle (Pan, PDI 10.1) joins a NULL key with a NULL key in all four join
  types, so the join condition is null-safe (`examples/joinnull`).
- How much of a transformation must be SQL-expressible before an opt-in classic-compute path is worth building.
