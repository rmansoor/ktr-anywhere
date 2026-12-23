# ktr-anywhere

Run Pentaho Data Integration (Kettle) transformations (`.ktr`) on Databricks **serverless** and, next, on Apache Flink.

A `.ktr` is compiled into an engine-neutral plan. A backend turns the plan into SQL for the target engine.
On Databricks the SQL runs on a serverless SQL warehouse through the Statement Execution API, so no jar,
cluster library or driver application is installed anywhere.

This is a from-scratch design. It does not use the Kettle engine, and it reads `.ktr` files with its own parser.

## Status

Early. What works today, and how it was checked:

| Part | State | Checked by |
|---|---|---|
| `.ktr` to plan compiler | 8 step types (table below) | unit tests on two example transformations |
| Spark SQL backend (Databricks and open source Spark dialects) | works | the example transformations run on a local Apache Spark 4.0.1 and match the expected files |
| Databricks serverless submitter (SQL Statement Execution API, OAuth M2M or token) | written | unit tests against a local fake workspace. **Not yet run against a real workspace** |
| Flink backend (batch and streaming) | not started | |
| Real Kettle comparison | not done | the expected output files in `examples/*/expected` were worked out by hand from the input data and the Kettle source, not produced by a Kettle run |

## Quick start

Needs Java 21 and Maven.

```
mvn -B verify
java -jar ktra-cli/target/ktra.jar check examples/orders/orders.ktr
java -jar ktra-cli/target/ktra.jar sql   examples/orders/orders.ktr \
     -P INPUT_DIR=/Volumes/main/etl/raw -P OUTPUT_DIR=/Volumes/main/etl/out
```

Run on a Databricks SQL warehouse (serverless works). Credentials are read from the environment or a file,
and are never accepted as command line values:

```
export DATABRICKS_HOST=https://dbc-1234.cloud.databricks.com
export DATABRICKS_WAREHOUSE_ID=<warehouse id>
export DATABRICKS_TOKEN=<token>            # or use --client-id with DATABRICKS_CLIENT_SECRET (OAuth M2M)
java -jar ktra-cli/target/ktra.jar run examples/orders/orders.ktr \
     -P INPUT_DIR=/Volumes/main/etl/raw -P OUTPUT_DIR=/Volumes/main/etl/out
```

## How it works

```mermaid
flowchart LR
  KTR[".ktr file"] --> C["ktra-compiler<br/>parse, check, report"]
  C --> P["Plan (ktra-ir)<br/>typed graph + JSON"]
  P --> S["ktra-spark<br/>Spark SQL, one statement per output"]
  P -.next.-> F["Flink backend<br/>Flink SQL / Table API"]
  S --> D["ktra-databricks<br/>Statement Execution API"]
  D --> W[("Serverless SQL warehouse<br/>Unity Catalog volumes")]
  S --> L["local Spark<br/>(parity tests)"]
```

Why SQL and not a Spark application: serverless compute does not let you install jars or run your own JVM code on
executors, which rules out the usual design that ships Kettle step classes to the cluster. A relational plan lowered
to SQL needs nothing installed, and the same plan can be lowered to Flink SQL later.

The cost is that a step must be expressible in SQL. A step that is not gets a clear error that names the step,
instead of a wrong result. See `docs/design.md` for the rules and the trade-offs.

## Supported steps

| Kettle step | Notes |
|---|---|
| CSV File Input | text, integer, number, big number, boolean, date columns. Empty cell is NULL, as in Kettle |
| Filter Rows | all comparisons with Kettle NULL rules, AND/OR/NOT/XOR, regex, like, contains, starts/ends with, in list, is null; true and false outputs |
| Select Values | select, rename, remove, "include unspecified fields". Not the metadata tab |
| Calculator | add, subtract, multiply, divide, constant, copy, abs, year, month, day of month, day of year, add days |
| Sort Rows | ascending and descending, case sensitive or not. Not "unique rows" |
| Group By | sum, average, min, max, count (values), count (rows), count distinct |
| Merge Join | inner, left, right, full outer |
| Text File Output | written as a directory of part files, not one file |

Everything else is reported as unsupported by `ktra check`.

## Kettle behavior that this engine keeps

Kettle is not SQL. These differences are handled on purpose and are covered by tests:

- Comparisons: NULL is the smallest value and NULL equals NULL. A filter such as `qty > 0` therefore keeps or
  drops NULL rows the way Kettle does, not the way SQL does.
- Arithmetic takes the type of the left operand, and integer division truncates.
- Text output writes dates as `yyyy/MM/dd HH:mm:ss.SSS` and booleans as `Y` and `N`.
- A sort followed only by row-wise steps keeps its order in the output. After a join the order is lost, and `ktra`
  warns.

## Known differences from a Kettle run

`ktra check` reports these as warnings when they apply.

- Kettle's Group By and Merge Join expect sorted input and misbehave without it. This engine groups and joins
  correctly either way, so results can differ from a Kettle run that had unsorted input.
- Output is a directory of part files, each with its own header line.
- Text encoding is UTF-8 and line ends are LF.
- Number formats and locale-specific decimal symbols are not supported. A decimal symbol other than `.` is an error.

## Roadmap

1. Run against a real Databricks serverless warehouse and record the result.
2. Real Kettle goldens: produce the expected files with Kettle itself and compare.
3. Flink backend, batch first, then streaming with checkpoints.
4. More steps: Text File Input, Table Input and Output, Value Mapper, String Operations, Append Streams.
5. Delta table input and output.

## Layout

| Module | What it holds |
|---|---|
| `ktra-ir` | plan model, expression model, schema inference, JSON |
| `ktra-compiler` | `.ktr` reader and step converters. No Kettle dependency |
| `ktra-spark` | plan to Spark SQL |
| `ktra-databricks` | SQL warehouse client, OAuth, program runner |
| `ktra-cli` | `ktra` command |
| `ktra-parity` | runs the examples on a local Spark and checks the output |
| `examples` | sample transformations, data and expected output |

## License

Apache License 2.0.
