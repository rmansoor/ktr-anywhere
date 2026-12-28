# ktr-anywhere

Run Pentaho Data Integration (Kettle) transformations (`.ktr`) on Databricks **serverless** and on Apache Flink (batch today, streaming next).

A `.ktr` is compiled into an engine-neutral plan. A backend turns the plan into SQL for the target engine.
On Databricks the SQL runs on a serverless SQL warehouse through the Statement Execution API, so no jar,
cluster library or driver application is installed anywhere.

This is a from-scratch design. It does not use the Kettle engine, and it reads `.ktr` files with its own parser.

## Status

Early. What works today, and how it was checked:

| Part | State | Checked by |
|---|---|---|
| `.ktr` to plan compiler | 29 step types (table below). On the 189 sample transformations that ship with PDI 10.1 CE, none compiles yet (see "How much of a real estate runs"). A step setting that ktra does not read and that is not at Kettle's default is reported as a warning | unit tests on the example transformations |
| Spark SQL backend (Databricks and open source Spark dialects) | works | the example transformations and the semantics cases run on a local Apache Spark 4.0.1 and match the expected files |
| Databricks serverless submitter (SQL Statement Execution API, OAuth M2M or token) | works | both example transformations ran on a Databricks serverless SQL warehouse (Unity Catalog volume for input and output) and their output equals the expected files. Also unit tests against a local fake workspace. OAuth M2M is only tested against the fake |
| Flink SQL backend, batch mode | works. Needs Flink 2.4 or later for CSV files with a header | the example transformations and the semantics cases run on a local Flink 2.4.0 and match |
| Flink submitter (SQL Gateway REST API) | works | unit tests against a fake gateway, and the orders example on a real local Flink 2.4.0 cluster (jobs `FINISHED` in the cluster, output as expected, a missing file reported with a readable message) |
| Kafka input and output | works on Flink streaming | `scripts/kafka-test.sh` runs the Kafka example against a real Kafka broker in Docker and a real Flink cluster. Messages already on the topic, new ones added while it runs, a message without a key, the topic, partition, offset and timestamp fields, and a restart from a savepoint (8 messages, each once). `scripts/kafka-secure-test.sh` runs it against a broker that only accepts SASL_SSL: SCRAM-SHA-512 and PLAIN logins over TLS with a trust store and the host name check, a wrong password refused by the broker, and a TaskManager crash between checkpoints. In that crash the at-least-once job sent 100 messages twice (203, 103 different), and a read_committed reader of the exactly-once job saw each of the 103 once. No password showed in anything ktra printed |
| Flink streaming | works for row-by-row transformations | a streaming job on a real local Flink cluster read a file at start and a second one added while it ran, committed the right rows, and was listed and stopped with `ktra jobs` and `ktra stop`. The same flow runs in CI on a local Flink, three out of three times. Restart from a savepoint, and recovery after a TaskManager crash, were tested on a real cluster with no row lost or written twice (`scripts/flink-restart-test.sh`, not part of CI because it needs a Flink install) |
| Table Input and Output | works | the table example ran on local Spark and on a Databricks serverless warehouse: schema capture, drift check, truncate and write |
| Spoon plugin for PDI 10.1 (run from the Run dialog) | works below the user interface | unit tests with PDI 10.1's own classes. An integration test loads the packaged plugin into a real PDI 10.1 environment next to all of PDI's plugins, fires Spoon's run extension point with Spoon's own run configuration handler, and the run went to Databricks serverless with output equal to the expected file. **Not tested: the menu item, the targets dialog and the progress window. They need a person to click through Spoon once** |
| Real Kettle comparison | matches | `scripts/kettle-goldens.sh` runs the orders, join, clean, route, concat and formats examples in real PDI 10.1 (Pan), and its output is in `examples/*/kettle`. The parity tests compare ktra with all 13 outputs on local Spark and Flink (join and route as sorted rows). `formats` covers field lengths, precisions and masks |

## How much of a real estate runs

The examples in this repository run and match Kettle. Real transformations are another matter. Measured on 2026-12-27
with `ktra check` on every `.ktr` in the `samples` folder of PDI 10.1 CE (189 files): **0 compile**. These are feature
demos, so they lean towards unusual steps, but the blockers are everyday ones:

| Blocker (count of steps or files) | Why |
|---|---|
| Step types ktra does not have (368 steps): Modified JavaScript, Data Grid, Excel Input, Get data from XML, User Defined Java Class | Scripts and file formats do not turn into SQL, or are not built yet |
| Several hops into one step (74 files) | Kettle merges the rows; not built yet |
| `Null if` or `Default` on an output field (60), forced enclosure (18) | Text output options not built yet |
| Group By aggregate types (16), date constants (15), other database connections (13) | Not built yet, or the query would run on the wrong engine |

So "run unchanged `.ktr` files" is true for the supported steps and options and for the examples, and `ktra check`
tells you before a run which file is outside them. To count a folder of your own, run `ktra check` over it and look at
the `ERROR` lines; this number is the one to watch, not the list of steps.

A larger measurement is in [docs/corpus-report.md](docs/corpus-report.md): 0 of 189 PDI samples, 0 of 150 QA files,
0 of 62 production-like QA files and 0 of 2,412 open-source files compile today. With the five best removable
blockers gone, coverage would be 2% to 21%, below the 40% bar for a general push-down compiler. Run it on your own
folder with `ktra corpus DIR`.

## Quick start

Step by step, including Databricks and Spoon: [docs/try-it.md](docs/try-it.md).

Needs Java 21 and Maven.

```
mvn -B verify
java -jar ktra-cli/target/ktra.jar check examples/orders/orders.ktr
java -jar ktra-cli/target/ktra.jar sql   examples/orders/orders.ktr \
     -P INPUT_DIR=/Volumes/main/etl/raw -P OUTPUT_DIR=/Volumes/main/etl/out
java -jar ktra-cli/target/ktra.jar sql   examples/orders/orders.ktr --dialect flink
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

Run on a Flink cluster through its SQL Gateway (Flink 2.4 or later, batch mode). The paths in the transformation
must be visible to the cluster, for example `s3://` or a shared file system:

```
java -jar ktra-cli/target/ktra.jar run examples/orders/orders.ktr --target flink \
     --gateway https://flink-gateway.example.com:8083 -P INPUT_DIR=s3://bucket/in -P OUTPUT_DIR=s3://bucket/out
```

The gateway has no login of its own. A plain `http` gateway is accepted only on this machine, or with
`--allow-insecure-http true`. If the gateway sits behind a proxy that wants a bearer token, give it with
`--gateway-token-ref file:/path`.

### Kafka

```
ktra check  kafka.ktr --mode streaming
ktra run    kafka.ktr --target flink --mode streaming --gateway https://... -P BOOTSTRAP=broker:9092
```

Flink needs its Kafka connector jar in `lib` (`flink-sql-connector-kafka`, 4.0.1-2.0 was used with Flink 2.4.0).

- **Consumer.** In Kettle the Kafka Consumer runs a sub-transformation on batches of messages. Here the
  sub-transformation file is read and its steps become part of the plan. Its "Get rows from result" step receives the
  Kafka fields, and the rows that leave the consumer come from the result step (`SUB_STEP`). A step name that is used
  in both files is an error: rename one. Batch size and duration do not apply, because rows flow on continuously.
- **Producer.** Sends the message field, with the key field as the key. An empty key is sent as no key, as in Kettle.
- **Options.** `auto.offset.reset` (earliest or latest), `isolation.level` (consumer), and the login and TLS options
  below. Any other option is refused by name. Named clusters, binary keys and messages are refused.
- **Login and TLS.** Set them in the step's Options tab, as for classic Kettle: `security.protocol` (`SSL`,
  `SASL_SSL`, `SASL_PLAINTEXT`), `sasl.mechanism` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), `sasl.jaas.config`
  with `PlainLoginModule` or `ScramLoginModule`, `ssl.truststore.*`, `ssl.keystore.*`, `ssl.key.password` and
  `ssl.endpoint.identification.algorithm`. Kerberos (GSSAPI) and OAUTHBEARER are refused.
- **Passwords are variables.** Each password must be a variable, never the password itself:

  ```
  sasl.jaas.config         org.apache.kafka.common.security.scram.ScramLoginModule required username="app" password="${KAFKA_PASSWORD}";
  ssl.truststore.password  ${TRUSTSTORE_PASSWORD}
  ```

  Classic Kettle reads the variables from `kettle.properties`. ktra reads them only from secret references, on the
  command line or saved on the target, and ignores a parameter of the same name:

  ```
  ktra run kafka.ktr --target flink --mode streaming ... \
    --secret KAFKA_PASSWORD=file:/run/secrets/kafka --secret TRUSTSTORE_PASSWORD=env:TRUSTSTORE_PASSWORD
  ktra target add "Flink prod" --kind flink --gateway https://... --secret KAFKA_PASSWORD=file:/run/secrets/kafka
  ```

  The plan, `ktra sql` and every log line show a placeholder such as `{{ktra-secret:KAFKA_PASSWORD}}`. The value is
  put in just before the statement is sent to the SQL Gateway, and is masked in anything ktra prints. The Flink
  cluster does get the value, as part of the table options of the job, like any Flink SQL Kafka table.
- **Files on the cluster.** Trust store and key store locations are read by the Flink TaskManagers, so the files must
  be at that path on every TaskManager.
- **Connector jar.** The login module is written with the class name of `flink-sql-connector-kafka`, which moves the
  Kafka client to `org.apache.flink.kafka.shaded.`. Write the usual name in the transformation; ktra changes it.
- **One job.** All outputs of a streaming program run as one Flink job, so there is one Kafka consumer. Separate jobs
  with one group id would overwrite each other's committed offsets.
- **Delivery.** The consumer commits offsets when a checkpoint completes. The Kafka sink is at-least-once by default:
  after a crash a message can be sent twice. With `--kafka-delivery exactly-once` (or saved on the target) the sink
  writes in Kafka transactions that are committed with each checkpoint, so a reader with
  `isolation.level=read_committed` sees each message once, one checkpoint later. It needs `--mode streaming`. The
  transactional IDs start with `ktra-<transformation name>-<step name>` (change it with
  `--kafka-transactional-id-prefix`): keep it the same when a job restarts, and different for two jobs that run at the
  same time. The transaction timeout is 15 minutes, the broker's default maximum, so keep the checkpoint interval
  well below it.
- A Kafka consumer needs `--mode streaming`. In batch mode it is refused.
- Tested with `scripts/kafka-test.sh /path/to/flink-2.4.0` (plain connection) and
  `scripts/kafka-secure-test.sh /path/to/flink-2.4.0` (SASL_SSL, a crash, exactly-once). They need Docker, start a
  broker in a container, and remove it at the end. Not tested: SCRAM-SHA-256, a key store (mutual TLS), Kafka with more
  than one broker or partition, and a cluster where the TaskManagers are on other machines.

### Streaming on Flink

```
ktra check  stream.ktr --mode streaming        # says what cannot stream, and why
ktra run    stream.ktr --target flink --mode streaming --gateway https://... \
            --monitor-interval "10 s" --checkpoint-interval "30 s"
ktra jobs   --gateway https://...
ktra stop   JOBID --gateway https://...
```

In streaming mode the file name of an input step is the **directory that is watched**. Each new file is read once. The
output is a directory that new part files are added to, and a part file appears when a checkpoint has completed.

- Steps that work row by row stream: Filter Rows, Select Values, Calculator, Value Mapper, If Null, String Operations,
  Replace in String, Number Ranges, Concat Fields, Switch/Case, Add Constants, Append Streams, Dummy.
- Refused, with the reason: Sort Rows and Unique Rows (they need all rows), Group By without a window (see below),
  outer joins (they change rows already sent). An inner join is allowed with a warning, because it
  keeps both inputs in memory for as long as the job runs.
- A streaming run does not overwrite. It adds files.
- **Group By windows.** Kettle has no window setting, so a Group By streams only with a tumbling window given to ktra:

  ```
  ktra window stream.ktr "Totals=1 min"                         # processing time; saved in stream.ktra.json
  ktra window stream.ktr "Totals=1 min,time=at,delay=5 s"       # event time from the field 'at'
  ktra run    stream.ktr --target flink --mode streaming ... --window "Totals=10 s"   # or only for this run
  ```

  A saved window (in `NAME.ktra.json`, next to the file) is used by every run, also from Spoon; `--window` wins over
  it. The output has `window_start` and `window_end` (dates) after the group fields; `start=` and `end=` rename
  them. A window is written once it is complete: for processing time at the end of the window by the clock, for
  event time when the watermark (the latest time seen minus the delay) passes the end. A row that comes after its
  window was written is dropped, as Flink does.
  - Event time is a date field of a CSV or Text File Input (read with its format), or the Kafka Consumer's timestamp
    field. Between the input and the Group By only row-by-row steps are allowed, so the time stays usable.
  - Checked on a local Flink (`FlinkStreamingTest`: windows and a dropped late row from CSV event time; processing
    time) and on a real Kafka broker and Flink cluster (`scripts/kafka-test.sh`: counts per key and window from the
    Kafka timestamp, `examples/kafka/kafka_window.ktr`).
- Restart and recovery are covered by `scripts/flink-restart-test.sh /path/to/flink-2.4.0`. It starts a cluster,
  and checks two cases on the stream example, with no row lost and none written twice:
  - stop with a savepoint (`ktra stop JOBID --savepoint true`), add a file, start again with
    `--from-savepoint PATH`
  - `kill -9` of the TaskManager shortly after a new file arrives, then a new TaskManager. Flink restores the job from
    its last checkpoint
  Without the savepoint, a restarted job reads every file again, so the rows are written twice. The script shows
  this too. The cluster needs a savepoint directory (`execution.checkpointing.savepoint-dir`) and, for crash
  recovery, a restart strategy and a checkpoint directory.
- These tests used one cluster on one machine, one parallel task, a local file system and the stream example. They
  show the behavior for that setup. They do not prove it for other sources, sinks or file systems.
- A crash can leave a hidden, unfinished part file (its name starts with a dot). Downstream readers do not see it.

## Spoon (PDI 10.1)

The `ktra-spoon` plugin lets you pick a Databricks or Flink target as the run configuration in Spoon's Run dialog.

**Install with the script.** Close Spoon, then:

```
scripts/install.sh --pdi /path/to/data-integration --target "Databricks prod" \
  --host https://dbc-....cloud.databricks.com --warehouse WAREHOUSE_ID --prompt-token
```

It checks Java 21, Maven and the PDI folder, builds the plugin against the jars of your PDI, backs up and replaces an
older ktra plugin, installs the command line tool at `~/.ktra/bin/ktra`, keeps the token in a file only you can read
(`--prompt-token` asks for it, hidden; it never goes on a command line), saves the run target, and checks that the tool
works. `--dry-run` shows the steps without doing them, `--zip FILE` installs a plugin you built before, `--build-only`
only builds, and `--uninstall` removes it again. For a Flink target use `--kind flink --gateway URL`.

**Install by hand.** Build it against your PDI install, then unzip it into PDI's `plugins` folder:

```
mvn -B -Pspoon -Dpdi.home=/path/to/data-integration verify
unzip ktra-spoon/target/ktra-spoon-plugin.zip -d /path/to/data-integration/plugins
```

It must go in `data-integration/plugins` (it creates `plugins/ktra-spoon`). Spoon looks for its menu plugins only
there, not in `~/.kettle/plugins`.

**Use.**

1. Tools > Databricks and Flink targets (ktra)... Add a target: a name, Databricks or Flink, and its settings. A
   credential is never typed here: give where it is (`env:NAME` or `file:/path`). Saving runs `ktra target add`, so
   the same checks apply as on the command line, and it adds a run configuration of the same name.
2. Save the transformation (ktra runs the saved `.ktr` file).
3. Run it, and choose the target as the run configuration. A window shows the output of ktra, with a Stop button.
   Stop ends ktra, which cancels what is running on the cluster.

**How it works.** The plugin is a thin layer for Java 17. It starts the ktra command line (`plugins/ktra-spoon/cli/ktra.bin`)
in its own process: `ktra run FILE --target-name NAME`, with the Run dialog's parameters in a temporary file that only
you can read. So it shares no library with PDI, and runs exactly what the command line runs. ktra needs Java 21: Spoon's
own Java when it is 21, else `KTRA_JAVA_HOME`, or the Java 21 folder set in the targets dialog.

Each target is also a run configuration entry with local, remote and clustered execution all off, so Spoon runs nothing
itself when it is chosen. The plugin's extension point does the run.

**Limits.**

- A Transformation job entry can name a target as its run configuration. When the job runs,
  the entry runs the transformation with ktra and waits. The entry gets the job's parameter values. A failed run fails
  the entry, so the job follows its failure hop. Stopping the job stops ktra, which cancels what runs on the cluster.
  The entry returns no result rows or files to the job, and its row counts stay at zero.
- A whole job, or a Job entry, cannot run on a target. That fails with a clear message.
- Files only, not a repository.
- The transformation's Logging tab stays empty. The output is in the ktra window and in Spoon's log.
- If the run configuration of a target is changed in Spoon's own run configuration dialog, the run is refused. Save
  the target again in the ktra dialog.
- The menu item, the dialog and the progress window are not tested by the build. Click through them once after
  installing.

**Command line.** Targets work without Spoon too:

```
ktra target add "Databricks prod" --kind databricks --host https://... --warehouse ID --token-ref file:/path
ktra target list
ktra run orders.ktr --target-name "Databricks prod" -P INPUT_DIR=/Volumes/...
```

Targets live in `ktra-targets.json` in the Kettle directory (`$KETTLE_HOME/.kettle` or `~/.kettle`), or in `$KTRA_TARGETS`.

## How it works

![Architecture](docs/images/architecture.png)

More pictures: [a run from Spoon](docs/images/spoon-run.png), [how results are checked against Kettle](docs/images/parity.png),
[streaming on Flink](docs/images/streaming.png). They are drawn by `scripts/diagrams/Diagrams.java`
(`java -Djava.awt.headless=true scripts/diagrams/Diagrams.java docs/images`).

```mermaid
flowchart LR
  KTR[".ktr file"] --> C["ktra-compiler<br/>parse, check, report"]
  C --> P["Plan (ktra-ir)<br/>typed graph + JSON"]
  P --> S["ktra-sql<br/>Spark SQL, one statement per output"]
  P --> F["ktra-sql Flink dialect<br/>Flink SQL, batch"]
  S --> D["ktra-databricks<br/>Statement Execution API"]
  D --> W[("Serverless SQL warehouse<br/>Unity Catalog volumes")]
  S --> L["local Spark and local Flink<br/>(parity tests)"]
```

Why SQL and not a Spark application: serverless compute does not let you install jars or run your own JVM code on
executors, which rules out the usual design that ships Kettle step classes to the cluster. A relational plan lowered
to SQL needs nothing installed, and the same plan is lowered to Flink SQL.

The cost is that a step must be expressible in SQL. A step that is not gets a clear error that names the step,
instead of a wrong result. See `docs/design.md` for the rules and the trade-offs.

## Supported steps

| Kettle step | Notes |
|---|---|
| CSV File Input | text, integer, number, big number, boolean, date columns. Empty cell is NULL, as in Kettle |
| Text File Input | one delimited file with at most one header line. Not fixed width, file masks, filters, row number or file name fields |
| Filter Rows | all comparisons with Kettle NULL rules, AND/OR/NOT/XOR, regex, like, contains, starts/ends with, in list, is null; true and false outputs. With no targets set, the rows that match go to the next steps, as in Kettle |
| Select Values | select, rename, remove, "include unspecified fields", length and precision on the Select tab. Meta-data tab: rename, length, precision, mask; text to Integer, Number, BigNumber (mask of 0 # , . and a - negative part) or Date; Integer, Number, BigNumber or Date to text (examples/select, compared with Pan). Other conversions, symbols, encodings, locales and storage types are refused by name. A Number or BigNumber read from a text file and made text with a mask keeps up to 50 decimals in Kettle; on Flink that needs the ktra Flink functions |
| Calculator | add, subtract, multiply, divide, constant, copy, abs, year, month, day of month, day of year, add days |
| Sort Rows | ascending and descending, case sensitive or not. Not "unique rows" |
| Group By | sum, average, min, max, count (values), count (rows), count distinct |
| Merge Join | inner, left, right, full outer |
| Value Mapper | in place or into a new field, empty-value mapping and default, on text and integer fields |
| If Null | "Fields" mode, for text, integer, number, big number and boolean fields |
| String Operations | trim and lower or upper case. Not padding, init cap, XML, digits or special characters |
| Replace in String | plain text or regular expression, case sensitive, in place or into a new field |
| Add Constants | text, integer, number, big number, boolean |
| Generate Rows | a number of rows with constant fields (text, integer, number, big number, boolean), as Add Constants. Not never-ending. Spark reads `range(n)`, Flink the built-in datagen connector; in streaming mode the job ends after the rows |
| Add Sequence | Kettle's counter: start, increment (also negative), maximum, after which it starts again (examples/sequence, compared with Pan). Rows are numbered in the order Kettle sees them: the sort order after Sort Rows; on Spark and Databricks also the order of the file, through steps that keep it; after Generate Rows any order (the rows are the same). Otherwise the step is refused, and on a stream. Not a database sequence; a shared counter name is ignored. Rows with the same sort key may be numbered in another order than Kettle's |
| Database Lookup | a table on the warehouse (Databricks and Spark only), keys with =, <>, <, <=, >, >=, LIKE, BETWEEN, IS NULL, IS NOT NULL, evaluated by the warehouse as Kettle's query would be; the first row by the order-by text (used as written: Kettle does not replace variables in it); defaults when nothing is found (a NULL key finds nothing); "fail on multiple results" stops the run; "do not pass the row" drops it. Values get the type set in the step and its default mask, no length, as PDI 10.1 gives them at run time. Needs the saved schema (ktra schema), like Table Input. The cache is not used (examples/dblookup, compared with what PDI 10.1 wrote on Databricks) |
| Stream Lookup | equal keys (NULL matches NULL, as in Kettle), values with defaults when no row matches; a match with a NULL value stays NULL. A key with several lookup rows takes the last one, as Kettle does: in the sort order after Sort Rows, or on Spark and Databricks in the order of the file. Where that order is not known (Flink without Sort Rows), a repeated key stops the run with the step named (examples/lookup, compared with Pan). Not on a stream |
| Append Streams | the head rows, then the tail rows. Both inputs need the same fields |
| Switch / Case | string and integer case values, several cases to one target, a NULL case, a default. Not "contains" |
| Unique Rows | whole-row comparison, with an optional count field. Not "compare some fields" or "redirect duplicates" |
| Number Ranges | `lower <= x < upper`, matching values joined with a comma, fallback value |
| Concat Fields | formatted mode (enclosing and quote doubling as Text File Output does it) and fast data dump, null text, removal of the used fields. Not trim, padding, number formats or locale symbols |
| Table Input | a query on the warehouse (Databricks and Spark only). Needs the saved schema, see "Table Input and Output" below. Not "execute for each row" or "insert data from step" |
| Table Output | `INSERT INTO` a table, `INSERT OVERWRITE` with "truncate". Fields go in by name, or as mapped with "specify database fields". Not partitioning, table name from a field, ignore errors or return keys |
| Insert/Update | a Delta `MERGE` (Databricks and Spark only): a found key gets the "update" fields, another row is inserted with all fields; "don't perform any updates" inserts only. Keys with `=` or `= ~NULL`. A NULL key is inserted, as in Kettle. Rows with the same key stop the run with the step named, because Kettle applies them one after another (examples/upsert, compared with the table PDI 10.1 left on Databricks). No rows are passed on after it |
| Kafka Consumer Input | Flink streaming only. Direct broker address, one or more topics, key and message as text or integer, topic, partition, offset and timestamp. The sub-transformation is read and becomes part of the plan. See "Kafka" below |
| Kafka Producer Output | Flink only, batch or streaming (a batch run ends after the last row). Sends a message field, with an optional key. No rows are passed on after it |
| Dummy | passes rows on |
| Text File Output | written as a directory of part files, not one file. Not "force the enclosure", padding or fast dump (these are errors) |

Everything else is reported as unsupported by `ktra check`.

## Table Input and Output

Kettle finds the columns of a Table Input query when it runs. A plan needs them earlier, so they are saved in a file
next to the transformation (`orders.ktr` has `orders.ktra.json`):

```
ktra schema orders.ktr -P SCHEMA=main.sales --host ... --warehouse ... --token-ref file:~/.ktra/databricks-token
git add orders.ktra.json
ktra check orders.ktr          # offline, uses the saved file
ktra run orders.ktr -P SCHEMA=main.sales ...
```

- `ktra schema` asks the warehouse for the columns with `DESCRIBE QUERY`. That does not run the query.
- The file stores a hash of the query as written, so `ktra check` finds a changed query without a connection. A
  parameter inside the query does not change the hash, so one file serves dev and prod.
- `ktra run` describes the query again before it submits anything and stops when a column was added, removed or
  changed type. Run `ktra schema` again, review the change, and commit it.
- The query is wrapped in casts to the saved types, so a table that changed fails the run instead of giving other
  types.
- Each column gets the type, length, precision and mask Kettle gives it from the database type (`source` in the
  file), as PDI 10.1 does through the Databricks JDBC driver: BIGINT is Integer with length 15, DOUBLE is Number with
  length 15, DECIMAL(p,s) is Integer when s is 0 and p at most 18, Number up to 15 digits and BigNumber above, and
  every string type has length 255. A text output with no fields listed pads strings to 255, as Kettle does
  (examples/types, compared with what PDI 10.1 wrote for the same query on Databricks).
- A hand-written file (`"origin": "declared"`) works the same way, and is the only option without a connection.
- The connection in the `.ktr` must be a Databricks connection, because the query runs on the warehouse and not on the
  database named there. Other types are refused unless you pass `--allow-foreign-connections true`.
- If the connection's host is not the workspace you are using, the command stops. Pass `--allow-host-mismatch true`
  to go on. Variables in the host are replaced first, as Kettle does (`<server>${DBX_HOST}</server>` with
  `-P DBX_HOST=...` or the parameter's default); a variable with no value stops the command too.
- Spark types map to Kettle types: integer types to Integer, float and double to Number, decimal as Kettle reads it (see above),
  string types to String, boolean to Boolean, date and timestamp types to Date. Arrays, maps, structs, binary and
  intervals are refused with the column name. Cast them in the query.
- Not on Flink: it cannot query catalog tables yet.

## Kettle behavior that this engine keeps

Kettle is not SQL. These differences are handled on purpose and are covered by tests:

- Comparisons: NULL is the smallest value and NULL equals NULL. A filter such as `qty > 0` therefore keeps or
  drops NULL rows the way Kettle does, not the way SQL does.
- Arithmetic takes the type of the left operand, and integer division truncates.
- Text output (Text File Output and Concat Fields) writes each value with its field's metadata, as Kettle does. The
  rules were checked against PDI 10.1 with `examples/formats`:
  - A field keeps the length, precision and mask (format) of the step that made it. CSV and Text File Input take them
    from the field list, Calculator and Add Constants from their rows. Value Mapper gives its new field the length of
    its longest value, Number Ranges 255, String Operations 100. Min and max copy the subject field; sums, averages and
    counts have none. A renamed field keeps them.
  - A listed field in the output step uses its own length and precision (an empty one is none), and its own format
    when it has one. With no fields listed, the stream's metadata applies.
  - Strings are padded with spaces, or cut, to the length. A NULL is empty, the field's "null if" text, or, for a
    listed string field with a length, spaces.
  - Numbers with a mask are written with it (a DecimalFormat pattern, rounded half-even). Without a mask but with a
    length, with the pattern Kettle builds: `42` with length 5 is ` 00042`, `15.5` with length 7 and precision 2 is
    ` 00015.50`. Without either: plain digits for an integer, and at least one and at most 10 decimals for a number,
    never scientific (`1e7` is `10000000.0`).
  - Dates with the mask, else `yyyy/MM/dd HH:mm:ss.SSS`. Booleans `Y`/`N`, or `true`/`false` with a length of 3 or more.
  - A value is enclosed only when it contains the separator or the enclosure, with enclosures inside it doubled, as in
    Kettle. On Flink ktra does this itself, because Flink's CSV writer would quote any value with a space, a point, a
    minus or a comma.
  - On Spark this uses `format_number`, which gives what DecimalFormat gives (`SparkNumberFormatTest`).
  - On Flink, give ktra the jar `ktra-flink-functions.jar` (built in `ktra-flink-functions/target`):
    `--flink-functions-jar PATH` adds it to the SQL Gateway session, and Flink ships it with the job. The path or URL
    must be readable by the gateway. If the jar is in Flink's `lib` folder instead, use `--flink-functions true`.
    Both can be saved on a target. Numbers are then written by DecimalFormat, exactly as Kettle writes them, with any
    pattern. Without the jar, ktra writes common patterns out in SQL (digits, grouping, decimals, a negative
    subpattern, text around the number) and refuses other masks by name. Then a number (double) is rounded on its
    decimal text: `2.675` with two decimals is `2.68`, where Kettle writes `2.67`. Integers and big numbers are exact
    either way.
  - Number rules assume a point as the decimal separator. Other decimal or grouping symbols in the output are refused.
- A sort followed only by row-wise steps keeps its order in the output. After a join the order is lost, and `ktra`
  warns.

## Known differences from a Kettle run

`ktra check` reports these as warnings or errors when they apply.

- Settings of a step that ktra does not read are listed in one warning per step, but only when they differ from what
  Kettle gives a new step (the defaults come from PDI 10.1, `scripts/kettle-step-defaults.sh`). A list of fields is
  checked by the step's own converter, item by item.
- Error handling (an error hop), step copies above 1 on steps that keep state, partitioning and cluster schemas are
  errors: Kettle applies them and ktra does not, so the result would differ.
- A text output with a file extension is written to a folder named `NAME.EXTENSION`, as Kettle names the file.
- A variable with no value in a file path is an error, not a warning.
- Merge Join joins a NULL key with a NULL key, as Kettle does (`examples/joinnull`, all four join types).

- Kettle's Group By and Merge Join expect sorted input and misbehave without it. This engine groups and joins
  correctly either way, so results can differ from a Kettle run that had unsorted input.
- A streaming run on Flink ends when the job is submitted, and the job goes on running on the cluster. In Spoon the ktra
  window then offers "Stop Flink job" (with an optional savepoint); on the command line use
  `ktra stop JOBID --target-name NAME` (or `--gateway URL`). Stopping the ktra window of a batch run cancels the job.
- A file path from a parameter that still has a relative default (such as `examples/orders`) gets a warning that names
  the parameter. A cluster or warehouse does not read paths relative to the transformation.
- Output is a directory of part files. On Spark each part has its own header line. Flink's CSV writer cannot write a
  header at all, so a header is left out and `ktra` warns.
- Flink's CSV writer puts quotes around every text value that contains a space, a digit, a point or another special
  character. Kettle quotes
  only when it must. The data is the same CSV, the bytes differ.
- Text encoding is UTF-8. Line ends follow the step's format, as in Kettle: DOS (the default of a new Text File
  Output in Spoon) is CR LF, UNIX or no format is LF. CR and None are refused. On Spark a DOS output is written with
  the text writer and a header line comes once, first; LF outputs write the header in each part file.
- CSV Input lines are split in SQL as Kettle 10.1 splits them, on Spark, Databricks and Flink: empty lines are
  skipped, a short line gives NULL for the missing fields, extra fields are dropped, and an enclosure counts only at
  the start of a field (examples/lines, compared with Pan's output). A value in enclosures that runs over a line end
  is not read as one value: Kettle joins the lines, ktra reads them as separate lines.
- Unique Rows removes all duplicates, not only neighbours, so it warns when its input is not sorted.
- A new field whose name already exists is an error. Kettle renames the new field to `name_1`, so the engine asks for a
  new name instead of guessing.
- An empty string is NULL after Value Mapper, String Operations and Replace in String, as in Kettle. Trim removes spaces
  only, not tabs.
- Number formats and locale-specific decimal symbols are not supported. A decimal symbol other than `.` is an error.

## Roadmap

1. Streaming, next: sliding and session windows, a Kubernetes operator
   submitter, a restart test with more than one parallel task and on object storage.
2. More steps: Stream Lookup, Database Lookup, JSON and Excel input.
3. Delta table input and output beyond SQL queries.

## Layout

| Module | What it holds |
|---|---|
| `ktra-ir` | plan model, expression model, schema inference, JSON |
| `ktra-compiler` | `.ktr` reader and step converters. No Kettle dependency |
| `ktra-sql` | plan to SQL: Databricks, Spark and Flink dialects |
| `ktra-databricks` | SQL warehouse client, OAuth, program runner, schema capture and drift check |
| `ktra-flink` | Flink SQL Gateway client and program runner |
| `ktra-secret` | a credential that never prints its value, and references to where one is stored |
| `ktra-cli` | `ktra` command, saved targets |
| `ktra-spoon` | Spoon plugin for PDI 10.1. Not in the default build: `-Pspoon -Dpdi.home=...` |
| `ktra-parity` | runs the examples and the Kettle-rule cases on a local Spark and checks the output |
| `ktra-parity-flink` | the same on a local Flink |
| `scripts` | `kettle-goldens.sh`: expected output from a real Kettle. `kettle-defaults.sh`: adds Kettle's default values to the steps of a hand-written `.ktr`, so Spoon and Pan can open and run it. `flink-restart-test.sh`, `kafka-test.sh`, `kafka-secure-test.sh` and `flink-functions-test.sh`: restart, Kafka and Kettle number formatting checks on a real Flink cluster |
| `examples` | sample transformations, data and expected output |

## License

Apache License 2.0.
