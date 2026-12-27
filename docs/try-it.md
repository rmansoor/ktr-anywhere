# Try it: build ktr-anywhere, run on Databricks, run from Spoon

Each step says what you should see. If something differs, note the step number and what you saw.

## 0. What you need

- Java 21 (`java -version` shows 21), Maven 3.9 or later, git.
- A PDI 10.1 install: its `data-integration` folder. Below it is `$PDI`.
- Databricks: the workspace URL, a SQL warehouse ID (serverless works), a token in a file only you can read
  (`chmod 600`), and a Unity Catalog volume you can write to. Below they are `$HOST`, `$WH`, `$TOKEN_FILE`, `$VOL`.

```
export PDI=/path/to/data-integration
export HOST=https://dbc-....cloud.databricks.com
export WH=your-warehouse-id
export TOKEN_FILE=$HOME/.ktra/databricks-token
export VOL=/Volumes/your_catalog/your_schema/your_volume/try
```

## 1. Get the code

```
git clone https://github.com/rmansoor/ktr-anywhere.git
cd ktr-anywhere
```

## 2. Build and test (no PDI, no cloud)

```
mvn -B verify
```

The first build downloads Spark and Flink for the local tests, and takes several minutes. You should see
`BUILD SUCCESS`. The tests run every example on a local Spark and a local Flink.

## 3. Try the command line

```
java -jar ktra-cli/target/ktra.jar check examples/orders/orders.ktr
java -jar ktra-cli/target/ktra.jar sql   examples/orders/orders.ktr -P INPUT_DIR=$VOL/in -P OUTPUT_DIR=$VOL/out
```

`check` ends with `OK: 7 steps, 2 output(s)`. `sql` prints two `INSERT OVERWRITE DIRECTORY` statements.

## 4. Run on Databricks from the command line

Upload `examples/orders/orders.csv` to `$VOL/in/orders.csv`, in the Databricks UI (Catalog > your volume > Upload) or:

```
curl -X PUT -H "Authorization: Bearer $(cat $TOKEN_FILE)" --data-binary @examples/orders/orders.csv \
  "$HOST/api/2.0/fs/files$VOL/in/orders.csv?overwrite=true"
```

Save a target and run:

```
java -jar ktra-cli/target/ktra.jar target add "Databricks try" --kind databricks \
  --host $HOST --warehouse $WH --token-ref file:$TOKEN_FILE
java -jar ktra-cli/target/ktra.jar run examples/orders/orders.ktr --target-name "Databricks try" \
  -P INPUT_DIR=$VOL/in -P OUTPUT_DIR=$VOL/out
```

You should see `[Out] SUCCEEDED` and `[Rejected] SUCCEEDED`. In the volume, `out/customer_totals` holds one part file
with the same rows as `examples/orders/expected/customer_totals.csv`.

## 5. Build the Spoon plugin

Close Spoon first. Then:

```
mvn -B -Pspoon -Dpdi.home=$PDI verify
```

You should see `BUILD SUCCESS` and the file `ktra-spoon/target/ktra-spoon-plugin.zip`. The build includes a test that
starts PDI 10.1 with the plugin, so it needs your PDI license in your Kettle folder, as Spoon does. It writes nothing
to that folder.

If the build stops with "No kettle-core-10.1.0.0-1.jar", your PDI has other jar versions. Look in `$PDI/lib` and add
the matching `-D` options, for example `-Dpdi.version=10.1.0.0-317 -Dpdi.jackson.version=2.17.2
-Dpdi.jface.jar=org.eclipse.jface-3.30.0.jar`. On Linux add `-Dswt.jar.path=$PDI/libswt/linux/x86_64/swt.jar`.

Optional: the same test can send its run to Databricks:

```
mvn -B -Pspoon -Dpdi.home=$PDI verify -Dktra.it.host=$HOST -Dktra.it.warehouse=$WH \
  -Dktra.it.tokenRef=file:$TOKEN_FILE -Dktra.it.input=$VOL/in -Dktra.it.output=$VOL/spoon-it/out
```

## 6. Install the plugin

The short way, which also does step 5 (the build), saves your token path and a target, and checks the tool:

```
scripts/install.sh --pdi $PDI --target "Databricks spoon" --host $HOST --warehouse $WH --prompt-token
```

Add `--dry-run` first to see what it would do. The steps below are the same thing by hand.

```
unzip -o ktra-spoon/target/ktra-spoon-plugin.zip -d $PDI/plugins
ls $PDI/plugins/ktra-spoon $PDI/plugins/ktra-spoon/cli
```

You should see `ktra-spoon-0.1.0-SNAPSHOT.jar` and `cli/ktra.bin`. It has to be in `$PDI/plugins`, not
`~/.kettle/plugins`.

## 7. Use it in Spoon

1. Start Spoon (`$PDI/spoon.sh`).
2. Tools > **Databricks and Flink targets (ktra)...** A dialog opens with an empty list on the left.
3. Fill in: Name `Databricks spoon`, Kind Databricks, Workspace URL `$HOST`, SQL warehouse ID `$WH`, Token location
   `file:` followed by the full path of your token file. If the dialog shows a "Java 21 folder" field, Spoon runs on
   Java 17: give the folder of a Java 21 install. Press **Save**.
   You should see "Saved. Choose 'Databricks spoon' as the run configuration in the Run dialog", and the name in
   the list. (The target from step 4 is in the list too.)
4. Close the dialog. File > Open `examples/orders/orders.ktr` from your clone.
5. Run (F9). In the Run dialog:
   - Run configuration: choose **Databricks spoon** (it is in the list next to "Pentaho local").
   - Parameters tab: `INPUT_DIR` = `$VOL/in`, `OUTPUT_DIR` = `$VOL/spoon/out` (type the real paths).
   - Press Run.
6. A window titled "ktra: orders_by_customer on Databricks spoon" opens. You should see lines such as
   `[Out] submitted ...`, `[Out] SUCCEEDED`, and at the bottom "Finished". Spoon itself does not run the
   transformation: the step metrics in Execution Results stay empty.

## 8. Please tell me

1. Did the menu item appear in Tools?
2. Did the dialog look right (fields readable, nothing cut off)? Did switching Kind to Flink show the Flink fields?
3. Did Save work, and did a bad value (for example Token location `dapi123`) show an error?
4. Was the target in the Run dialog's run configuration list?
5. Did the window open and show the output, and end with "Finished"?
6. Did Spoon also start a local run (step metrics, errors in Logging)? It should not.
7. Run it again and press **Stop** while it shows PENDING or RUNNING. Does it end with "Failed (exit code ...)"?
8. Optional: a job. Create a job with START, then a Transformation entry for `orders.ktr` with run configuration
   `Databricks spoon`, then a Write To Log entry on the success hop and another on the failure hop. Add the job
   parameters `INPUT_DIR` and `OUTPUT_DIR` with the paths from step 5. Run the job. The Logging tab should show the
   ktra output lines from the entry, then the success hop's message. Then set `INPUT_DIR` to a folder that does not
   exist and run again: the entry should fail with "failed (exit code 1)" and the job should take the failure hop.
   Run once more and press Stop while the entry runs: it should end with "the job was stopped".

## 9. Optional: compare with real Kettle

Real Kettle output for every example is already in `examples/*/kettle`, and the build compares ktra with it. To
make those files again with your own PDI:

```
JAVA_HOME=/path/to/java17 scripts/kettle-goldens.sh $PDI
git diff --stat examples
mvn -B -pl ktra-parity,ktra-parity-flink -am test
```

`git diff` should show no change, and the tests should pass. Send me any difference.

Newer examples to try on Databricks (upload the input file to `$VOL/...` first, as in step 4):

| Example | What to look at |
|---|---|
| `examples/lines/lines.ktr` | CSV with empty, short and quoted lines: same rows as `examples/lines/kettle/lines.txt` |
| `examples/select/select.ktr` | Select Values type changes: same text as `examples/select/kettle/select_meta.txt` |
| `examples/sequence/sequence_file.ktr` | Add Sequence in file order: same as `examples/sequence/kettle/numbered.txt` |
| `examples/upsert/upsert.ktr` | Insert/Update: create `ktra_upsert` with the start rows in the file's description, run with `-P SCHEMA=your_catalog.your_schema`, compare with `examples/upsert/kettle/table.txt` |
| `examples/types/types.ktr` | Table Input types: run `ktra schema` first; strings come out padded to 255 as in Kettle |

## 10. Clean up

- Delete the targets in the dialog (it removes their run configurations too), or
  `java -jar ktra-cli/target/ktra.jar target remove "Databricks try"`.
- Remove the plugin: `rm -rf $PDI/plugins/ktra-spoon`.
- The targets file is `~/.kettle/ktra-targets.json`.
