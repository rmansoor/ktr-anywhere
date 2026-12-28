# Corpus measurement (2026-12-27)

`ktra corpus DIR` compiles every `.ktr` under a folder and lowers it to Databricks SQL. Nothing is run. It counts files
that compile, groups the reasons the rest do not, and removes blockers one at a time (the one that frees the most files
first) to show how coverage would grow. Only these aggregate numbers are kept here. The third-party files are not in
this repository.

## What was measured

| Set | Files | Notes |
|---|---|---|
| PDI 10.1 samples | 189 | Feature demos |
| QA integration | 150 | All `integration` tests of one team's QA repository |
| QA production-like | 62 | The ETL-Datasources and OLTP2OLAP subfolders |
| Open source | 2,412 | 212 public GitHub repositories, at most 30 files each. Forks and copies of Pentaho, and files identical to the PDI samples or to each other, were dropped |
| Open source, "real" subset | 2,005 | Same, without repositories whose name or description contains a course, demo, sample or test word |

The "real" subset is a keyword filter that I wrote. It is a judgment, not a fact about each repository.

## Result today

| Set | Compile as they are | Compile after setup (parameters, saved schema) |
|---|---|---|
| PDI samples | 0 of 189 | 0 |
| QA integration | 0 of 150 | 0 |
| QA production-like | 0 of 62 | 0 |
| Open source | 0 of 2,412 | 2 (0.1%) |

## After removing the five best removable blockers

"Removable" is my classification. Never removable (scripting steps, Excel, Cassandra, Cube, Mongo, bulk loaders,
HTTP, sub-transformation mapping, JSON and XML input, unreadable XML, steps with no sink):

* **Strict**: a connection to any other database is also not removable (the data lives elsewhere).
* **Optimistic**: such a connection is removable (data moved or read through a JDBC or federation connector).
* **Everything**: nothing is excluded. This is an upper bound that no plan would reach.

| Set | Strict | Optimistic | Everything |
|---|---|---|---|
| PDI samples | 6% | 6% | 15% |
| QA integration | 7% | 7% | 9% |
| QA production-like | 8% | 11% | 21% |
| Open source | 2% | 15% | 17% |
| Open source, "real" subset | 2% | 16% | 18% |

## Largest blockers (files that have them)

* Open source: connection to MySQL 627, PostgreSQL 506, Modified JavaScript 376, Get Variables 335, Data Grid 199,
  Write To Log 184, Excel Input 178, Dimension Lookup 160, `Null if` or `Default` 120, several incoming hops 108.
* QA production-like: connection to MySQL 32, Abort 25, Merge Rows 17, `Null if` or `Default` 7, Cube Input and Output 7.
* PDI samples: Modified JavaScript 46, several incoming hops 21, Data Grid 18, forced enclosure 16.

## Cost of the top five (my estimates, not measured)

| Blocker | Days |
|---|---|
| Another database as a source (MySQL, PostgreSQL, Oracle, SQL Server): connector, credentials by reference, type mapping, tests | 10 to 15 for the first, 2 to 3 for each next |
| Dimension Lookup / Update | 8 to 10 |
| Execute SQL | 3 |
| Data Grid | 2 |
| Get Variables, Set Variables | 2 to 3 |

## Rule and outcome

Rule: coverage after the top five of at least 40% means continue as a push-down compiler. Below 15% means stop adding
steps. In between means hybrid.

Every set is below 15% except the open-source set in the optimistic case (15% and 16%), which sits on the boundary
and depends on reading other databases from Databricks. Even with every blocker removable, no set passes 21%. The
outcome is **below 15%: stop adding steps**.

## Two blockers that ktra caused

The first runs of this measurement showed two blockers that were ktra bugs. Both are fixed and are not counted above.

* Table Output refused `tablename_in_table`. Its Kettle default is `Y`, and Kettle reads it only when
  `tablename_in_field` is `Y`. It blocked 712 open-source files.
* The Calculator copy operation is `COPY_FIELD` in Kettle, and ktra expected `COPY_OF_FIELD`. It blocked 62 files.
  Pan accepts `COPY_FIELD` (checked with the formats example).

Not yet checked against Kettle: `Unsupported value type: None` (51 open-source files, a Calculator whose value type is
`None`, mostly `UPPER_CASE`, `MONTH_OF_DATE` and `YEAR_OF_DATE`). It is counted as a blocker, and the Kettle result type
for it is unknown.
