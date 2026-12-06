# Write a staging notebook

At the end of this guide you have a staging notebook that the load runs: it reads the source,
returns the rows for one entity, and hands back a result with its row counts and its log. It is
for a user of the library connecting a source. The notebook's code is the same on every platform;
only how it receives its argument and ends differs, as
[Run your first load](run-your-first-load.md), step 2, shows.

## Before you start

- You have a load context that lists the notebook in `staging_context.stages`; see
  [Write a load context](write-a-load-context.md).
- A `spark` session is in scope, as it is in a Fabric or Databricks notebook.

## Steps

1. **Write the staging function.** The load calls it with four arguments and expects a DataFrame
   back:

   - `storage_path`: the `data_storage_path` the load was given, for building source paths;
   - `staging_context`: this stage's `staging_context` object from the load context, passed
     through unread, for your own settings, such as a region (the watermark comes as `hwm_context`);
   - `global_context`: the load's `source_system` and this stage's `staging_table_path`, and
     nothing else: `global_context` accepts no keys of your own;
   - `notebook_name`: the running notebook's name, or `None` when the platform cannot report it.

   The function may also declare `extensions_context`, the load's own data, handed over whole;
   see "What the notebook receives" below.

   Return the business columns and the business key, and leave the SCD columns to the load. Add
   `scdDeletedFlag`, `"Y"` for a deleted row, only if the source marks deletes; see
   [Run your first load](run-your-first-load.md), step 3.

   ```python
   from pyspark.sql import functions as F


   def stage_customers(storage_path, staging_context, global_context, notebook_name):
       region = staging_context.get("region", "EU")
       rows = spark.createDataFrame(
           [(1, "Ada", "EU"), (2, "Grace", "US")], "customer_id int, name string, region string"
       )
       return (
           rows.filter(F.col("region") == region)
           .select("customer_id", "name")
       )
   ```

   The `region` it reads is set on the stage's own `staging_context`, in the load context:

   ```json
   {
     "staging_context": {
       "stages": [{"nb_name": "NB_Stage_Customer_US", "staging_context": {"region": "US"}}]
     }
   }
   ```

   **What the notebook receives.** From a pipeline, `main` is given one JSON string,
   `stage_context_str`, that the load builds for this stage, with a section for each part of the
   load context a notebook may need. Run by hand, it may be given the load-entity JSON itself;
   see "Run it by hand" below. Either way the function gets the same arguments:

   | Section | Holds |
   |---|---|
   | `global_context` | `source_system` and this notebook's `staging_table_path` |
   | `staging_context` | the `staging_context` key of this stage's entry in `staging_context.stages`, `{}` when it has none |
   | `extensions_context` | the load's `extensions_context`, whole, `{}` when it has none |
   | `platform_context` | `data_storage_lakehouse_path` and `data_engineering_lakehouse_path`, set by the library |
   | `runtime_context`, `logging_context` | the load's run identity and logging settings |
   | `target_context` | `kind`; `business_key_column`, `source_system_column` and `correlation_id_column`; and under `properties`, `current_flag_column` for `scd1` and `scd2` and `deleted_flag_column` for those and the Data Vault kinds. A flag column is never sent for a kind that does not write it |
   | `hwm_context` | the load's watermark, only when the load has one |

   Your own data goes in the load context's `extensions_context`, not in `global_context`,
   which refuses a key it does not read. Declare `extensions_context` as a parameter, passable by
   keyword, to receive it, as `hwm_context` is received ([Run incremental
   loads](run-incremental-loads.md)):

   ```python
   def stage_with_rules(storage_path, staging_context, global_context, notebook_name, extensions_context):
       rules = extensions_context.get("acme.rules", {})
       return spark.createDataFrame([(1, "Ada")], "customer_id int, name string")
   ```

2. **Log to the result, if you want the notebook's log back in the load.** Pass
   `log_init_fn=init_logs` to the wrapper in the next step: it starts an in-memory session named
   from the load context's `log_file_name`, and `get_logs_json` hands that log back in the result.
   Anything the notebook prints travels back in the log's `stdout_tail`; the rest of `init_logs`'s
   options are on the [logging reference](../reference/logging.md).

   ```python
   from spark_quick_start.spark_logging import get_logs_json, init_logs
   ```

3. **Wrap the function.** `create_staging_main_function` returns `main`, which takes the notebook's
   one argument, `stage_context_str`: the load's payload, or the load-entity JSON. `main` clears this stage's staging table, writes the rows
   there with a `NotebookName` column added, and returns an `ExecutionResult` whose
   `source_count` and `target_count` are the rows written, read from the write itself. A failure
   in your function comes back as a result with `status` `"error"`, and last run's table is left as
   it was. The table is cleared only after your function returns, and only if it is a Delta table;
   your function must not read it. Leave out `log_init_fn=`
   and `get_logs_fn=` if you skipped step 2.

   ```python
   from spark_quick_start.orchestration.staging_pipeline import create_staging_main_function

   main = create_staging_main_function(
       stage_customers, log_init_fn=init_logs, get_logs_fn=get_logs_json
   )
   ```

   On Databricks also pass `adapter=DatabricksAdapter()`; the default is `FabricAdapter`.

4. **End the notebook with the result.** Read `stage_context_str` as your platform passes it, call
   `main`, and exit with `result.to_json()`, as [Run your first load](run-your-first-load.md),
   step 2, shows for each platform.

## Check it worked

After a load runs the notebook, the stage's table, `<staging_table_path>__<nb_name>`, holds your
rows and a `NotebookName` column, and the notebook's result has `status` `"success"`, the row count
in `metrics["source_count"]`, and, with step 2, a JSON log in `logs` whose `python_logs` include
`Starting staging` and `Written <n> rows`. Measured locally with a one-row stage. The table is kept
after the run; what the notebook does to it between runs, and who cleans up after a rename, is in
[Tables the library creates](../reference/load-context.md#tables-the-library-creates).

```python
result = main(stage_context_str)
print(result.status, result.metrics["source_count"])
```

## Run it by hand

To develop or debug the function, run the notebook yourself with the load-entity JSON exactly as
the pipeline stores it. The preview below writes nothing, and a pipeline run skips it: from a
pipeline the notebook gets the load's payload, and `main.preview` returns `None`.

1. **Paste the load-entity JSON as `stage_context_str`**, in the cell a pipeline would set.
2. **Preview the function's rows.** `main.preview` picks the stage whose `nb_name` is this
   notebook's name, validates the whole load context as the load would, replaces the two
   placeholders with the paths you give, and returns the function's DataFrame without dropping or
   writing the staging table. It passes the function the arguments a pipeline run does. Its
   `storage_path` is the `data_storage_path` you pass, `""` if you leave it out, so pass it whenever
   your function builds paths from `storage_path`, even if the JSON holds resolved paths. From a
   pipeline it returns `None` without calling your function, so the line may stay in the notebook.

   ```python
   staged = main.preview(
       stage_context_str,
       data_storage_path="abfss://data@onelake.dfs.fabric.microsoft.com/Storage.Lakehouse",
       data_eng_path="abfss://data@onelake.dfs.fabric.microsoft.com/Engineering.Lakehouse",
   )
   ```

   `main` is the one step 3 above built ("Wrap the function"), with its adapter: on Databricks `DatabricksAdapter()`, locally
   `LocalAdapter(current_notebook_name=...)`. Pass `stage_name=` when the notebook's name is not the
   stage's `nb_name`, as in a copy you renamed. Inspect `staged` with `staged.show()`, which reads
   the source; leave that out of a notebook a pipeline runs. `staging_phase(...)` and `phase.call(fn)`
   do the same in two steps, when you want the phase itself.

Running `main(stage_context_str, data_storage_path=..., data_eng_path=...)` by hand does what a
pipeline run does: it drops and rewrites the stage's table, `<staging_table_path>__<nb_name>`.
Every parameter is on the [staging phase reference](../reference/staging-phase.md).

## When it goes wrong

**The load's result says a staging notebook failed.** Read that notebook's own result: its
`error_details` hold the exception your function raised.

**`storage_path` is empty.** The load was run without `data_storage_path`; or, run by hand,
`main.preview` (or `staging_phase`) was given no `data_storage_path`.

**`staging_phase: notebook 'X' is not a stage of this load; its stages are [...]`.** The platform
reports the notebook as `X`, and no stage has that `nb_name`. Run the notebook the stage names, or
pass `stage_name=`.

**`staging_phase: the platform reports no notebook name`.** The adapter cannot read the name, as
`LocalAdapter()` without `current_notebook_name` cannot. Pass `stage_name=`.

**`the load context holds the placeholder {DataStorageLakehouse} and no data_storage_path was
given`.** Pass the path, or write the resolved path into the JSON.

## See also

- [Run your first load](run-your-first-load.md): the platform plumbing and a whole load.
- [Run incremental loads](run-incremental-loads.md): filtering by the watermark in `hwm_context`.
- [Logging reference](../reference/logging.md): `init_logs` and the log it returns.
- [Staging phase reference](../reference/staging-phase.md): `staging_phase`, `StagingPhaseContext` and `StagingMain`, with `main.preview`.
