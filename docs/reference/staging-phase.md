# Staging phase

A staging phase is what one staging notebook needs from the load: its own stage's settings and the
load-wide ones it may read. `staging_phase` builds it from the one string the notebook is given,
either the payload the orchestrator sends or the load-entity JSON as stored, so the same notebook
runs from a pipeline and by hand. Both are defined in
`src/spark_quick_start/orchestration/staging_phase.py` and exported by
`spark_quick_start.orchestration`. `StagingMain`, the notebook's entry point that
`create_staging_main_function` returns, with its `preview`, is defined in
`src/spark_quick_start/orchestration/staging_pipeline.py` and imported from that module. How to write and debug a notebook is in
[Write a staging notebook](../guides/write-a-staging-notebook.md); the load context it reads is on
the [load-context reference](load-context.md).

## `staging_phase`

`staging_phase(stage_context_str, *, adapter=None, stage_name=None, data_storage_path=None,
data_eng_path=None, validate=True) -> StagingPhaseContext`. Every parameter after the first is
keyword-only. It touches no Spark session, table or notebook.

| Parameter | Type | Default | Meaning |
|---|---|---|---|
| `stage_context_str` | `str` | required | The notebook's one argument. A JSON object with `global_context.target_table_path`, or with `staging_context.stages` and no `platform_context`, is a load entity, parsed and validated as the orchestrator would, so one with a stray `platform_context` or without its target is refused rather than read as a payload. Anything else is read as the orchestrator's payload, as given. |
| `adapter` | `PlatformAdapter \| None` | `None` | Reports the running notebook's name through `get_current_notebook_name()`. Its value, stripped, chooses the stage of a load entity. |
| `stage_name` | `str \| None` | `None` | The stage to build when the notebook's name is not the stage's `nb_name`. With a payload, it must be the stage the payload was built for, else `ValueError`. |
| `data_storage_path` | `str \| None` | `None` | Replaces `{DataStorageLakehouse}` in a load entity. Left `None` while the placeholder is in the JSON, it raises `ValueError` naming the placeholder. Ignored for a payload. |
| `data_eng_path` | `str \| None` | `None` | Replaces `{DataEngineeringLakehouse}`, as `data_storage_path` does. |
| `validate` | `bool` | `True` | Runs `LoadContextManager.validate_all()` on a load entity, so a context the orchestrator would refuse is refused here, even in a section the phase does not read. `False` skips it. |

It raises `ValueError` when a load entity's stage cannot be chosen: the platform reports no name
and no `stage_name` is given; the name is not an `nb_name` of `staging_context.stages` (the message
lists them); or the name is the `nb_name` of more than one stage. A payload missing one of
`global_context`, `staging_context`, `logging_context` and `runtime_context` raises
`ValueError: Missing required context keys`. A payload holding `scd_context`, which an orchestrator
before 0.7.0 sends, raises `ValueError`: run the notebook and the orchestrator on one release.

## `StagingPhaseContext`

Frozen. Each section is handed out as a copy, so neither its caller nor the business function
changes the phase. Build it with `staging_phase`, not by its constructor. A phase read from a
payload keeps the payload's sections as given.

| Member | Kind | Type | Meaning |
|---|---|---|---|
| `stage_name` | field | `str \| None` | The stage's `nb_name`. Read from a payload, it is the running notebook's name as the platform reports it, or `None`. Passed to the business function as `notebook_name`. |
| `stage_index` | field | `int \| None` | The stage's position in `staging_context.stages`; `None` when read from a payload. So it is not `None` exactly when the phase was built from a load entity, as in a run by hand. |
| `source_system` | property | `str \| None` | `global_context.source_system`. |
| `phase_table_path` | property | `str` | This phase's staging table, `<staging_table_path>__<nb_name>`, sent as `global_context.staging_table_path`. |
| `global_context` | property | `dict` | `source_system` and `staging_table_path`; a payload's, as given. |
| `staging_context` | property | `dict` | The stage's own `staging_context`, `{}` when it has none. |
| `extensions_context` | property | `dict` | The load's `extensions_context`, whole, `{}` when it has none. |
| `platform_context` | property | `dict` | `data_storage_lakehouse_path` and `data_engineering_lakehouse_path`; `""` for a path that was not given, `{}` for a payload without the section. |
| `runtime_context` | property | `dict` | `correlation_id`, `pipeline_name`, `application_name` and `serverless`. |
| `target_context` | property | `dict` | `kind`, `business_key_column`, `source_system_column` and `correlation_id_column`; under `properties`, the flag columns of the load's kind. |
| `logging_context` | property | `dict` | `logging_level`, `log_file_name`, and `log_file_dir` when it is set. |
| `hwm_context` | property | `dict \| None` | The load's watermark, `None` when it has none. |
| `data_storage_path` | property | `str` | `platform_context`'s `data_storage_lakehouse_path`, `""` when absent: the business function's first argument. |
| `call` | method, `(create_staging_dataframe) -> Any` | — | Calls the function as `(storage_path, staging_context, global_context, notebook_name)`, adding `hwm_context` and `extensions_context` by keyword when it declares them, and returns what it returns. Drops and writes no table, so it is the way to debug a notebook; what the function itself reads, it reads. |
| `to_payload` | method, `() -> dict` | — | The JSON object the orchestrator sends this phase's notebook. |
| `to_json` | method, `() -> str` | — | `to_payload()` as the `stage_context_str` string. |
| `from_payload` | class method, `(payload, *, notebook_name) -> StagingPhaseContext` | — | Reads a payload. Used by `staging_phase`. |

## `StagingMain`

What `create_staging_main_function` returns, in `orchestration/staging_pipeline.py`: the staging
notebook's entry point.

| Member | Kind | Signature | Meaning |
|---|---|---|---|
| `__call__` | method | `(stage_context_str, *, stage_name=None, data_storage_path=None, data_eng_path=None) -> ExecutionResult` | Stages: builds the phase from the payload or the load-entity JSON, runs the business function, drops and writes the phase's staging table. Errors come back as a result with `status` `"error"`. |
| `preview` | method | `(stage_context_str, *, stage_name=None, data_storage_path=None, data_eng_path=None) -> DataFrame \| None` | For the load-entity JSON, the business function's frame, built as `staging_phase` builds the phase with `main`'s adapter; nothing dropped or written. For a phase payload, as the orchestrator sends or one built by hand, `None`, without calling the function. Raises `ValueError` for text that is not a JSON object, and what `staging_phase` raises for a load entity. |

## See also

- [Write a staging notebook](../guides/write-a-staging-notebook.md): the notebook, and running it by hand.
- [Load context](load-context.md): the sections a phase is built from.
