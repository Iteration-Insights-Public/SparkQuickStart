# Changelog

Every change a user of the library would notice, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html); before 1.0, a minor version may break
the API, and such changes are marked **Breaking**. What breaks a load context is defined under
Compatibility in [the load-context reference](docs/reference/load-context.md#compatibility). From
0.4.1 on, each version is one release for all platforms, tagged `v<version>`.

## [Unreleased]

## [0.7.1] — 2026-12-11

### Added

- Each version published to the public repository is tagged there `v<version>`, so it can be
  installed pinned to the version by name (`...SparkQuickStart@v<version>`) rather than by commit
  SHA. [Installation](README.md#installation) shows the pin; an earlier publication with no tag
  is still pinned by its commit SHA.
- On Microsoft Fabric a table can be named in four parts, `workspace.lakehouse.schema.table`, the
  form a notebook with no default lakehouse needs. A part Spark reads only quoted, such as a
  workspace name with a hyphen, a space or a dot, is written backtick-quoted
  (`` `my-ws`.lh.dbo.customer ``), holding printable ASCII with no backtick or `$`. Every
  statement the library builds from a table name takes it: the staging table's drop, the SCD and
  Data Vault seals, and a column the landing writer adds. An SCD target named this way that 0.7.0
  left unsealed is sealed on its next load, with the usual WARNING that it had no seal. Databricks
  and local runs keep names of 1 to 3 plain parts. `PlatformAdapter.check_table_reference` raises
  `UnsupportedTableIdentifier` when an adapter can build no SQL naming a table, and returns `None`
  otherwise; `MockPlatformAdapter` records each name it is given in `check_table_reference_calls`.

### Changed

- `PlatformAdapter.drop_delta` refuses a table name it cannot build SQL for with
  `UnsupportedTableIdentifier`, a `ValueError` subclass, where it raised a plain `ValueError`.
  Import it from `spark_quick_start.adapters.platform_adapter`.

### Fixed

- A Data Vault load into a new target whose name or path no SQL can be built for is refused
  before anything is written. It used to write the rows and then fail at the seal, leaving a
  populated, unsealed table that every later load refused.

## [0.7.0] — 2026-12-05

### Added

- `target_context`, the load's target, replacing `scd_context`: `kind` (required: `scd1`, `scd2`,
  `dv_hub`, `dv_satellite`, `dv_link` or `landing`) and the core keys (`business_key_column`,
  `source_system_column`, `correlation_id_column`, `load_type`, `source_system_from_source`) at
  the top, every setting of the kind under `properties`. Read by `TargetContext`, exported from
  `spark_quick_start.orchestration`. Strict: a key it does not read, at either level, or a setting
  of another kind raises `ValueError` naming it, when the load context is parsed. See the
  [load-context reference](docs/reference/load-context.md#targetcontext).
- `migrate_load_context(text_or_dict)` and `migrate_scd_context(section)`, exported from
  `spark_quick_start.orchestration`: rewrite a load context written for `scd_context` as one for
  `target_context`, with the same meaning. See
  [Migrating from scd_context](docs/reference/load-context.md#migrating-from-scd_context).
- Typed views of `TargetContext`, exported from `spark_quick_start.orchestration`: `TargetCore`, the
  settings every target style shares, and one config per style, `ScdConfig` (`scd1`, `scd2`),
  `DataVaultConfig` (`dv_hub`, `dv_satellite`, `dv_link`) and `LandingConfig` (`landing`). Each holds
  only its style's fields, so reading another style's field fails under mypy and raises
  `AttributeError`. `TargetContext` gains
  `core`, `style`, `scd_config(step)`, `data_vault_config(step, style=None)` and
  `landing_config(step)`; the last three refuse any other style as the `require_*` methods do. The
  built-in steps now read their settings through these views. The settings' defaults and
  validation are unchanged; the section they are read from is `target_context` (below).
- `hwm_context.target_hwm_column`, optional: the target's column holding `hwm_column_name`'s
  values, `hwm_column_name` by default, `null` when the target does not keep them. A staging
  notebook does not receive it.
- `ExecutionMetrics.hwm_column`: the column the run's `hwm_value_before` and `hwm_value_after` are
  values of, so a caller no longer infers it.
- A staging notebook runs by hand from the load-entity JSON as stored. `staging_phase(text, *,
  adapter, stage_name=None, data_storage_path=None, data_eng_path=None, validate=True)`, exported
  from `spark_quick_start.orchestration`, returns a frozen `StagingPhaseContext` for the stage whose
  `nb_name` is the running notebook's name. It reads the orchestrator's payload too.
  `phase.call(fn)` runs the business function with the arguments a pipeline run passes, and drops
  and writes nothing. A staging notebook's `main` accepts either form. The payload the orchestrator
  sends is unchanged apart from `target_context` (below); a payload holding `scd_context`, from an
  orchestrator before 0.7.0, is refused. See the [staging phase reference](docs/reference/staging-phase.md).
- `CompositeStep`, exported from `spark_quick_start.orchestration.transformers`: the protocol a
  wrapper implements (`kind`, `possible_steps()`, `active_step()`). `ConditionalTransformer`
  (`.add_if()`) and `ConditionalSourceTransformer` (`.set_source()`) implement it and may hold one
  another at any depth. The orchestrator reaches every step inside a wrapper through it, and one
  helper injects the run's services into every step a wrapper may run, before the run.
- `main.preview(stage_context_str, ...)` on the `StagingMain` that `create_staging_main_function`
  now returns: the business function's frame for a staging notebook run by hand with the
  load-entity JSON, nothing written; `None` from a pipeline, without calling the function, so the
  call may stay in the notebook. `main(...)` is called as before.
- `load_context_from_json(load_context_json, *, data_storage_path=None, data_eng_path=None,
  validate=True)`, exported from `spark_quick_start.orchestration`, and
  `LoadContextManager.load_context()`: the load context as the orchestrator
  builds it, from one builder.

### Changed

- **Breaking.** A step declares the target kinds it writes for as `target_kinds`, a `frozenset`
  of `target_context.kind` values, `None` for every kind; `TargetContext.require_kind(step, kinds)`
  checks it, before the source runs for a step held directly, and when `.add_if()` or
  `.set_source()` chooses a step it holds. It replaces `scd_style_only`, `data_vault_style` and `required_scd_type`, which the
  shipped steps no longer carry. A step of your own that declares one is refused when the
  pipeline is assembled, inside a wrapper too, with the `target_kinds` that says the same:
  `scd_style_only = True` is `target_kinds = frozenset({'scd1', 'scd2'})`.
- **Breaking.** A load context with `scd_context` is refused with `ValueError`, which names
  `migrate_load_context` and shows the section rewritten as `target_context`. Rewrite stored load
  contexts with `migrate_load_context`. `scd_type` is `kind`, now required; a key that had no effect
  under `scd_context`, which only warned of it, is refused.
- **Breaking.** The staging-notebook payload carries `target_context` in place of `scd_context`:
  `kind`, `business_key_column`, `source_system_column` and `correlation_id_column`, and the flag
  columns of the kind under `properties`. `StagingPhaseContext.scd_context` is
  `StagingPhaseContext.target_context`. A staging notebook that reads `scd_context` from its
  payload reads `target_context["properties"]` for the flag columns.
- **Breaking.** `SCDContext` is `TargetContext`, and takes the `target_context` shape;
  `LoadContext.scd_ctx` is `LoadContext.target_ctx`; `TargetCore.scd_type` is `TargetCore.kind`, and
  `TargetContext.scd_type` is `TargetContext.kind`. `require_scd_style`, `require_scd_type` and
  `require_data_vault_style` are removed: `TargetContext.require_kind(step, kinds)` takes their
  place, with their messages. No alias is kept. Error messages name `target_context.<key>` or `target_context.properties.<key>`.
- **Breaking.** The load-context sections are read-only once built. Setting or deleting an
  attribute of `GlobalContext`, `StagingContext`, `TargetContext`, `RuntimeContext`,
  `LoggingContext`, `HWMContext` or `DQDContext` raises `AttributeError`; changing a `dict` or
  `list` one holds (`staging_context.stages`, `staging_table_schema`, `exclude_from_hash`,
  `link_hub_key_columns`, the DQD lists), or any value nested in `extensions_context` or
  `source_context`, raises `TypeError`. Those values are still a `dict` or a `list` to
  `isinstance`, JSON and `==`, and `copy.deepcopy` gives a mutable copy. A change made after
  validation used to skip every check. The load-context JSON, its keys, defaults and meanings are
  unchanged, which a characterization test shows. Build another context from its JSON instead of
  changing one; `TargetContext.core` and `style` are now built once.
- `LoadContextManager.parse()` takes both lakehouse paths as optional. A path left out while its
  placeholder is in the JSON raises `ValueError` naming it; a context may hold resolved paths
  instead. An empty string is substituted as before.
- `LoadContextManager.build_staging_phase_context(stage_index, staging_nb_name)` raises
  `ValueError` when the name is not stage `stage_index`'s `nb_name`; it used to return that stage's
  settings with the other name's staging table.
- `StagingTransformer` builds its phases from the `LoadContext` it receives, and no longer declares
  `_ctx_manager`.
- **Breaking.** `create_staging_main_function` returns a `StagingMain` instance, not a function.
  Calling it is unchanged; code that reads `main.__name__` or tests `inspect.isfunction(main)`
  must change.
- **Breaking.** `ConditionalTransformer` (`.add_if()`) and `ConditionalSourceTransformer`
  (`.set_source()`) are no longer transformers: they subclass neither `ProcessTransformer`
  nor `SourceTransformer`, so `isinstance(wrapper, ProcessTransformer)` is now false, and they
  have no `before_run`, `after_run`, `_run`, `_produce` or service attributes of their own beyond
  what `inject_services` sets. They are `CompositeStep`s; ask `kind`, `possible_steps()` and
  `active_step()`. A pipeline still takes them where it took them before. A wrapper called by hand,
  outside `LoadOrchestrator.run()`, no longer passes its own `_spark`, `_adapter`, `_logger` or
  `_metrics_collector` on to the step it runs: set them with `inject_services(step, StepServices(...))`
  from `spark_quick_start.orchestration.transformers.steps`, which reaches every step inside.
  `.add_if()` and `ConditionalTransformer` take a process step only: a plain `(state, ctx)`
  function, which an `.add_if()` used to call, is refused with `ValueError` when the run starts;
  subclass `ProcessTransformer` for it.
- **Breaking.** Under `hwm_context`, an `HWMProvider` whose `hwm_column` is not
  `hwm_column_name`, exactly, no longer supplies the run's watermark when no step reports for
  `hwm_column_name`; the target or `hwm_value` does (see Fixed). A step of your own that reports
  the source column sets `hwm_column` to `hwm_column_name` as spelled in the load context.
- **Breaking.** Reading or setting an `TargetContext` attribute that belongs to another style, such as
  `version_column` under `dv_satellite`, raises `AttributeError`, and `hasattr` is false for it. It
  used to answer with a default name the load never writes. Read the load's own settings through
  `scd_config()`, `data_vault_config()` or `landing_config()`, or `style`; the shared settings stay
  on `TargetContext` and on `core`. The load-context JSON is unchanged.
- **Breaking.** A staging notebook's `scd_context` carries a flag column only under a style that
  writes it: `current_flag_column` under `scd1` and `scd2`, `deleted_flag_column` under those and
  the Data Vault styles, neither under `landing`. Both used to be sent under every style, holding
  the SCD default names there. A notebook that reads one under another style gets a `KeyError`.

### Deprecated

- `ConditionalSourceTransformer.sources` and `.selected_source` warn `FutureWarning`; use
  `possible_steps()` and `active_step()`. They will be removed in the next minor release.

### Removed

- **Breaking.** The orchestrator no longer injects the `LoadContextManager` into a step that
  declares `_ctx_manager`, and `ConditionalSourceTransformer` no longer forwards it. No
  library step read it since `StagingTransformer` builds its phases from the `LoadContext`; a step
  of your own reads the `LoadContext` that `_produce` or `_run` receives.

### Fixed

- A wrapper inside a wrapper hid its step: a nested `.set_source()` reported none of the
  chosen source's counts or watermark; a writer inside a nested `.add_if()` reported no counts,
  and its counts were not reset between runs; a scratch step inside either was not dropped when
  the run ended; an `AlwaysRunTransformer` inside a nested `.add_if()` was skipped on a halted
  pipeline. And under `hwm_context`, a provider that an `.add_if()` skipped on a later run still
  owned the watermark, so `hwm_value_after` was `None` instead of the target's or the held
  `hwm_value`; so did a process step of your own reporting for `hwm_column_name` that a halt
  short-circuited. A caller that stored such a `None` should check it. A `.set_source()` predicate
  that raised left the previous run's choice recorded.
- `LoadContextManager.parse()` is atomic and repeatable: a second `parse()` no longer keeps an
  `hwm_context`, `dqd_context` or `source_context` the JSON no longer has, and one that raises
  leaves the manager unchanged instead of half-updated.
- A lakehouse path holding `"` or `\` is substituted JSON-escaped, so it reads back as written. It
  used to break the parse, or, as `\n` in `C:\new`, turn into a control character.
- Under `hwm_context`, a load whose source reports no watermark (a source of the user's own that
  is no `HWMProvider`) returned a writer's load time, the SCD effective-from or the Data Vault
  `LoadTS`, as `hwm_value_after` for `hwm_column_name`; stored and passed back as `hwm_value`, it
  would skip source rows older than the load. Only a step reporting for `hwm_column_name` now owns
  the watermark. Without one, the run returns the target's latest `target_hwm_column` over the
  rows of `global_context.source_system`, so a target several source systems share does not give
  one the other's progress, at the cost of one `max()` over the target; or it holds the incoming
  `hwm_value` with a warning when the target lacks that column, such as a hub or a link, or under
  `source_system_from_source`. Rows earlier runs skipped are not recovered: a caller that stored a
  load time as `hwm_value` resets it to a value known to be correct, or to none for a full read.
- A landing load whose source step reports no watermark (a source of the user's own that is no
  `HWMProvider`) now returns the target's latest `hwm_context.hwm_column_name` as
  `hwm_value_before` and `hwm_value_after`, rendered as `StagingTransformer` renders it: by Spark, in
  `spark.sql.session.timeZone`. It costs one `max()` over the landing target per such run. The fallback used to read `scdEffectiveFrom`, which a
  landing table does not have; the read failed without a word and both values were `None`.

## [0.6.2] — 2026-12-03

### Fixed

- A load whose target table does not exist yet can now create it on Spark Connect, including
  Databricks serverless, where the create failed with `[UNSUPPORTED_OPERATION] errorifexists is not
  supported.` and wrote nothing. A create still refuses a table that is already there.

## [0.6.1] — 2026-11-30

### Added

- `ScratchTableProvider`, a `@runtime_checkable` protocol in
  `orchestration.transformers.protocols`: a transformer that declares
  `scratch_table(ctx, stage_index) -> str | None`, naming a Delta scratch table it writes, has that
  table dropped when the run ends — on success, on failure and after a halt — as the built-in
  `MaterializeTransformer`, `MaterializeFrameTransformer` and `DQDTransformer` (the last under
  `eager_materialize_source`) now are. A custom transformer opts in by declaring the method, with no
  registration or subclassing; returning `None` drops nothing.

### Changed

- **Behavior change:** a load whose source carries a column the existing SCD target lacks now fails, with
  `ValueError` from `SCDChangeDetectorTransformer` naming the column, before anything is written.
  Before, under the SCD2 `MERGE`, the column's value went into `scdHash` while the `MERGE` dropped
  the column, so every key took a new version whose stored hash described a value the table did not
  hold, and no later run could repair it (measured locally); what the SCD1 merge and the append-only
  writer did is unverified, and probably an error at the write. Add the column to the target (`ALTER TABLE ... ADD COLUMNS`) before the load
  that brings it. Names are compared as the session resolves them (`spark.sql.caseSensitive`); a first load, with no target, is not checked;
  a column a step after the detector adds is not checked either. A target where the session's Delta
  schema auto-merge would have added the column fails as well (whether auto-merge is on by default on
  Fabric or Databricks is unverified here). A table already loaded this way is not repaired.
- **Behavior change:** a staging notebook clears its table with `PlatformAdapter.drop_delta`, after the
  staging function has returned its frame, instead of deleting it before. A catalog-named staging
  table, a Unity Catalog name or a Fabric lakehouse `schema.table`, was never deleted and is now
  dropped every run, so its history no longer grows and its grants, comments and properties are
  lost each run. For an external staging table, `DROP TABLE` removes only the catalog entry: the
  write that follows may create a managed table in its place and leave the external files where
  they are (unverified on a live workspace). A staging function that raises now leaves last run's
  table in place. A staging
  function that reads its own staging table used to work on a catalog name and fail on a path; it
  now silently gets wrong data, so it must not. A path the driver can see that holds something that
  is not a Delta table is refused whether or not `spark=` is passed. `create_staging_main_function`'s
  `spark=` no longer has an effect and is deprecated: passing it warns.
- Scratch tables no longer outlive a run. `LoadOrchestrator.run()` drops the scratch table of every
  `MaterializeTransformer`, `MaterializeFrameTransformer` and `DQDTransformer` under
  `eager_materialize_source` when the run ends, on success, on failure and after an early exit; it
  drops them by name, so a step that wrote and then failed is dropped too. A drop `drop_delta`
  refuses is logged as a warning; a `DROP TABLE` or delete that fails is still swallowed, as before. To inspect a scratch table, read it during the run. Running one load context twice at
  once is not supported: the runs share their scratch names. Scratch tables left by earlier versions
  stay until their step next runs, or until you drop them.

### Removed

- `orchestration.delta_utils.delete_staging_data`, replaced by `drop_delta`.

### Fixed

- A staging notebook or a Materialize step whose output gained or changed a column no longer fails
  with a Delta schema mismatch when its intermediate table survived from an earlier run. The
  per-notebook staging table and every scratch table are now overwritten with `overwriteSchema`, so
  they no longer depend on the delete or drop before the write; a staging shape the context does not
  declare is still refused, by the merge's check against `staging_table_schema`.

## [0.6.0] — 2026-11-18

### Changed

- Installation points at the public repository, `Iteration-Insights-Public/SparkQuickStart`,
  which publishes source only: install with `pip` from `git+https` pinned to a commit, or copy
  `src/` from a clone. The README and the guides no longer link a release download.
- Feedback goes through GitHub Issues, with a bug and an enhancement form, and questions through
  GitHub Discussions; the repository does not accept pull requests. `CONTRIBUTING.md`,
  `SUPPORT.md` and `CODE_OF_CONDUCT.md` are published and say how, and commercial help is at
  https://iterationinsights.com/contact-us/. Conduct reports go to
  `opensource@iterationinsights.com`.
- The top level of `source_context` is the library's, `kind` today, and a source step's own keys
  go under `properties`, as the custom-source guide now shows. A key beside `kind` is still
  accepted and handed to the step, but a later release may add a key of its own under that name.
- **Breaking:** `ExecutionResult.metrics["hwm_value_after"]` moves past a batch only when a writer
  wrote it. When the pipeline halted, or a registered writer did not run, it now equals
  `hwm_value_before`; before, it moved to the latest of the rows the source read, and a caller
  that stored it, as the incremental-load guide says, skipped those rows for good. After a halt
  because the batch matches the target, the next run reads the same rows again, and the rows read
  grow with each such run until a writer runs: a source that updates its watermark column without
  changing the compared columns is re-read from the last write on every run. A custom source that
  owns the watermark column must set `hwm_before` to the `hwm_context.hwm_value` it was given;
  one that leaves it `None` reports `None` after a halt, and a caller that stores it reads the
  whole source again on the next run.
- `SECURITY.md` asks for the commit you run, or the version if you installed a release, and the
  package metadata no longer carries a maintainer's email address.

### Removed

- **Breaking:** the old names of the five SCD steps, `TargetTableTransformer`,
  `IncrementalTargetTableTransformer`, `ChangeDetectorTransformer`,
  `GracefulChangeDetectorTransformer` and `CandidateVersionGuardTransformer`, deprecated in 0.4.0
  and due to go in 0.5.0, which shipped them still: importing one now raises `ImportError`. Use
  the `SCD`-prefixed names.

### Fixed

- A second `run()` on one `LoadOrchestrator` no longer reports the previous run's counts and
  watermark for a step this run skipped: each step's reported counts and watermark are reset
  before the steps run. A custom step that sets its counts or watermark only in `__init__`, not in
  `_run()` or `_produce()`, now reports `None` for them on every run.

## [0.5.0] — 2026-11-13

### Added

- The public API is defined and pinned: every name in the `__all__` of `spark_quick_start`,
  `orchestration`, `orchestration.transformers`, `adapters`, `logger` and `spark_logging`, with its
  signature and the subclass hooks and injected services a subclass relies on. A change that
  removes or changes any of it is marked **Breaking** here.
- `PlatformAdapter.get_secret(scope, key)` reads a secret through the platform's secret store:
  a Key Vault on Fabric, a secret scope on Databricks. `LocalAdapter` and `MockPlatformAdapter`
  take an explicit `secrets` mapping.
- An optional `source_context` section configures a source step of your own: one required key,
  `kind`, and any keys of the step's. A load context now names one source, staging notebooks, a
  `dqd_context` or a `source_context`; `SourceTransformer.source_kind` declares the kind a step
  reads, and the orchestrator refuses a mismatch before any source runs.
- `scd_context.scd_type` `landing` and `KeyMergeTransformer`: a landing table holding the latest
  state of each key, merged on `business_key_column`, ordered by `hwm_context.hwm_column_name`
  and stamped with the load time in `load_ts_column`. A new source column is added to the table;
  a retyped one is refused. `PlatformAdapter.add_delta_columns` adds nullable columns.

### Changed

- `staging_context.stages` is not required when `source_context` is given, and `StagingTransformer`
  refuses an empty list itself when it runs.

## [0.4.1] — 2026-11-13

### Changed

- Releases are no longer built per platform: one release per version, tagged `v<version>`,
  carries one wheel for Fabric, Databricks and local use, and replaces the separate
  `-fabric` and `-databricks` releases. The wheel now includes `LocalAdapter` and
  `local_notebookutils/`; the `local` extra installs what they need.

## [0.4.0] — 2026-11-05

### Added

- Data Vault 2.0 loads: hubs, links and satellites, insert-only, through `dv_hub_pipeline`,
  `dv_link_pipeline` and `dv_satellite_pipeline`, chosen by `scd_type` in `scd_context`.
- Declarative Query Definitions: `DQDTransformer` loads one source (Delta, parquet, a catalog
  view or a Fabric Warehouse view) with per-row changes and no staging notebook.
- `hwm_context`, a source watermark shared by staging and DQD loads.
- `StagedKeyGuardTransformer`, which refuses duplicate, NULL and empty staged keys.
- `extensions_context` for your own data, and `platform_context` for the paths the library
  resolves.
- `runtime_context.materialize_strategy`: a Delta round trip or an in-memory cache, and every
  frame a step cached is released when the run ends.
- SCD tables seal their settings (flag values, open-row sentinel, hash separator, session time
  zone) at the first write, and a later load whose settings differ is refused.
- The run's `load_timestamp` is stamped as the effective-from and load time.
- Opt-in stage metrics, query plans and row counts; `source_count` and `target_count` read from
  the staging write's Delta commit metadata, or from the watermark aggregation on a DQD load.
- Reference designs: a Databricks Asset Bundle and a Fabric workspace demo.

### Changed

- **Breaking:** Python 3.11 or later is required.
- **Breaking:** the SCD-specific steps carry an `SCD` prefix, so the `stage` values in
  `ExecutionResult` carry the new class names.
- **Breaking:** `global_context` refuses unknown keys, and requires `global_context.id`;
  `custom_params` is replaced by `extensions_context`.
- `load_timestamp` must be a readable instant with a UTC offset, and for SCD styles
  `default_max_timestamp` must be later than it; anything else is refused.
- **Breaking:** a staging stage without a `staging_table_schema` is refused before any notebook
  runs.
- **Breaking:** under SCD1, a deleted candidate now soft-deletes the matched row (deleted flag
  set, effective-from and correlation id restamped); before, it was not written.

### Deprecated

- `TargetTableTransformer`, `IncrementalTargetTableTransformer`, `ChangeDetectorTransformer`,
  `GracefulChangeDetectorTransformer` and `CandidateVersionGuardTransformer` still import, with a
  warning, until 0.5.0; use the `SCD`-prefixed names.

### Removed

- **Breaking:** the legacy DQF engine.
- **Breaking:** the `append` load style; merge and append-only loads remain.
- **Breaking:** `runtime_context.num_partitions` and `scd_append_only`, which nothing read, are
  refused.

## [0.3.6] — 2026-06-25

- `ConditionalSourceTransformer`: choose the source step at run time.

## [0.3.5] — 2026-06-24

- A path for staging notebooks.

## [0.3.4] — 2026-06-22

- No release notes were recorded for this version.

## [0.3.2] — 2026-06-22

- No release notes were recorded for this version.

## [0.3.0] — 2026-06-21

- No release notes were recorded for this version.

## [0.2.1] — 2026-06-11

- No release notes were recorded for this version.

## [0.2.0] — 2026-06-05

- No release notes were recorded for this version.

## [0.1.1] — 2026-06-03

- No release notes were recorded for this version.

## [0.1.0] — 2026-06-03

- First release.
