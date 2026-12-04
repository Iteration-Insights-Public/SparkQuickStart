# Changelog

Every change a user of the library would notice, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html); before 1.0, a minor version may break
the API, and such changes are marked **Breaking**. What breaks a load context is defined under
Compatibility in [the load-context reference](docs/reference/load-context.md#compatibility). From
0.4.1 on, each version is one release for all platforms, tagged `v<version>`.

## [Unreleased]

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
