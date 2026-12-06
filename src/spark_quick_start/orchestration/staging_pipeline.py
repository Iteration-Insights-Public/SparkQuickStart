"""
staging_pipeline.py — Staging phase orchestration.

Contains: execute_staging_phases, create_staging_main_function, StagingMain (what it returns:
    the notebook's entry point and its preview),
    initialize_logging, and private helpers _build_dag,
    _execute_sequential, _process_staging_results.
Does NOT contain: EDW load pipeline logic, platform-specific imports,
    or any import from spark_load_orchestration.

Usage (load orchestrator)::

    executor = NotebookExecutor(adapter, logger)
    staging_tables, source_count, target_count = execute_staging_phases(ctx_manager, executor, logger)

Usage (staging notebook)::

    main = create_staging_main_function(create_staging_dataframe, adapter=adapter)
    result = main(stage_context_str)   # the orchestrator's payload, or the load-entity JSON
"""
from __future__ import annotations

import json
import logging
import sys
import traceback
import uuid
import warnings
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

import pyspark.sql.functions as F

from spark_quick_start.adapters.platform_adapter import PlatformAdapter
from spark_quick_start.logger import OrchestratorLogger
from spark_quick_start.orchestration.delta_utils import (
    run_with_delta_retry,
    write_staging_data,
)
from spark_quick_start.orchestration.models import ErrorDetails, ExecutionMetrics, ExecutionResult
from spark_quick_start.orchestration.notebook_executor import (
    NotebookExecutionResult,
    NotebookExecutor,
)
from spark_quick_start.orchestration.staging_phase import _is_load_entity, phase_of, staging_phase

__all__ = [
    "StagingMain",
    "create_staging_main_function",
    "execute_staging_phases",
    "initialize_logging",
]


# ============================================================================
# LOGGING INITIALISATION  (platform-agnostic fallback)
# ============================================================================

def initialize_logging(
    logging_context: dict[str, Any],
    correlation_id: str,
    staging_context: dict[str, Any],
    log_init_fn: Callable | None = None,
) -> Any:
    """Initialise logging for a staging or load notebook.

    If *log_init_fn* is provided (e.g. ``init_logs`` from spark_logging) it is
    called with in-memory mode so logs can be returned to the parent notebook;
    the context's ``log_file_dir`` goes in as ``lakehouse_dir``, the name
    ``init_logs`` gives it (in-memory mode ignores it).
    Otherwise falls back to a standard Python ``logging.Logger``.

    Returns a logger instance.
    """
    if log_init_fn is not None:
        kwargs: dict[str, Any] = dict(
            name_prefix=logging_context.get("log_file_name", "EDW_Stage"),
            level=logging_context.get("logging_level", "INFO"),
            capture_spark=False,
            capture_stdout=True,
            in_memory=True,
            correlation_id=correlation_id,
            context=staging_context,
        )
        if logging_context.get("log_file_dir") is not None:
            kwargs["lakehouse_dir"] = logging_context["log_file_dir"]
        log_init_fn(**kwargs)
        # spark_logging registers the logger globally; return a standard logger with the same name
        import logging as _logging
        return _logging.getLogger(logging_context.get("log_file_name", "EDW_Stage"))

    name = logging_context.get("log_file_name", "EDW_Stage")
    level = logging_context.get("logging_level", "INFO")
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    if not logger.handlers:
        logger.addHandler(logging.StreamHandler(sys.stdout))
    return logger


def _resolve_notebook_name(
    current_nb_name: str | None,
    staging_table_path: str,
) -> str:
    """Return a non-empty notebook identifier for the NotebookName column.

    Resolution order:
      1. adapter.get_current_notebook_name() result if non-empty.
      2. The suffix after the last '__' in staging_table_path.
      3. The full staging_table_path as a last resort.
    """
    if current_nb_name and current_nb_name.strip():
        return current_nb_name.strip()
    if "__" in staging_table_path:
        return staging_table_path.rsplit("__", 1)[-1]
    return staging_table_path


# ============================================================================
# STAGING MAIN FUNCTION FACTORY
# ============================================================================

class StagingMain:
    """A staging notebook's entry point, returned by ``create_staging_main_function``.

    Called with the notebook's one argument, it stages: builds the phase, runs the business
    function, drops and writes the phase's staging table, and returns an ``ExecutionResult``.
    ``preview`` runs the business function without writing, for a notebook run by hand (F258).
    """

    def __init__(self, run: Callable[..., ExecutionResult], create_staging_dataframe_fn: Callable[..., Any],
                 adapter: PlatformAdapter) -> None:
        self._run = run
        self._fn = create_staging_dataframe_fn
        self._adapter = adapter

    def __call__(
        self,
        stage_context_str: str,
        *,
        stage_name: str | None = None,
        data_storage_path: str | None = None,
        data_eng_path: str | None = None,
    ) -> ExecutionResult:
        """Stage: the payload the orchestrator sends, or the load-entity JSON as stored (F254)."""
        return self._run(stage_context_str, stage_name=stage_name,
                         data_storage_path=data_storage_path, data_eng_path=data_eng_path)

    def preview(
        self,
        stage_context_str: str,
        *,
        stage_name: str | None = None,
        data_storage_path: str | None = None,
        data_eng_path: str | None = None,
    ) -> Any | None:
        """The business function's frame for a run by hand; ``None`` from a pipeline.

        Given the load-entity JSON, it builds the running notebook's phase as ``staging_phase``
        does, with this ``main``'s adapter and the same keyword arguments, and returns what the
        business function returns: a lazy frame, nothing dropped or written. Given a phase
        payload, as the orchestrator sends (or one built by hand), it returns ``None`` without
        building a phase or calling the function, so a notebook may keep the call: a pipeline
        run pays only a JSON parse of what the orchestrator itself serialized.

        Raises:
            ValueError: for text that is not a JSON object (only ever typed or pasted by hand),
                and for a load entity whose stage cannot be chosen or that fails validation, as
                ``staging_phase`` does.
        """
        try:
            data = json.loads(stage_context_str)
        except ValueError as exc:
            raise ValueError(f"main.preview: stage_context_str is not JSON: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError(
                f"main.preview: stage_context_str is a JSON {type(data).__name__}, not the "
                "load-entity object or a phase payload")
        if not _is_load_entity(data):
            return None
        phase = staging_phase(stage_context_str, adapter=self._adapter, stage_name=stage_name,
                              data_storage_path=data_storage_path, data_eng_path=data_eng_path)
        return phase.call(self._fn)


def create_staging_main_function(
    create_staging_dataframe_fn: Callable,
    adapter: PlatformAdapter | None = None,
    log_init_fn: Callable | None = None,
    get_logs_fn: Callable | None = None,
    spark: Any | None = None,
) -> StagingMain:
    """Factory that wraps staging business logic in standardised orchestration.

    Args:
        create_staging_dataframe_fn: Business logic with signature
            ``(storage_path, staging_context, global_context, notebook_name) -> DataFrame``.
            ``storage_path`` is the notebook's ``platform_context.data_storage_lakehouse_path``.
            A function that also declares a parameter named ``hwm_context`` or
            ``extensions_context``, passable by keyword, is given the notebook's section of that
            name (``extensions_context`` is ``{}`` when the notebook has none).
            Must NOT include SCD columns — they are added downstream — except the deleted
            flag column, which a source that marks deleted rows may stage as the delete
            signal (F127).
            Must NOT include ``Constants.EXCLUDE_COLUMNS`` — they are added here.
        adapter: Platform adapter.  Defaults to ``FabricAdapter()``. A source
            copy without ``fabric_adapter.py`` cannot construct that default, so
            pass ``adapter=`` explicitly on any non-Fabric platform.
        spark: Deprecated and unused: the staging table is dropped with the
            staged frame's own session (F238). Passing it warns.
        log_init_fn: Optional ``init_logs`` from spark_logging for rich capture.
        get_logs_fn: Optional ``get_logs_json`` from spark_logging.

    Returns:
        A ``StagingMain``: ``main(stage_context_str, *, stage_name=None, data_storage_path=None,
        data_eng_path=None) -> ExecutionResult``. ``stage_context_str`` is the payload the
        orchestrator sends, or the load-entity JSON as stored, from which ``main`` builds the
        running notebook's phase with
        :func:`~spark_quick_start.orchestration.staging_phase.staging_phase` (F254); the keyword
        arguments are that function's. Either way ``main`` drops and writes the phase's staging
        table. ``main.preview(...)`` runs the business function without writing, for a run by
        hand, and returns ``None`` from a pipeline (F258).
    """
    if spark is not None:
        warnings.warn(
            "spark= has had no effect since the staging table is dropped with the staged "
            "frame's own session, and is deprecated; it will be removed. Delete the argument.",
            DeprecationWarning,
            stacklevel=2,
        )
    if adapter is None:
        from spark_quick_start.adapters.fabric_adapter import FabricAdapter
        _adapter: PlatformAdapter = FabricAdapter()
    else:
        _adapter = adapter

    def _get_logs() -> str:
        if get_logs_fn:
            try:
                return get_logs_fn()
            except Exception:
                pass
        return ""

    def main(
        stage_context_str: str,
        *,
        stage_name: str | None = None,
        data_storage_path: str | None = None,
        data_eng_path: str | None = None,
    ) -> ExecutionResult:
        start_time = datetime.now(UTC)
        metrics = ExecutionMetrics(start_time=start_time.isoformat())
        correlation_id = str(uuid.uuid4())
        logger = None

        try:
            # One phase, whichever form the notebook was given (F254); the business function
            # gets the same arguments from either.
            phase = staging_phase(
                stage_context_str, adapter=_adapter, stage_name=stage_name,
                data_storage_path=data_storage_path, data_eng_path=data_eng_path,
            )
            correlation_id = phase.runtime_context.get("correlation_id") or str(uuid.uuid4())
            current_nb_name = phase.stage_name

            logger = initialize_logging(phase.logging_context, correlation_id, phase.staging_context, log_init_fn)
            logger.info(f"Starting staging: {current_nb_name} | correlation_id={correlation_id}")

            staging_table = phase.phase_table_path
            # F138: hwm_context and extensions_context, to a function whose signature asks for them.
            staging_df = phase.call(create_staging_dataframe_fn).withColumn(
                "NotebookName", F.lit(_resolve_notebook_name(current_nb_name, staging_table)))

            # Drop last run's table only now that the business logic has produced a frame (F238):
            # the frame's session serves the drop on every platform, and a staging function that
            # raises leaves the previous table in place to debug. drop_delta returns quietly when
            # nothing is there, refuses a path holding something that is not Delta, and runs
            # DROP TABLE for a Unity Catalog name. Cost: one existence check and the drop, no
            # Spark action on the data. A staging function must not read its own staging table:
            # the frame is lazy, and the drop would empty it silently (F129).
            _adapter.drop_delta(staging_df.sparkSession, staging_table)

            # staging is an unfiltered full overwrite of staging_df, so the write's
            # own row count (read for free from Delta commit metadata, see
            # write_staging_data) equals both source_count and target_count —
            # no separate .count() needed.
            target_count = run_with_delta_retry(
                lambda: write_staging_data(staging_df, staging_table, _adapter, logger)
            )
            metrics.source_count = target_count
            metrics.target_count = target_count
            logger.info(f"Source records: {target_count}")
            if target_count == 0:
                logger.warning("No source records found — may be expected for incremental loads")

            end_time = datetime.now(UTC)
            metrics.end_time = end_time.isoformat()
            metrics.duration_seconds = (end_time - start_time).total_seconds()
            logger.info(f"Staging complete: {target_count} rows in {metrics.duration_seconds:.2f}s")

            return ExecutionResult(
                status="success",
                has_error=False,
                metrics=asdict(metrics),
                logs=_get_logs(),
                correlation_id=correlation_id,
            )

        except Exception as exc:
            tb = traceback.format_exc()
            if logger:
                logger.error(f"Staging failed: {type(exc).__name__} — {exc}\n{tb}")
            end_time = datetime.now(UTC)
            metrics.end_time = end_time.isoformat()
            metrics.duration_seconds = (end_time - start_time).total_seconds()
            return ExecutionResult(
                status="error",
                has_error=True,
                error_details=ErrorDetails.from_exception(exc, tb).to_dict(),
                metrics=asdict(metrics),
                logs=_get_logs(),
                correlation_id=correlation_id,
            )

    return StagingMain(main, create_staging_dataframe_fn, _adapter)


# ============================================================================
# STAGING PHASE ORCHESTRATION
# ============================================================================

def _build_dag(
    ctx_manager: Any,
    timeout_seconds: int,
    logger: Any,
    stage_indices: list[int] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[str]]:
    """Build the DAG dict, activity list, and staging table paths for parallel execution."""
    stages = ctx_manager.staging_ctx.stages
    if stage_indices is None:
        stage_indices = list(range(len(stages)))

    activities: list[dict[str, Any]] = []
    staging_tables: list[str] = []

    for idx in stage_indices:
        nb_name = stages[idx]["nb_name"]
        _path = stages[idx].get("path")
        nb_path = f"{_path}/{nb_name}" if _path else nb_name
        activity_name = f"Stage_{idx + 1}_{nb_name}"
        phase = phase_of(ctx_manager, idx)
        staging_tables.append(phase.phase_table_path)
        activities.append({
            "name": activity_name,
            "path": nb_path,
            "timeoutPerCellInSeconds": timeout_seconds,
            "args": {"stage_context_str": phase.to_json()},
        })
        logger.info(f"Prepared stage {idx + 1}: {nb_name}")

    dag = {
        "activities": activities,
        "timeoutInSeconds": timeout_seconds * max(len(activities), 1) * 2,
        "concurrency": len(activities),
    }
    return dag, activities, staging_tables


def _execute_sequential(
    ctx_manager: Any,
    executor: NotebookExecutor,
    timeout_seconds: int,
    logger: Any,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[str]]:
    """Execute staging notebooks one-by-one. Returns (results, activities, staging_tables)."""
    results: dict[str, Any] = {}
    activities: list[dict[str, Any]] = []
    staging_tables: list[str] = []
    total = len(ctx_manager.staging_ctx.stages)

    for idx, stage in enumerate(ctx_manager.staging_ctx.stages):
        nb_name = stage["nb_name"]
        _path = stage.get("path")
        nb_path = f"{_path}/{nb_name}" if _path else nb_name
        activity_name = f"Stage_{idx + 1}_{nb_name}"
        phase = phase_of(ctx_manager, idx)
        staging_tables.append(phase.phase_table_path)

        activity: dict[str, Any] = {
            "name": activity_name,
            "path": nb_path,
            "timeoutPerCellInSeconds": timeout_seconds,
            "args": {"stage_context_str": phase.to_json()},
        }
        activities.append(activity)
        logger.info(f"Executing stage {idx + 1}/{total}: {nb_name}")

        exit_val = executor.run_single(nb_path, timeout_seconds, activity["args"])
        results[activity_name] = {"exitVal": exit_val}

    return results, activities, staging_tables


_STAGING_METRIC_KEYS = {"source_count", "target_count", "duration_seconds"}


def _process_staging_results(
    results: dict[str, Any],
    activities: list[dict[str, Any]],
    logger: Any,
) -> tuple[int, int]:
    """Parse notebook results, log metrics, and raise ValueError if any notebook failed.

    Returns:
        (source_count, target_count) summed across all activities in this
        batch — each staging notebook's ``main()`` already computes these
        for free (see ``write_staging_data``); this just stops discarding
        them after logging.
    """
    failed: list[dict[str, Any]] = []
    source_count = 0
    target_count = 0

    for activity in activities:
        act_name = activity["name"]
        nb_name = activity["path"]

        if act_name not in results:
            failed.append({"notebook": nb_name, "error": "No result returned", "logs": ""})
            logger.error(f"No result for: {nb_name}")
            continue

        try:
            res = NotebookExecutionResult(nb_name, results[act_name])
            if res.has_error:
                logger.error(f"Failed: {nb_name}\n{res.format_error_details()}")
                failed.append({"notebook": nb_name, "error": res.format_error_details(), "logs": res.logs_str})
            else:
                source_count += res.get_metric("source_count", 0) or 0
                target_count += res.get_metric("target_count", 0) or 0
                if isinstance(logger, OrchestratorLogger):
                    logger.info(
                        "staging_notebook",
                        tags={"event": "completed", "notebook": nb_name},
                        metrics=[
                            {"metricName": k, "metricValue": v}
                            for k, v in res.metrics.items()
                            if k in _STAGING_METRIC_KEYS and isinstance(v, (int, float))
                        ],
                    )
                else:
                    logger.info(f"Completed: {nb_name} | {res.format_metrics()}")
        except Exception as exc:
            err_msg = f"Could not parse result: {exc}"
            logger.error(f"{nb_name}: {err_msg}")
            failed.append({"notebook": nb_name, "error": err_msg, "logs": str(results[act_name])[:500]})

    logger.info(f"Staging summary — success: {len(activities) - len(failed)}, failed: {len(failed)}")

    if failed:
        summary = f"Staging failed: {len(failed)} notebook(s)\n" + "\n".join(
            f"  {f['notebook']}: {f['error']}" for f in failed
        )
        raise ValueError(summary)

    return source_count, target_count


def execute_staging_phases(
    ctx_manager: Any,
    executor: NotebookExecutor,
    logger: Any,
) -> tuple[list[str], int, int]:
    """Execute all staging phases and return the staging Delta table paths + counts.

    Execution mode is driven by ``runtime_context.parallel_execution_enabled`` and
    ``runtime_context.max_parallel_staging``:

    * Sequential (default): one notebook at a time.
    * Parallel (all at once): all notebooks in one DAG call.
    * Batched parallel: groups of *N* notebooks (``max_parallel_staging``).

    Args:
        ctx_manager: The parsed, validated sections: the ``LoadContext`` the staging step
            receives, or a ``LoadContextManager``. Each phase is built by ``phase_of`` (F254).
        executor: NotebookExecutor instance wrapping a PlatformAdapter.
        logger: Logger instance for orchestration events.

    Returns:
        (staging_table_paths, source_count, target_count) — one path per
        stage; the two counts are summed across all stages from each
        staging notebook's own metrics (see ``write_staging_data`` — free,
        no extra ``.count()``).

    Raises:
        ValueError: if any staging notebook reports an error.
    """
    parallel = ctx_manager.runtime_ctx.parallel_execution_enabled
    timeout = ctx_manager.global_ctx.notebook_timeout_seconds
    max_parallel = ctx_manager.runtime_ctx.max_parallel_staging
    total = len(ctx_manager.staging_ctx.stages)

    mode = "PARALLEL" if parallel and total > 1 else "SEQUENTIAL"
    logger.info(f"Executing {total} staging phase(s) — mode: {mode}")
    if parallel and max_parallel:
        logger.info(f"Max concurrent notebooks: {max_parallel}")

    all_tables: list[str] = []
    total_source_count = 0
    total_target_count = 0

    if parallel and total > 1:
        if max_parallel and max_parallel < total:
            # Batched parallel
            for batch_start in range(0, total, max_parallel):
                batch_indices = list(range(batch_start, min(batch_start + max_parallel, total)))
                logger.info(f"Batch {batch_start // max_parallel + 1}: stages {[i + 1 for i in batch_indices]}")
                dag, activities, tables = _build_dag(ctx_manager, timeout, logger, batch_indices)
                batch_results = executor.run_parallel(dag)
                batch_source, batch_target = _process_staging_results(batch_results, activities, logger)
                total_source_count += batch_source
                total_target_count += batch_target
                all_tables.extend(tables)
        else:
            # All at once
            dag, activities, tables = _build_dag(ctx_manager, timeout, logger)
            results = executor.run_parallel(dag)
            total_source_count, total_target_count = _process_staging_results(results, activities, logger)
            all_tables = tables
    else:
        results, activities, tables = _execute_sequential(ctx_manager, executor, timeout, logger)
        total_source_count, total_target_count = _process_staging_results(results, activities, logger)
        all_tables = tables

    logger.info("All staging phases completed")
    return all_tables, total_source_count, total_target_count
