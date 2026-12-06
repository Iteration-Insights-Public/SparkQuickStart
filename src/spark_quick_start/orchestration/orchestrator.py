"""
orchestrator.py — LoadOrchestrator entry point.

Contains: LoadOrchestrator class only.
Does NOT contain: platform-specific imports, Spark logic, SCD logic,
    logging session management, or any import from spark_load_orchestration.

Usage (Fabric notebook)::

    from spark_quick_start.orchestration import LoadOrchestrator

    result = LoadOrchestrator(
        load_context_json=load_context,
        spark=spark,
        platform="fabric",
        data_storage_path=mssparkutils.lakehouse.get("DataStorage").abfsPath,
        data_eng_path=mssparkutils.lakehouse.get("DataEngineering").abfsPath,
    ).run()
    mssparkutils.notebook.exit(result.to_json())

Usage (Databricks job)::

    result = LoadOrchestrator(
        load_context_json=load_context,
        spark=spark,
        platform="databricks",
        data_storage_path=storage_path,
        data_eng_path=eng_path,
    ).run()

Usage (local / testing)::

    from spark_quick_start.adapters import LocalAdapter
    adapter = LocalAdapter(notebook_registry={"NB_Stage": my_fn})
    result = LoadOrchestrator(
        load_context_json=ctx,
        spark=spark,
        adapter=adapter,
        data_storage_path="/tmp/storage",
        data_eng_path="/tmp/eng",
    ).run()
    assert result.status == "success"
"""
from __future__ import annotations

import contextlib
import importlib
import traceback
import uuid
from dataclasses import asdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from pyspark.sql import SparkSession

from spark_quick_start.adapters.platform_adapter import PlatformAdapter
from spark_quick_start.logger import OrchestratorLogger
from spark_quick_start.orchestration.context_manager import LoadContextManager, load_context_of
from spark_quick_start.orchestration.metrics import StageMetricsCollector
from spark_quick_start.orchestration.models import ErrorDetails, ExecutionMetrics, ExecutionResult

if TYPE_CHECKING:
    # _run_pipeline's return annotation referenced PipelineState without it ever
    # being imported at module scope — the name is only bound inside the method
    # body. `from __future__ import annotations` keeps the annotation a string,
    # so this never failed at runtime, but it left the signature unresolvable
    # for both ruff (F821) and mypy ("Name 'PipelineState' is not defined").
    from spark_quick_start.orchestration.transformers.base import LoadContext
    from spark_quick_start.orchestration.transformers.state import PipelineState

# Maps platform string → dotted class path for lazy adapter resolution.
_PLATFORM_MAP = {
    "fabric": "spark_quick_start.adapters.fabric_adapter.FabricAdapter",
    "databricks": "spark_quick_start.adapters.databricks_adapter.DatabricksAdapter",
    "local": "spark_quick_start.adapters.local_adapter.LocalAdapter",
}


def _reset_reports(transformers: list[Any]) -> None:
    """Set every step's reported counts and watermark back to ``None`` before a run (F234).

    The provider attributes live on the step instances, and a second ``run()`` on one
    orchestrator reuses them: unreset, a writer this run skipped would still carry the last
    run's counts, and ``inserted is not None``, the proof that it ran (F117), would hold.
    ``hwm_column`` is left alone: it names a column, not a result, and a step may set it in
    ``__init__``. Every step a wrapper may run is reset, at any depth (F247), since any may run.
    """
    from spark_quick_start.orchestration.transformers.protocols import (
        HWMProvider,
        SCDMetricsProvider,
        SourceMetricsProvider,
    )
    from spark_quick_start.orchestration.transformers.steps import possible_leaves

    reported = (
        (SCDMetricsProvider, ("inserted", "updated")),
        (HWMProvider, ("hwm_before", "hwm_after")),
        (SourceMetricsProvider, ("source_count", "target_count")),
    )
    for step in (leaf for t in transformers for leaf in possible_leaves(t)):
        for protocol, names in reported:
            if isinstance(step, protocol):
                for name in names:
                    setattr(step, name, None)



_LEGACY_KIND_ATTRIBUTES = ("scd_style_only", "data_vault_style", "required_scd_type")


def _refuse_legacy_kind_attributes(step: Any) -> None:
    """Refuse a step still declaring the kinds it writes for the pre-0.7.0 way (F259).

    Ignored, the attribute would let the step run under any kind; the message names the
    ``target_kinds`` that says the same. Every step a wrapper may run is checked, run or not.

    Raises:
        ValueError: naming the step, the attribute and its ``target_kinds`` equivalent.
    """
    cls = type(step)
    for attribute in _LEGACY_KIND_ATTRIBUTES:
        if not hasattr(cls, attribute):
            continue
        value = getattr(cls, attribute)
        # A false value said "every kind", which is no target_kinds at all.
        kinds = (["scd1", "scd2"] if attribute == "scd_style_only" else [value]) if value else None
        equivalent = (f"target_kinds = frozenset({{{', '.join(repr(k) for k in kinds)}}})"
                      if kinds else "nothing: remove it")
        raise ValueError(
            f"{cls.__name__} declares {attribute} = {value!r}, which 0.7.0 no longer reads; declare "
            f"{equivalent}."
        )

class LoadOrchestrator:
    """Entry point for a single entity load run.

    Instantiated by the Main Load Notebook. Wires up LoadContextManager,
    OrchestratorLogger and the appropriate PlatformAdapter; the NotebookExecutor
    that runs staging notebooks is built by StagingTransformer, not here.
    Steps are registered with add(), add_if() and set_source(); run() executes
    the registered chain (a SourceTransformer first, then ProcessTransformers)
    and returns an ExecutionResult.

    The orchestrator never imports notebookutils, mssparkutils, or dbutils
    directly. All platform-specific behaviour is delegated to PlatformAdapter.

    Args:
        load_context_json: JSON string containing every context section
            (global_context, staging_context, target_context, runtime_context,
            logging_context). Optionally also hwm_context, dqd_context and
            extensions_context (the caller's own data). A platform_context or
            dqf_context section is refused with ValueError when run() parses
            the JSON: the library fills platform_context from data_storage_path
            and data_eng_path, and DQF was removed (F146).
        spark: Active SparkSession for Delta I/O.
        adapter: Platform adapter. When None, resolved from ``platform``.
            Explicit injection takes priority.
        platform: String code for adapter resolution when adapter is None.
            Accepted values: "fabric", "databricks", "local".
            Ignored when adapter is provided.
        data_storage_path: Resolved value for {DataStorageLakehouse}.
            Pass "" when no placeholder is used.
        data_eng_path: Resolved value for {DataEngineeringLakehouse}.
            Pass "" when no placeholder is used.
        logger: Pre-constructed OrchestratorLogger. When None, built from
            logging_context inside the JSON. Explicit injection is for testing.
    """

    def __init__(
        self,
        load_context_json: str,
        spark: SparkSession,
        *,
        adapter: PlatformAdapter | None = None,
        platform: str = "fabric",
        data_storage_path: str = "",
        data_eng_path: str = "",
        logger: OrchestratorLogger | None = None,
    ) -> None:
        self._load_context_json = load_context_json
        self._spark = spark
        self._adapter = adapter if adapter is not None else self._resolve_adapter(platform)
        self._data_storage_path = data_storage_path
        self._data_eng_path = data_eng_path
        self._injected_logger = logger
        self._transformers: list[Any] = []
        # The last PipelineState a step returned in the current run(); what the `finally`
        # reads to release cached frames, including when a later step raised.
        self._last_state: PipelineState | None = None
        # The current run()'s LoadContext, once _run_pipeline has built it: what the `finally`
        # derives scratch table names from (F240). Not a record of what was written.
        self._last_load_ctx: LoadContext | None = None
        # The position whose step left the pipeline halted, in the last run; None when none did.
        # A plain step after it was called but short-circuited by its template (F257).
        self._halted_at: int | None = None

    # ── Public API ────────────────────────────────────────────────────────────

    def add(self, transformer: Any) -> LoadOrchestrator:
        """Add a transformer to the pipeline. Returns self for chaining.

        The first transformer must be a SourceTransformer, or a CompositeStep of kind
        "source" (``.set_source()``). Subsequent entries must be ProcessTransformer
        instances, CompositeSteps of kind "process" (``.add_if()``), or plain
        callables with signature (DataFrame, LoadContext) -> DataFrame.
        spark and adapter are injected into base-class transformers at
        .run() time — not at .add() time.
        """
        self._transformers.append(transformer)
        return self

    def add_if(
        self,
        predicate: Any,
        transformer: Any,
        label: str | None = None,
    ) -> LoadOrchestrator:
        """Add a transformer that only runs when predicate is True.

        Equivalent to .add(ConditionalTransformer(predicate, transformer, label)).
        When the predicate is False the step is skipped and a DEBUG log entry
        is emitted using label (or the inner transformer's class name).

        Args:
            predicate: A plain bool or Callable[[LoadContext], bool].
                Evaluated at run() time after LoadContext is resolved.
            transformer: The ProcessTransformer to conditionally apply.
            label: Optional human-readable name shown in logs and __repr__.

        Returns:
            self, for chaining.
        """
        from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
        return self.add(ConditionalTransformer(predicate, transformer, label=label))

    def set_source(
        self,
        predicate: Any,
        source_if_true: Any,
        source_if_false: Any,
        label: str | None = None,
    ) -> LoadOrchestrator:
        """Set the pipeline source, choosing between two SourceTransformers at runtime.

        Equivalent to .add(ConditionalSourceTransformer(predicate, source_if_true,
        source_if_false, label)). Must be the first call in the chain.

        Args:
            predicate: A plain bool or Callable[[LoadContext], bool].
            source_if_true: SourceTransformer used when predicate is True.
            source_if_false: SourceTransformer used when predicate is False.
            label: Optional name for log messages.

        Example::

            .set_source(
                lambda ctx: ctx.dqd_ctx is not None,
                DQDTransformer(),
                StagingTransformer(),
            )
        """
        from spark_quick_start.orchestration.transformers.conditional_source import (
            ConditionalSourceTransformer,
        )
        return self.add(ConditionalSourceTransformer(predicate, source_if_true, source_if_false, label=label))

    def run(self) -> ExecutionResult:
        """Execute the complete entity load pipeline.

        Steps:
        1. Parse and validate every context section.
        2. Initialize OrchestratorLogger (unless pre-injected).
        3. Log Spark runtime configuration (pre-staging).
        4. Execute the registered transformer chain (_run_pipeline).
        5. Harvest metrics from the steps that ran: inserted/updated counts
           from the SCDMetricsProvider whose counts are set; the watermark
           from the HWMProvider reporting for hwm_context.hwm_column_name
           when hwm_context is present (it wins even when it found none,
           F138), else from the first one with hwm_after set; source/target
           counts from the SourceMetricsProvider. When no HWMProvider
           matched, the watermark is read from the target table, with
           before == after: the latest effective-from under scd1/scd2, load
           timestamp under the Data Vault styles, and under landing the latest
           hwm_context.hwm_column_name, rendered as StagingTransformer renders
           it (F250). Under landing that read is a max() aggregation over the
           whole target, one Spark action per run with no reporting step. The watermark after is held at the one before
           when the pipeline halted, or when a registered writer did not run
           (F232).
        6. Log Spark runtime configuration (post-merge).
        7. Release every frame a step cached (PipelineState.cached), then
           finalize and persist logs — both on success and on failure.
        8. Return ExecutionResult.

        On any unhandled exception, including no transformers registered:
        captures traceback, finalizes logs with success=False, and returns
        ExecutionResult(status="error"). Does not re-raise.

        Returns:
            ExecutionResult with status, metrics (including hwm_value_before /
            hwm_value_after), logs JSON, and correlation_id.
        """
        start_dt = datetime.now(UTC)
        metrics = ExecutionMetrics(start_time=start_dt.isoformat())
        correlation_id = str(uuid.uuid4())
        logger: OrchestratorLogger = self._injected_logger or OrchestratorLogger()
        collector = StageMetricsCollector()
        self._last_state = None
        self._last_load_ctx = None
        self._halted_at = None

        _success = False
        _error_details: dict | None = None
        _early_exit = False
        _early_exit_reason = ""
        logs_json = ""

        try:
            # ── 1. Parse and validate ────────────────────────────────────────
            ctx = LoadContextManager(self._load_context_json)
            ctx.parse(self._data_storage_path, self._data_eng_path)
            ctx.validate_all()

            # Narrow once rather than dereferencing ctx.runtime_ctx repeatedly.
            # LoadContextManager declares its contexts Optional because they are
            # populated by parse(), which validate_all() above requires — see
            # issue #34. Checking here keeps the invariant in one place and
            # keeps both reads below type-safe.
            runtime_ctx = ctx.runtime_ctx
            if runtime_ctx is None:  # pragma: no cover — validate_all() guarantees parse
                raise RuntimeError(
                    "LoadContextManager.validate_all() returned with runtime_ctx unset."
                )

            correlation_id = runtime_ctx.correlation_id or correlation_id

            # ── 2. Initialize logger ─────────────────────────────────────────
            if self._injected_logger is None:
                logger = OrchestratorLogger.from_logging_context(
                    ctx.logging_ctx,
                    correlation_id,
                    self._adapter,
                    pipeline_name=runtime_ctx.pipeline_name,
                )

            logger.info(
                f"LoadOrchestrator.run() started | entity={ctx.global_ctx.entity_name}"
                f" | correlation_id={correlation_id}"
            )

            # ── 3. Pre-staging runtime log ───────────────────────────────────
            from spark_quick_start.orchestration.load_pipeline import log_runtime
            log_runtime(self._spark, "pre-staging", logger)

            # ── 4–11. Transformer pipeline + SCD metrics ─────────────────────
            hwm_before: str | None = None
            hwm_after: str | None = None
            inserted = 0
            updated = 0
            source_count = 0
            target_count = 0

            if not self._transformers:
                raise ValueError(
                    "LoadOrchestrator.run(): no transformers registered. "
                    "Call .add() with a SourceTransformer before .run()."
                )

            _pipeline_state = self._run_pipeline(ctx, logger, collector)

            if _pipeline_state.halted:
                _early_exit = True
                _early_exit_reason = _pipeline_state.halt_reason
                logger.info(f"Pipeline halted early: {_early_exit_reason}")

            from spark_quick_start.orchestration.transformers.protocols import (
                HWMProvider,
                SCDMetricsProvider,
                SourceMetricsProvider,
            )
            from spark_quick_start.orchestration.transformers.steps import (
                CompositeStep,
                active_leaves,
                kind_of,
                possible_leaves,
                runs_when_halted,
            )

            # The real steps that ran this run, at any depth: a wrapper's branch that did not run
            # is not among them (F247), nor a plain step after the halt, which its template
            # short-circuited unless it runs when halted (F257). A wrapper answers for itself;
            # a plain callable has no template and is called whatever the halt.
            # And every step any wrapper could have run.
            halted_at = self._halted_at
            active = [
                leaf for i, t in enumerate(self._transformers)
                if halted_at is None or i <= halted_at or isinstance(t, CompositeStep)
                or runs_when_halted(t) or kind_of(t) == "callable"
                for leaf in active_leaves(t)
            ]
            possible = [leaf for t in self._transformers for leaf in possible_leaves(t)]

            # Which .add_if() branch ran is the wrapper's active_step(); the counts not None
            # prove that a step it called completed its write (F117, F247), since a plain
            # writer short-circuited by a halt is still called. The proof is the counts, not
            # hwm_after: the post-write watermark read may fail and be swallowed, and the
            # counts are still real.
            scd_tx = next(
                (t for t in active
                 if isinstance(t, SCDMetricsProvider)
                 and t.inserted is not None
                 and t.updated is not None),
                None,
            )
            if scd_tx is not None:
                # Not None: the scan above admits only a step whose counts are set.
                inserted = scd_tx.inserted or 0
                updated = scd_tx.updated or 0

            # F138: with a load-context hwm_context, the step that reported for its column
            # owns the watermark even when it found none (a first run that staged nothing).
            # F252: and only that step. A writer reports a load time from another column, and
            # fed back as hwm_value it would skip older source rows; with no owner, the
            # watermark is read from the target below, or held. Without hwm_context, the first
            # provider that reported, as before.
            hwm_owner = ctx.hwm_ctx.hwm_column_name if ctx.hwm_ctx is not None else None
            # Among the steps that ran (F247, F257): a provider skipped by an .add_if() or a halt
            # keeps the hwm_column it set last run, and would own a watermark it never read.
            hwm_tx = next(
                (t for t in active if isinstance(t, HWMProvider) and t.hwm_column == hwm_owner),
                None,
            ) if hwm_owner is not None else next(
                (t for t in active if isinstance(t, HWMProvider) and t.hwm_after is not None),
                None,
            )
            hwm_before = hwm_tx.hwm_before if hwm_tx else None
            hwm_after = hwm_tx.hwm_after if hwm_tx else None
            hwm_column = hwm_tx.hwm_column if hwm_tx else None

            # Unlike scd_tx, there's exactly one active source per run (picked by
            # ConditionalSourceTransformer at .set_source() time if used), so no
            # "which of several candidates actually ran" guard is needed here —
            # isinstance is enough. source_count/target_count may be None (not
            # computed, e.g. DQDTransformer without hwm_context) — collapse
            # to 0 here since ExecutionMetrics's fields are typed int, not
            # Optional[int]; see SourceMetricsProvider's docstring.
            source_tx = next((t for t in active if isinstance(t, SourceMetricsProvider)), None)
            if source_tx is not None:
                source_count = source_tx.source_count or 0
                target_count = source_tx.target_count or 0

            if hwm_tx is None and ctx.hwm_ctx is not None:
                hwm_before = hwm_after = self._target_watermark(ctx, logger)
                hwm_column = ctx.hwm_ctx.hwm_column_name
            elif hwm_tx is None:
                # No provider ran (early exit or first load) — read current HWM directly.
                # hwm_before == hwm_after because nothing changed. Each style names its own
                # column (F249): a Data Vault table has no effective-from column, and its load
                # timestamp is the nearest thing (F159). Landing always has an hwm_context.
                from spark_quick_start.orchestration.transformers._pipeline import (
                    get_high_watermark,
                )
                target_path = ctx.global_ctx.target_table_path
                if self._adapter.delta_table_exists(self._spark, target_path):
                    try:
                        scd = ctx.target_ctx
                        assert scd is not None  # validate_all() parsed it
                        column = scd.style.watermark_column()
                        current_hwm = get_high_watermark(
                            self._spark, target_path, self._adapter, hwm_column=column,
                        )
                        hwm_before = hwm_after = current_hwm
                        hwm_column = column
                    except Exception:
                        pass

            # F232: the caller stores hwm_value_after and reads from it next run, so it may
            # move past the batch only when a writer wrote the batch. A halt, which any step may
            # impose, holds it as an error does; so does a registered writer that did not run (a
            # false .add_if()). Holding costs a re-read of the same rows; moving loses them for
            # good. A writer that is no SCDMetricsProvider cannot be seen, and keeps the old rule.
            if _pipeline_state.halted:
                held_because = "the pipeline halted"
            elif scd_tx is None and any(isinstance(t, SCDMetricsProvider) for t in possible):
                held_because = "no registered writer ran"
            else:
                held_because = None
            if held_because is not None and hwm_after != hwm_before:
                logger.info(f"Watermark held at {hwm_before!r}, not {hwm_after!r}: {held_because}")
                hwm_after = hwm_before

            # ── 12. Post-merge runtime log ───────────────────────────────────
            log_runtime(self._spark, "post-merge", logger)

            # ── 13. Finalise metrics ─────────────────────────────────────────
            end_dt = datetime.now(UTC)
            metrics.end_time = end_dt.isoformat()
            metrics.duration_seconds = (end_dt - start_dt).total_seconds()
            metrics.inserted_count = inserted
            metrics.updated_count = updated
            metrics.source_count = source_count
            metrics.target_count = target_count
            metrics.hwm_value_before = hwm_before
            metrics.hwm_value_after = hwm_after
            metrics.hwm_column = hwm_column

            logger.info(
                f"LoadOrchestrator.run() complete"
                f" | hwm_before={hwm_before} | hwm_after={hwm_after}"
                f" | duration={metrics.duration_seconds:.2f}s"
            )
            _success = True

        except Exception as exc:
            tb = traceback.format_exc()
            try:
                logger.error(
                    f"LoadOrchestrator.run() failed: {type(exc).__name__} — {exc}\n{tb}"
                )
            except Exception:
                pass
            end_dt = datetime.now(UTC)
            metrics.end_time = end_dt.isoformat()
            metrics.duration_seconds = (end_dt - start_dt).total_seconds()
            _error_details = ErrorDetails.from_exception(exc, tb).to_dict()

        finally:
            # Release first, so a failed release's warning is in the log that follows.
            self._release_cached(logger)
            self._drop_scratch(logger)
            # Always finalize logs — exactly once, regardless of success or failure.
            # Mirrors the legacy notebook pattern: finalize_logs(success=_success)
            # called in the finally block so logs are never lost.
            try:
                logs_json = logger.finalize(success=_success)
            except Exception:
                logs_json = ""

        if _success:
            return ExecutionResult(
                status="success",
                has_error=False,
                metrics=asdict(metrics),
                logs=logs_json,
                correlation_id=correlation_id,
                early_exit=_early_exit,
                early_exit_reason=_early_exit_reason,
                stages=collector.stages,
            )
        return ExecutionResult(
            status="error",
            has_error=True,
            error_details=_error_details,
            metrics=asdict(metrics),
            logs=logs_json,
            correlation_id=correlation_id,
            stages=collector.stages,
        )

    # ── Private helpers ───────────────────────────────────────────────────────

    def _run_pipeline(self, ctx, logger, collector: StageMetricsCollector) -> PipelineState:
        """Execute the transformer list and return the final PipelineState.

        Validates pipeline structure, wires spark/adapter/logger into base-class
        transformers, calls produce() on the source, then chains all
        process transformers in order. Plain callables with signature
        (DataFrame, LoadContext) -> DataFrame are shimmed automatically.
        Raises ValueError on structural errors; other exceptions propagate
        to run() which wraps them.
        """
        from spark_quick_start.orchestration.transformers.steps import (
            StepServices,
            check_kinds,
            inject_services,
            kind_of,
            possible_leaves,
        )

        if not self._transformers:
            raise ValueError("_run_pipeline called with empty transformer list.")

        # Where a step may stand is its kind: a transformer's base class, or a composite's
        # `kind` (F247), since a wrapper is not a transformer.
        source = self._transformers[0]
        if kind_of(source) != "source":
            raise ValueError(
                "LoadOrchestrator: first transformer must be a SourceTransformer, "
                f"got {type(source).__name__}. Add a StagingTransformer or "
                "DQDTransformer as the first .add() call."
            )

        for i, t in enumerate(self._transformers[1:], start=1):
            if kind_of(t) == "source":
                raise ValueError(
                    f"LoadOrchestrator: SourceTransformer found at position {i} "
                    "(only position 0 is valid for source transformers)."
                )

        # F222: a source that declares the source_context kind it reads is checked against the
        # context now, both sources of a .set_source() choice included, before either runs.
        for t in self._transformers:
            check_kinds(t)
        for step in possible_leaves(source):
            kind = getattr(type(step), "source_kind", None)
            if kind is None:
                continue
            if ctx.source_ctx is None:
                raise ValueError(
                    f"{type(step).__name__} reads source_context of kind {kind!r}, and the load "
                    "context has no source_context; add one with that kind."
                )
            if ctx.source_ctx.kind != kind:
                raise ValueError(
                    f"{type(step).__name__} reads source_context of kind {kind!r}, and the load "
                    f"context's source_context.kind is {ctx.source_ctx.kind!r}; compose the source "
                    "step for this kind, or correct the kind."
                )

        # F156: an SCD step under a Data Vault style is refused here, before the source runs
        # staging notebooks or reads anything. A step inside .add_if() may never run, so it is
        # left to its own check at the start of _run.
        for t in self._transformers:
            for leaf in possible_leaves(t):
                _refuse_legacy_kind_attributes(leaf)
            kinds = getattr(type(t), "target_kinds", None)
            if kinds is not None:
                ctx.target_ctx.require_kind(type(t).__name__, kinds)

        _reset_reports(self._transformers)

        load_ctx = load_context_of(ctx)
        self._last_load_ctx = load_ctx

        for i, t in enumerate(self._transformers):
            inject_services(t, StepServices(
                spark=self._spark, adapter=self._adapter, logger=logger,
                metrics_collector=collector, stage_index=i,
            ))

        self._halted_at = None
        state: PipelineState = source.produce(load_ctx)
        self._last_state = state
        if state.halted:
            self._halted_at = 0

        for position, t in enumerate(self._transformers[1:], start=1):
            if kind_of(t) == "process":
                state = t(state, load_ctx)
            else:
                # Plain callable shim: (DataFrame, LoadContext) -> DataFrame
                if not callable(t):
                    raise TypeError(
                        f"LoadOrchestrator: transformer at position "
                        f"{position} is neither a "
                        f"ProcessTransformer nor a callable, got {type(t).__name__}."
                    )
                state = state.with_df(t(state.df, load_ctx))
            self._last_state = state
            if state.halted and self._halted_at is None:
                self._halted_at = position

        return state

    def _target_watermark(self, ctx: LoadContextManager, logger: OrchestratorLogger) -> str | None:
        """The watermark of an `hwm_context` load no step reported for (F252, F250).

        The target's latest `hwm_context.target_hwm_column`, which holds `hwm_column_name`'s
        values, over this load's own rows: those whose source system column holds
        `global_context.source_system`, as a target several source systems share keeps theirs
        apart (F252 review). Those rows are only ones a run of this load processed, so the value
        never passes a source row not yet loaded; Spark renders it as `StagingTransformer`
        renders a staged one (F250 review). A target without the source system column takes all
        its rows. The incoming `hwm_value`, held, when the column is `null`, the target or the
        column is missing, the load takes its source system from the rows
        (`source_system_from_source`, so its own rows cannot be told apart), no row holds a
        value, or the read fails: never another column's value, such as a load time, which fed
        back as `hwm_value` would skip older source rows (F138).

        Cost: one Spark action, a `max` over the target, and only on such a run.
        """
        from pyspark.sql import functions as F

        from spark_quick_start.orchestration.transformers._pipeline import latest_watermark

        hwm, scd = ctx.hwm_ctx, ctx.target_ctx
        # the caller checked hwm_ctx; parse() set the others
        assert hwm is not None and ctx.global_ctx is not None and scd is not None
        held = None if hwm.hwm_value is None else str(hwm.hwm_value)
        column = hwm.target_hwm_column
        target_path = ctx.global_ctx.target_table_path
        core = scd.core
        if column is None:
            why = "hwm_context.target_hwm_column is null"
        elif core.source_system_from_source:
            why = ("the load takes its source system from the rows (source_system_from_source), "
                   "so the target's rows of this load cannot be told apart")
        else:
            try:
                if target_path is None or not self._adapter.delta_table_exists(self._spark, target_path):
                    why = "the target table does not exist"
                else:
                    df = self._adapter.resolve_delta_table(self._spark, target_path).toDF()
                    found = self._columns(df, column)
                    systems = self._columns(df, core.source_system_column)
                    if len(found) != 1:
                        why = f"the target has {'no' if not found else 'more than one'} column {column!r}"
                    elif len(systems) > 1:
                        why = f"the target has more than one column {core.source_system_column!r}"
                    else:
                        if systems:
                            quoted = "`" + systems[0].replace("`", "``") + "`"
                            df = df.where(F.col(quoted) == F.lit(ctx.global_ctx.source_system))
                        latest = latest_watermark(df, found[0])
                        if latest is not None:
                            return latest
                        why = (f"no row of source system {ctx.global_ctx.source_system!r} "
                               f"holds a value in {column!r}")
            except Exception as exc:
                why = f"reading {column!r} on the target failed ({type(exc).__name__}: {exc})"
        logger.warning(
            f"No step reported a watermark for hwm_context.hwm_column_name "
            f"{hwm.hwm_column_name!r} and {why}: the watermark is held at hwm_value {held!r}."
        )
        return held

    @staticmethod
    def _columns(df: Any, name: str) -> list[str]:
        """*df*'s columns named *name*: the exact name, else every case-insensitive match."""
        return [c for c in df.columns if c == name] or [c for c in df.columns if c.lower() == name.lower()]

    def _drop_scratch(self, logger: OrchestratorLogger) -> None:
        """Drop the scratch table of every step that may write one, whatever the run's outcome.

        Called from ``run()``'s ``finally``, after ``_release_cached``. Stateless (F240): each
        ``ScratchTableProvider`` is asked, with its position, for the name it would use, a
        wrapper's inner steps at the wrapper's position, and that name is dropped. A step that
        never ran costs a drop of a name that may hold nothing, a no-op for ``drop_delta``; a step
        that wrote and then raised is dropped all the same. Two runs of one context at once share
        these names, so one run's drop can empty the other's (F129): unsupported.

        Spark cost: per scratch-capable step, one existence check and, when a table is there, the
        drop; no action on the data. Part of ``run()``'s swallow point, as ``_release_cached`` is:
        a drop that raises, a refusal by ``drop_delta`` or a name that cannot be derived, is logged
        as a warning, and the next is still tried. A ``DROP TABLE`` or delete that fails is
        swallowed inside ``drop_delta``, as before, and leaves the table without a word.
        """
        load_ctx = self._last_load_ctx
        self._last_load_ctx = None
        if load_ctx is None:
            return
        from spark_quick_start.orchestration.transformers.protocols import ScratchTableProvider
        from spark_quick_start.orchestration.transformers.steps import possible_leaves

        for index, step in enumerate(self._transformers):
            for inner in possible_leaves(step):
                if not isinstance(inner, ScratchTableProvider):
                    continue
                name = None
                try:
                    name = inner.scratch_table(load_ctx, index)
                    if name is not None:
                        self._adapter.drop_delta(self._spark, name)
                except Exception as exc:
                    # Logging a cleanup failure must not mask the run's outcome either.
                    with contextlib.suppress(Exception):
                        logger.warning(
                            f"LoadOrchestrator: could not drop the scratch table {name!r} of "
                            f"{type(inner).__name__}: {type(exc).__name__}: {exc}",
                            exc_info=True,
                        )

    def _release_cached(self, logger: OrchestratorLogger) -> None:
        """Unpersist every frame the last state saw declared in ``PipelineState.cached``.

        Called from ``run()``'s ``finally`` on every outcome. Spark cost: one asynchronous
        ``unpersist()`` per cached frame, no action.

        Reached only from ``run()``'s ``finally``, so it is part of ``run()``'s swallow point
        (errors-and-logging), not a second one: an ``unpersist`` that raises is logged as a
        warning and the next frame is still released, because freeing memory must never replace
        the run's real result or error.
        """
        state = self._last_state
        self._last_state = None
        if state is None:
            return
        for frame in state.cached:
            try:
                frame.unpersist()
            except Exception as exc:
                # Logging a release failure must not mask the run's outcome either.
                with contextlib.suppress(Exception):
                    logger.warning(
                        f"LoadOrchestrator: could not release a cached frame: "
                        f"{type(exc).__name__}: {exc}",
                        exc_info=True,
                    )

    @staticmethod
    def _resolve_adapter(platform: str) -> PlatformAdapter:
        """Resolve a PlatformAdapter from a platform string via lazy import.

        Args:
            platform: One of "fabric", "databricks", "local".

        Returns:
            Instantiated PlatformAdapter for the given platform.

        Raises:
            ValueError: If the platform string is not recognised, or if its adapter
                module is absent from this copy of the library.
        """
        dotted = _PLATFORM_MAP.get(platform.lower())
        if dotted is None:
            raise ValueError(
                f"LoadOrchestrator: unknown platform {platform!r}. "
                f"Valid values: {sorted(_PLATFORM_MAP.keys())}"
            )
        module_path, class_name = dotted.rsplit(".", 1)
        try:
            mod = importlib.import_module(module_path)
        except ModuleNotFoundError as exc:
            # `adapters/__init__.py` degrades gracefully when an adapter file has been
            # removed; this path did not, and it is the only one that matters for a
            # source copy missing an adapter file. A context asking for that platform
            # here produced a bare "No module named
            # spark_quick_start.adapters.databricks_adapter" — true, and silent about
            # the cause that explains it. This is the exact scenario
            # dual-shipping.md is written for (F5).
            #
            # Re-raised as ValueError rather than a new exception type: the unknown-
            # platform case above already raises ValueError for the same class of
            # problem — this context names a platform this copy cannot serve — and a
            # caller that handles one should not have to learn a second.
            raise ValueError(
                f"LoadOrchestrator: no adapter module for platform {platform!r} "
                f"({module_path}). The adapter file is missing "
                "from this copy of the library, which happens when a source copy of "
                "src/ was made with that file removed. Restore the file, or check the "
                "load context's platform against the copy you deployed. Valid values "
                "for a complete copy: "
                f"{sorted(_PLATFORM_MAP.keys())}"
            ) from exc
        return getattr(mod, class_name)()


__all__ = ["LoadOrchestrator"]
