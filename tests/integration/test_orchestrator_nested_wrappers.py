"""The orchestrator reaches every step a wrapper may run, at any depth, in one way (F247, F236).

`.add_if()` and `.set_source()` hold the real step. The metric harvest, the report reset and the
scratch drop each used to look one level inside, so a wrapper inside a wrapper hid its step: the
chosen source's counts and watermark (D1), a writer's counts and their reset (D2), a scratch
table (D3). A provider skipped by `.add_if()` on a later run still owned the watermark (D5).

Real wrappers and steps over `MockPlatformAdapter` and mock frames: what is under test is the
orchestrator's resolution, not Spark.
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration import LoadOrchestrator
from spark_quick_start.orchestration.models import HWMContext
from spark_quick_start.orchestration.transformers.base import (
    AlwaysRunTransformer,
    ProcessTransformer,
    SourceTransformer,
)
from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
from spark_quick_start.orchestration.transformers.conditional_source import (
    ConditionalSourceTransformer,
)
from spark_quick_start.orchestration.transformers.materialize import MaterializeTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState

_ORCH = "spark_quick_start.orchestration.orchestrator"


def _frame():
    df = MagicMock()
    df.columns = ["id", "scdDeletedFlag"]
    df.rdd.getNumPartitions.return_value = 1
    return df


class _Source(SourceTransformer):
    def _produce(self, ctx):
        return PipelineState(df=_frame(), frames={})


class _ReportingSource(_Source):
    """A SourceMetricsProvider and HWMProvider, as StagingTransformer and DQDTransformer are."""

    def __init__(self, count=5, after="2026-03-01 00:00:00"):
        self._count, self._after = count, after
        self.source_count = self.target_count = None
        self.hwm_before = self.hwm_after = self.hwm_column = None

    def _produce(self, ctx):
        self.source_count = self.target_count = self._count
        self.hwm_column, self.hwm_before, self.hwm_after = "ts", None, self._after
        return super()._produce(ctx)


class _ScratchSource(_Source):
    def scratch_table(self, ctx, stage_index):
        return f"/scratch/source_{stage_index}"


class _Writer(ProcessTransformer):
    """An SCDMetricsProvider: counts declared None, set when it runs (F117)."""

    def __init__(self, inserted=3, updated=1):
        self._counts = (inserted, updated)
        self.inserted = self.updated = None

    def _run(self, state, ctx):
        self.inserted, self.updated = self._counts
        return state


class _WatermarkStep(ProcessTransformer):
    """Reports for hwm_context's column whenever it runs."""

    def __init__(self):
        self.hwm_column = "ts"
        self.hwm_before = self.hwm_after = None

    def _run(self, state, ctx):
        self.hwm_before, self.hwm_after = "2026-01-01 00:00:00", "2026-02-01 00:00:00"
        return state


def _orchestrator(source, *steps, adapter=None):
    orch = LoadOrchestrator(load_context_json=json.dumps({}), spark=MagicMock(),
                            adapter=adapter or MockPlatformAdapter(delta_read_result=_frame()))
    orch._transformers = [source, *steps]
    return orch


def _run(orch, hwm_ctx=None, *, ok=True):
    with patch(f"{_ORCH}.LoadContextManager") as ctx_mgr, \
         patch(f"{_ORCH}.OrchestratorLogger") as logger_cls, \
         patch("spark_quick_start.orchestration.load_pipeline.log_runtime"):
        ctx = MagicMock()
        ctx.runtime_ctx.correlation_id = "corr"
        ctx.runtime_ctx.capture_row_counts = False
        ctx.runtime_ctx.capture_partitions = False
        ctx.runtime_ctx.materialize_strategy = "delta"
        ctx.runtime_ctx.serverless = False
        ctx.global_ctx.target_table_path = "/tmp/target"
        ctx.global_ctx.staging_table_path = "/stg/E"
        ctx.global_ctx.id = "ent_1"
        ctx.target_ctx.business_key_column = "id"
        ctx.target_ctx.deleted_flag_column = "scdDeletedFlag"
        ctx.target_ctx.source_system_from_source = False
        ctx.hwm_ctx = hwm_ctx
        ctx.dqd_ctx = None
        ctx.source_ctx = None
        ctx_mgr.return_value = ctx
        logger = MagicMock()
        logger.finalize.return_value = ""
        logger_cls.from_logging_context.return_value = logger
        logger_cls.return_value = logger
        result = orch.run()
    if ok:
        assert result.status == "success", result.error_details
    return result


# ── D1: a nested .set_source() reports its chosen source ──────────────────────────────────


def test_a_nested_set_source_reports_the_chosen_sources_counts_and_watermark():
    chosen = _ReportingSource(count=5)
    inner = ConditionalSourceTransformer(True, chosen, _Source())
    result = _run(_orchestrator(ConditionalSourceTransformer(True, inner, _Source())))
    assert result.metrics["source_count"] == 5
    assert result.metrics["hwm_value_after"] == "2026-03-01 00:00:00"


# ── D2: a writer inside nested .add_if() reports its counts ───────────────────────────────


def test_a_writer_inside_nested_add_if_reports_its_counts():
    writer = _Writer(inserted=3, updated=1)
    nested = ConditionalTransformer(True, ConditionalTransformer(True, writer))
    result = _run(_orchestrator(_Source(), nested))
    assert (result.metrics["inserted_count"], result.metrics["updated_count"]) == (3, 1)


def test_a_writer_inside_nested_add_if_skipped_on_a_second_run_reports_nothing():
    """The reset must reach the writer the harvest now reaches, or F234 comes back."""
    run_it = {"now": True}
    writer = _Writer(inserted=3, updated=1)
    nested = ConditionalTransformer(True, ConditionalTransformer(lambda ctx: run_it["now"], writer))
    orch = _orchestrator(_Source(), nested)
    assert _run(orch).metrics["inserted_count"] == 3
    run_it["now"] = False
    assert _run(orch).metrics["inserted_count"] == 0
    assert (writer.inserted, writer.updated) == (None, None)


# ── D3: a nested scratch step is dropped when the run ends ────────────────────────────────


def test_a_scratch_step_inside_nested_add_if_is_dropped():
    adapter = MockPlatformAdapter(delta_read_result=_frame())
    nested = ConditionalTransformer(True, ConditionalTransformer(True, MaterializeTransformer()))
    _run(_orchestrator(_Source(), nested, adapter=adapter))
    # The step's own drop before its write, then the run's at the end, at the wrapper's position.
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_1_materialize"] * 2


def test_a_scratch_source_inside_nested_set_source_is_dropped():
    adapter = MockPlatformAdapter(delta_read_result=_frame())
    inner = ConditionalSourceTransformer(True, _ScratchSource(), _Source())
    _run(_orchestrator(ConditionalSourceTransformer(False, _Source(), inner), adapter=adapter))
    assert adapter.drop_delta_calls == ["/scratch/source_0"], "an unselected source's name is dropped too"


# ── D5: a provider skipped on a later run does not own the watermark ──────────────────────


def test_a_step_skipped_on_a_second_run_does_not_own_the_watermark():
    run_it = {"now": True}
    hwm = HWMContext({"hwm_column_name": "ts", "hwm_value": "2025-12-01 00:00:00", "target_hwm_column": None})
    orch = _orchestrator(_Source(), ConditionalTransformer(lambda ctx: run_it["now"], _WatermarkStep()))
    assert _run(orch, hwm).metrics["hwm_value_after"] == "2026-02-01 00:00:00"
    run_it["now"] = False
    assert _run(orch, hwm).metrics["hwm_value_after"] == "2025-12-01 00:00:00", (
        "the skipped step owned the watermark with nothing to report; the context's is held")


# ── F236: the reset of a source, both sides of .set_source() and a plain writer ───────────


def test_a_second_run_resets_both_sources_and_a_plain_writer():
    """Characterization (F236): one level deep, so it passed before F247 too."""
    first, second = _ReportingSource(count=5), _ReportingSource(count=7)
    choose_first = {"now": True}
    writer = _Writer(inserted=3, updated=1)
    orch = _orchestrator(ConditionalSourceTransformer(lambda ctx: choose_first["now"], first, second), writer)
    result = _run(orch)
    assert (result.metrics["source_count"], result.metrics["inserted_count"]) == (5, 3)

    from spark_quick_start.orchestration.orchestrator import _reset_reports

    _reset_reports(orch._transformers)
    for step in (first, second):
        assert (step.source_count, step.target_count, step.hwm_before, step.hwm_after) == (None,) * 4
    assert (writer.inserted, writer.updated) == (None, None)
    choose_first["now"] = False
    assert _run(orch).metrics["source_count"] == 7


# ── composition refused when the run starts ───────────────────────────────────────────────


def _error(orch):
    result = _run(orch, ok=False)
    assert result.status == "error"
    return result.error_details["error_message"]


def test_a_wrapper_that_holds_itself_is_refused_when_the_run_starts():
    wrapper = ConditionalTransformer(True, _Writer())
    wrapper._transformer = wrapper
    assert "holds itself" in _error(_orchestrator(_Source(), wrapper))


def test_a_plain_function_in_add_if_is_refused_when_the_run_starts():
    """Breaking, recorded: `.add_if()` used to call a plain `(state, ctx)` function."""
    message = _error(_orchestrator(_Source(), ConditionalTransformer(True, lambda state, ctx: state)))
    assert "ConditionalTransformer is a process step and holds function" in message


# ── F257: a step a halt short-circuited does not own the watermark ────────────────────────


class _MaybeHalt(ProcessTransformer):
    def __init__(self, flag):
        self._flag = flag

    def _run(self, state, ctx):
        return state.with_halted("nothing to load") if self._flag["halt"] else state


class _AlwaysWatermark(AlwaysRunTransformer):
    """Reports for hwm_context's column, and runs on a halted pipeline too."""

    def __init__(self):
        self.hwm_column = "ts"
        self.hwm_before = self.hwm_after = None

    def _run(self, state, ctx):
        self.hwm_before, self.hwm_after = "2026-01-01 00:00:00", "2026-02-01 00:00:00"
        return state


_HWM = {"hwm_column_name": "ts", "hwm_value": "2025-12-01 00:00:00", "target_hwm_column": None}


def test_a_plain_step_a_halt_skipped_does_not_own_the_watermark():
    """It was called, short-circuited by its template, and kept last run's hwm_column."""
    flag = {"halt": False}
    orch = _orchestrator(_Source(), _MaybeHalt(flag), _WatermarkStep())
    assert _run(orch, HWMContext(_HWM)).metrics["hwm_value_after"] == "2026-02-01 00:00:00"
    flag["halt"] = True
    result = _run(orch, HWMContext(_HWM))
    assert result.early_exit
    assert result.metrics["hwm_value_after"] == "2025-12-01 00:00:00", (
        "the skipped step owned the watermark with nothing to report; the context's is held")


def test_an_always_run_step_after_a_halt_still_owns_the_watermark():
    """It ran: it owns the watermark, and the halt holds it at its hwm_before (F232)."""
    result = _run(_orchestrator(_Source(), _MaybeHalt({"halt": True}), _AlwaysWatermark()), HWMContext(_HWM))
    assert result.early_exit
    assert result.metrics["hwm_value_after"] == "2026-01-01 00:00:00"
    assert result.metrics["hwm_column"] == "ts"


def test_a_plain_callable_after_a_halt_still_runs_and_may_own_the_watermark():
    """The shim calls a plain callable whatever the halt, so it ran (F257 review)."""

    class _CallableWatermark:
        def __init__(self):
            self.hwm_column = "ts"
            self.hwm_before = self.hwm_after = None

        def __call__(self, df, ctx):
            self.hwm_before, self.hwm_after = "2026-01-05 00:00:00", "2026-02-05 00:00:00"
            return df

    step = _CallableWatermark()
    result = _run(_orchestrator(_Source(), _MaybeHalt({"halt": True}), step), HWMContext(_HWM))
    assert result.early_exit and step.hwm_after is not None
    assert result.metrics["hwm_value_after"] == "2026-01-05 00:00:00", "it owns; the halt holds its hwm_before"
