"""Tests for ConditionalSourceTransformer service forwarding."""
from __future__ import annotations

from unittest.mock import MagicMock

from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration.metrics import StageMetricsCollector
from spark_quick_start.orchestration.models import (
    GlobalContext,
    LoggingContext,
    RuntimeContext,
    StagingContext,
    TargetContext,
)
from spark_quick_start.orchestration.transformers.base import LoadContext, SourceTransformer
from spark_quick_start.orchestration.transformers.conditional_source import (
    ConditionalSourceTransformer,
)
from spark_quick_start.orchestration.transformers.steps import StepServices, inject_services


def _ctx() -> LoadContext:
    return LoadContext(
        global_ctx=GlobalContext({
            "id": "ent_1",
            "entity_name": "Customer", "source_system": "SYS",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
        }),
        staging_ctx=StagingContext({}),
        target_ctx=TargetContext({'kind': 'scd2', 'business_key_column': 'id', 'properties': {}}),
        runtime_ctx=RuntimeContext({"correlation_id": "c", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


def _source() -> SourceTransformer:
    source = MagicMock(spec=SourceTransformer)
    source._spark = None
    source._adapter = None
    source._logger = None
    return source


def test_inject_services_reaches_both_sources_before_either_is_chosen():
    """F247: the wrapper no longer forwards at selection; the one injector gives both sources
    their services, at the wrapper's position, before the run."""
    true_source, false_source = _source(), _source()
    spark, adapter, logger, collector = MagicMock(), MockPlatformAdapter(), MagicMock(), StageMetricsCollector()
    cst = ConditionalSourceTransformer(predicate=True, source_if_true=true_source, source_if_false=false_source)
    inject_services(cst, StepServices(spark=spark, adapter=adapter, logger=logger,
                                      metrics_collector=collector, stage_index=0))
    for source in (true_source, false_source):
        assert (source._spark, source._adapter, source._logger, source._metrics_collector) == (
            spark, adapter, logger, collector)


# ── Regression: the selected source's own lifecycle hooks must fire ───────────

class _HookedSource(SourceTransformer):
    """A source that contributes extra metrics from its own after_run override."""

    def __init__(self, inserted: int) -> None:
        self.inserted = inserted

    def _produce(self, ctx: LoadContext):
        from spark_quick_start.orchestration.transformers.state import PipelineState

        df = MagicMock()
        # _validate_source_columns needs the required SCD columns present
        df.columns = ["id", "scdDeletedFlag", "payload"]
        return PipelineState(df=df)

    def after_run(self, ctx: LoadContext, df=None, *, extra_metrics=None) -> None:
        super().after_run(ctx, df=df, extra_metrics={"inserted": self.inserted})


def _wire(transformer, collector):
    inject_services(transformer, StepServices(spark=None, adapter=None, logger=None,
                                              metrics_collector=collector, stage_index=0))
    return transformer


def test_selected_source_after_run_override_contributes_extra_metrics():
    """produce() must delegate the whole lifecycle to the selected source.

    Regression: the wrapper used to call source._produce() directly, so the
    selected source's before_run/after_run never fired — its StageMetrics entry
    was recorded under the wrapper instead, losing any extra metrics the source
    attaches and any hook override it defines.
    """
    bare_collector = StageMetricsCollector()
    bare = _wire(_HookedSource(inserted=42), bare_collector)
    bare.produce(_ctx())

    wrapped_collector = StageMetricsCollector()
    wrapped = _wire(
        ConditionalSourceTransformer(True, _HookedSource(inserted=42), _source()),
        wrapped_collector,
    )
    wrapped.produce(_ctx())

    assert len(wrapped_collector.stages) == 1, "exactly one entry, not two"
    got = wrapped_collector.stages[0]
    assert got.stage == bare_collector.stages[0].stage == "_HookedSource"
    assert got.inserted == 42


def test_validation_error_names_the_real_source_not_the_wrapper():
    """A missing required SCD column must point at the transformer that produced
    the DataFrame, not at ConditionalSourceTransformer."""
    import pytest

    from spark_quick_start.orchestration.transformers.state import PipelineState

    class _BadSource(SourceTransformer):
        def _produce(self, ctx: LoadContext):
            df = MagicMock()
            df.columns = ["name"]  # missing the business key; the deleted flag is optional (F127)
            return PipelineState(df=df)

    cst = _wire(ConditionalSourceTransformer(True, _BadSource(), _source()), None)

    with pytest.raises(ValueError) as exc_info:
        cst.produce(_ctx())
    assert "_BadSource.produce()" in str(exc_info.value)
    assert "'id'" in str(exc_info.value)


def test_the_choice_is_recorded_for_the_orchestrator_scan():
    """active_step() is how the orchestrator finds the chosen source's watermark and counts;
    selected_source and sources are its deprecated names for one release (F247)."""
    import pytest

    true_source = _HookedSource(inserted=1)
    cst = _wire(ConditionalSourceTransformer(True, true_source, _source()), StageMetricsCollector())

    cst.produce(_ctx())

    assert cst.active_step() is true_source
    with pytest.warns(FutureWarning, match="selected_source is deprecated"):
        assert cst.selected_source is true_source
    with pytest.warns(FutureWarning, match="sources is deprecated"):
        assert cst.sources == cst.possible_steps()


# ============================================================================
# _ctx_manager propagation and predicate validation
# ============================================================================

def test_a_wrapper_forwards_no_ctx_manager():
    """F247 removed the `_ctx_manager` injection: a source declaring it is left alone, and the
    wrapper has no such attribute to forward."""
    from spark_quick_start.orchestration.transformers.conditional_source import (
        ConditionalSourceTransformer,
    )

    class _NeedsCtxManager(SourceTransformer):
        _ctx_manager = None

        def _produce(self, ctx):
            raise AssertionError("not reached — _select_source is what we exercise")

    inner = _NeedsCtxManager()
    wrapper = ConditionalSourceTransformer(True, inner, MagicMock(spec=SourceTransformer))
    assert not hasattr(wrapper, "_ctx_manager")
    assert wrapper._select_source(MagicMock()) is inner
    assert inner._ctx_manager is None


def test_non_callable_predicate_is_rejected_at_construction():
    """A bad predicate fails where it is written, not mid-run."""
    import pytest

    from spark_quick_start.orchestration.transformers.conditional_source import (
        ConditionalSourceTransformer,
    )

    with pytest.raises(TypeError, match="predicate must be bool or"):
        ConditionalSourceTransformer(
            "not-a-predicate", MagicMock(spec=SourceTransformer), MagicMock(spec=SourceTransformer)
        )


def test_predicate_that_raises_is_wrapped_with_the_source_names():
    """A raising predicate reports which selection failed, not a bare traceback."""
    import pytest

    from spark_quick_start.orchestration.transformers.conditional_source import (
        ConditionalSourceTransformer,
    )

    def _boom(ctx):
        raise KeyError("staging_ctx")

    wrapper = ConditionalSourceTransformer(
        _boom, MagicMock(spec=SourceTransformer), MagicMock(spec=SourceTransformer)
    )

    with pytest.raises(RuntimeError, match="predicate raised while selecting source"):
        wrapper._select_source(MagicMock())
