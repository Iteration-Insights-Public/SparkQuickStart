"""LoadOrchestrator.run() drops every scratch table its pipeline could have written when the run ends.

A Materialize step, a MaterializeFrame step and DQD under ``eager_materialize_source`` write a
scratch table, ``{staging_table_path}_{id}_{stage_index}_{name}``, and drop it only before their
next write. F240: ``run()``'s ``finally`` asks each such step, by its position, which scratch table
it would use and drops it, on success, on a step's error and on an early exit. Nothing records what
was written: a name that holds nothing is a no-op for ``drop_delta``, and a step that wrote and then
failed is dropped as well. A drop that raises is logged, never allowed to replace the run's outcome.

Real Materialize steps over ``MockPlatformAdapter`` and mock frames: what is under test is the
orchestrator's cleanup, not Spark.
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration import LoadOrchestrator
from spark_quick_start.orchestration.transformers.base import ProcessTransformer, SourceTransformer
from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
from spark_quick_start.orchestration.transformers.conditional_source import (
    ConditionalSourceTransformer,
)
from spark_quick_start.orchestration.transformers.dqd import DQDTransformer
from spark_quick_start.orchestration.transformers.materialize import (
    MaterializeFrameTransformer,
    MaterializeTransformer,
)
from spark_quick_start.orchestration.transformers.state import PipelineState

_ORCH = "spark_quick_start.orchestration.orchestrator"


def _frame():
    df = MagicMock()
    df.columns = ["id", "scdDeletedFlag"]
    df.rdd.getNumPartitions.return_value = 1
    return df


class _Source(SourceTransformer):
    def _produce(self, ctx):
        return PipelineState(df=_frame(), frames={"target": _frame()})


class _Halt(ProcessTransformer):
    def _run(self, state, ctx):
        return state.with_halted("nothing to do")


class _Boom(ProcessTransformer):
    def _run(self, state, ctx):
        raise RuntimeError("step failed")


class _FailingWrite(MockPlatformAdapter):
    def write_delta_overwrite(self, df, identifier, overwrite_schema=False):
        raise RuntimeError("write failed")


class _FailingDrop(MockPlatformAdapter):
    def drop_delta(self, spark, identifier):
        super().drop_delta(spark, identifier)
        raise ValueError(f"Refusing to drop {identifier!r}: it exists but is not a Delta table.")


def _run(*steps, adapter=None, strategy="delta", serverless=False, source=None, dqd_ctx=None):
    """Run the real pipeline over *steps*; return (result, adapter, logger)."""
    adapter = adapter or MockPlatformAdapter(delta_read_result=_frame())
    orch = LoadOrchestrator(load_context_json=json.dumps({}), spark=MagicMock(), adapter=adapter)
    orch._transformers = [source or _Source(), *steps]
    with patch(f"{_ORCH}.LoadContextManager") as ctx_mgr, \
         patch(f"{_ORCH}.OrchestratorLogger") as logger_cls, \
         patch("spark_quick_start.orchestration.load_pipeline.log_runtime"):
        ctx = MagicMock()
        ctx.runtime_ctx.correlation_id = "corr"
        ctx.runtime_ctx.capture_row_counts = False
        ctx.runtime_ctx.capture_partitions = False
        ctx.runtime_ctx.materialize_strategy = strategy
        ctx.runtime_ctx.serverless = serverless
        ctx.global_ctx.target_table_path = "/tmp/target"
        ctx.global_ctx.staging_table_path = "/stg/E"
        ctx.global_ctx.id = "ent_1"
        ctx.target_ctx.business_key_column = "id"
        ctx.target_ctx.deleted_flag_column = "scdDeletedFlag"
        ctx.target_ctx.source_system_from_source = False
        ctx.hwm_ctx = None
        ctx.dqd_ctx = dqd_ctx
        ctx_mgr.return_value = ctx
        logger = MagicMock()
        logger.finalize.return_value = ""
        logger_cls.from_logging_context.return_value = logger
        logger_cls.return_value = logger
        return orch.run(), adapter, logger


def test_a_scratch_table_is_dropped_again_when_a_successful_run_ends():
    result, adapter, _ = _run(MaterializeTransformer())
    assert result.status == "success"
    # The step's own drop before its write, then the run's at the end.
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_1_materialize"] * 2


def test_every_scratch_step_is_dropped_by_its_position():
    result, adapter, _ = _run(MaterializeTransformer(), MaterializeFrameTransformer())
    assert result.status == "success"
    assert adapter.drop_delta_calls == [
        "/stg/E_ent_1_1_materialize", "/stg/E_ent_1_2_materialize_target",
    ] * 2


def test_the_scratch_table_is_dropped_when_a_later_step_fails():
    result, adapter, _ = _run(MaterializeTransformer(), _Boom())
    assert result.status == "error"
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_1_materialize"] * 2


def test_a_step_that_failed_after_its_drop_is_still_cleaned():
    """The write raised, so the step returned no state; the name is derived, not recorded."""
    result, adapter, _ = _run(MaterializeTransformer(), adapter=_FailingWrite())
    assert result.status == "error"
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_1_materialize"] * 2


def test_a_step_skipped_by_a_halt_has_its_name_dropped_harmlessly():
    """The step never ran; its name may hold a previous run's copy, which goes too."""
    result, adapter, _ = _run(_Halt(), MaterializeTransformer())
    assert result.status == "success" and result.early_exit
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_2_materialize"]


def test_a_wrapped_step_is_dropped_by_the_wrappers_position():
    step = ConditionalTransformer(lambda ctx: False, MaterializeTransformer())
    result, adapter, _ = _run(_Halt(), step)
    assert result.status == "success"
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_2_materialize"]


def test_the_cache_strategy_writes_and_drops_nothing():
    result, adapter, _ = _run(MaterializeTransformer(), strategy="cache")
    assert result.status == "success"
    assert adapter.drop_delta_calls == []


def test_the_cache_strategy_on_serverless_is_dropped_as_the_round_trip_it_falls_back_to():
    result, adapter, _ = _run(MaterializeTransformer(), strategy="cache", serverless=True)
    assert result.status == "success"
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_1_materialize"] * 2


def test_a_failed_drop_is_logged_and_does_not_replace_the_outcome():
    adapter = _FailingDrop(delta_read_result=_frame())
    result, _, logger = _run(_Halt(), MaterializeTransformer(), adapter=adapter)
    assert result.status == "success"
    warnings = [str(c) for c in logger.warning.call_args_list]
    assert any("/stg/E_ent_1_2_materialize" in w for w in warnings)


def test_a_run_that_failed_before_its_pipeline_drops_nothing():
    orch = LoadOrchestrator(
        load_context_json="not json", spark=MagicMock(), adapter=MockPlatformAdapter(),
    )
    orch._transformers = [_Source(), MaterializeTransformer()]
    result = orch.run()
    assert result.status == "error"
    assert orch._adapter.drop_delta_calls == []


def test_a_dqd_source_not_selected_without_a_dqd_context_is_skipped_quietly():
    """The Data Vault factories' .set_source(DQD, staging) on a staging run: DQD has no
    definition, so it names no scratch table, and the run ends without a warning."""
    source = ConditionalSourceTransformer(lambda ctx: False, DQDTransformer(), _Source())
    result, adapter, logger = _run(MaterializeTransformer(), source=source)
    assert result.status == "success"
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_1_materialize"] * 2
    assert logger.warning.call_args_list == []


def test_an_eager_dqd_source_not_selected_has_its_name_dropped_harmlessly():
    source = ConditionalSourceTransformer(lambda ctx: False, DQDTransformer(), _Source())
    dqd = MagicMock(eager_materialize_source=True, source_identifier="t")
    result, adapter, _ = _run(source=source, dqd_ctx=dqd)
    assert result.status == "success"
    assert adapter.drop_delta_calls == ["/stg/E_ent_1_0_dqd"]

