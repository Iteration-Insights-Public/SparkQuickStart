"""F252 end to end: under `hwm_context`, a source that reports no watermark, on local Delta.

The watermark is always `hwm_column_name`'s, never a load time: the latest
`hwm_context.target_hwm_column` on the target when it has that column, else the context's own
`hwm_value`, held. A writer's load time (`scdEffectiveFrom`, `LoadTS`) fed back as `hwm_value`
for a source column would skip older source rows (F138). Requires a working Delta install.
"""
from __future__ import annotations

import json
from datetime import datetime

import pytest

from spark_quick_start.adapters.local_adapter import LocalAdapter
from spark_quick_start.orchestration import LoadOrchestrator, PipelineState
from spark_quick_start.orchestration.context_migration import migrate_scd_context
from spark_quick_start.orchestration.transformers import (
    DVHubTargetTransformer,
    DVHubWriterTransformer,
    DVSatelliteChangeDetectorTransformer,
    DVSatelliteIncrementalTargetTransformer,
    DVSatelliteWriterTransformer,
    NativeSCDMergeTransformer,
    SCDChangeDetectorTransformer,
    SCDTargetTableTransformer,
    SourceTransformer,
    StagedKeyGuardTransformer,
)


@pytest.fixture(autouse=True)
def _require_working_delta(spark, tmp_path_factory):
    """Skip unless this session can round-trip a Delta table; see test_dqd_load."""
    pytest.importorskip("delta", reason="delta-spark not installed")
    probe = str(tmp_path_factory.mktemp("delta_probe") / "t")
    try:
        spark.range(1).write.format("delta").mode("overwrite").save(probe)
    except Exception as exc:  # pragma: no cover — environment-dependent
        pytest.skip(f"Delta not usable in this Spark session: {type(exc).__name__}")


_T = [datetime(2026, 1, 1, h) for h in range(24)]
_SCHEMA = "HashKey string, modified_at timestamp, name string"
_HELD = "2025-06-01 00:00:00"


class _Batch(SourceTransformer):
    """A source of the user's own that is no HWMProvider: it reports no watermark."""

    source_kind = "test"
    batch = None

    def _produce(self, ctx):
        return PipelineState(df=type(self).batch)


class _OtherColumnSource(_Batch):
    """A source of the user's own that reports a watermark, but for another column."""

    def __init__(self):
        self.hwm_before = self.hwm_after = self.hwm_column = None

    def _produce(self, ctx):
        self.hwm_column, self.hwm_before, self.hwm_after = "MODIFIED_AT", None, "2099-01-01 00:00:00"
        return super()._produce(ctx)


def _steps(style):
    if style == "scd2":
        return [SCDTargetTableTransformer(), SCDChangeDetectorTransformer(), NativeSCDMergeTransformer()]
    if style == "dv_satellite":
        return [StagedKeyGuardTransformer(), DVSatelliteIncrementalTargetTransformer(),
                DVSatelliteChangeDetectorTransformer(), DVSatelliteWriterTransformer()]
    return [StagedKeyGuardTransformer(), DVHubTargetTransformer(), DVHubWriterTransformer()]


def _load(spark, root, style, rows, load_timestamp, hwm, source=None):
    _Batch.batch = spark.createDataFrame(rows, _SCHEMA)
    context = json.dumps({
        "global_context": {"id": "ent_1", "entity_name": "Customer", "source_system": "CRM",
                           "target_table_path": f"{root}/target", "staging_table_path": f"{root}/unused",
                           "load_timestamp": load_timestamp},
        "target_context": migrate_scd_context({"scd_type": style, "business_key_column": "HashKey"}),
        "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a"},
        "logging_context": {"logging_level": "INFO", "log_file_name": "l", "log_file_dir": f"{root}/logs"},
        "hwm_context": {"hwm_column_name": "modified_at", "hwm_value": _HELD, **hwm},
        "source_context": {"kind": "test"},
    })
    orchestrator = LoadOrchestrator(context, spark, adapter=LocalAdapter()).add(source or _Batch())
    for step in _steps(style):
        orchestrator.add(step)
    result = orchestrator.run()
    assert result.status == "success", result.error_details
    return result


def _two_loads(spark, root, style, **hwm):
    _load(spark, root, style, [("a", _T[1], "A"), ("b", _T[3], "B")], "2026-11-13T10:00:00Z", hwm)
    return _load(spark, root, style, [("a", _T[2], "A2")], "2026-11-13T11:00:00Z", hwm)


@pytest.mark.parametrize("style", ["scd2", "dv_satellite"])
def test_the_watermark_is_the_targets_latest_hwm_column_not_a_load_time(spark, tmp_path, style):
    """F252: the writer's load time used to be reported as `modified_at`'s watermark."""
    result = _two_loads(spark, tmp_path, style)
    assert result.metrics["hwm_value_after"] == str(_T[3])
    assert result.metrics["hwm_column"] == "modified_at"


def test_a_named_target_column_is_the_one_read(spark, tmp_path):
    """`target_hwm_column` names the target's column holding `hwm_column_name`'s values."""
    result = _two_loads(spark, tmp_path, "scd2", target_hwm_column="name")
    assert result.metrics["hwm_value_after"] == "B", "the target's latest `name`, the column named"


@pytest.mark.parametrize(("style", "hwm"), [
    ("scd2", {"target_hwm_column": None}),
    ("dv_hub", {"target_hwm_column": None}),
    ("scd2", {"target_hwm_column": "not_on_the_target"}),
])
def test_without_the_column_on_the_target_the_context_watermark_is_held(spark, tmp_path, style, hwm,
                                                                        monkeypatch):
    from spark_quick_start.logger import OrchestratorLogger

    warned = []
    original = OrchestratorLogger.warning
    monkeypatch.setattr(OrchestratorLogger, "warning",
                        lambda self, msg, **kw: (warned.append(msg), original(self, msg, **kw))[1])
    result = _two_loads(spark, tmp_path, style, **hwm)
    assert result.metrics["hwm_value_before"] == result.metrics["hwm_value_after"] == _HELD
    assert result.metrics["hwm_column"] == "modified_at"
    assert any(f"held at hwm_value '{_HELD}'" in m for m in warned), warned


def test_a_provider_reporting_another_column_is_not_the_watermark(spark, tmp_path):
    """F252: under hwm_context only `hwm_column_name`, as spelled, owns the watermark.

    `MODIFIED_AT` is not `modified_at`: a step reporting it used to supply the watermark when
    no step reported for `hwm_column_name`; now the target's latest `modified_at` does.
    """
    _load(spark, tmp_path, "scd2", [("a", _T[1], "A"), ("b", _T[3], "B")], "2026-11-13T10:00:00Z", {})
    result = _load(spark, tmp_path, "scd2", [("a", _T[2], "A2")], "2026-11-13T11:00:00Z", {},
                   source=_OtherColumnSource())
    assert result.metrics["hwm_value_after"] == str(_T[3])
    assert result.metrics["hwm_column"] == "modified_at"
