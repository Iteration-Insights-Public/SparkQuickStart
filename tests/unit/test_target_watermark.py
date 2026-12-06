"""LoadOrchestrator._target_watermark (F252): an hwm_context load no step reported for.

The target's latest `target_hwm_column`, or `hwm_value` held, with a warning naming why.
The adapter is mocked; the target is a DataFrame.
"""
from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock

import pytest

from spark_quick_start.orchestration.context_migration import migrate_scd_context
from spark_quick_start.orchestration.models import HWMContext, TargetContext
from spark_quick_start.orchestration.orchestrator import LoadOrchestrator


def _orchestrator(spark, target=None, exists=True, fails=False):
    orch = LoadOrchestrator.__new__(LoadOrchestrator)
    orch._spark = spark
    orch._adapter = MagicMock()
    orch._adapter.delta_table_exists.return_value = exists
    if fails:
        orch._adapter.resolve_delta_table.side_effect = RuntimeError("boom")
    else:
        orch._adapter.resolve_delta_table.return_value.toDF.return_value = target
    return orch


def _ctx(*, from_source=False, **hwm):
    ctx = MagicMock()
    ctx.global_ctx.target_table_path = "/t"
    ctx.global_ctx.source_system = "CRM"
    ctx.hwm_ctx = HWMContext({"hwm_column_name": "modified_at", "hwm_value": "held", **hwm})
    ctx.target_ctx = TargetContext(migrate_scd_context({"scd_type": "scd2", "business_key_column": "Id",
                              "source_system_from_source": from_source}))
    return ctx


def _target(spark, ddl="modified_at timestamp, name string"):
    return spark.createDataFrame([(datetime(2026, 1, 1, 3), "B"), (datetime(2026, 1, 1, 1), "A")], ddl)


def _shared(spark):
    """A target two source systems load; ERP's rows are ahead of CRM's."""
    return spark.createDataFrame([
        (datetime(2026, 1, 1, 3), "CRM"), (datetime(2026, 1, 1, 1), "CRM"), (datetime(2026, 6, 1), "ERP"),
    ], "modified_at timestamp, scdSourceSystem string")


def test_a_shared_target_gives_this_source_systems_latest_value_only(spark):
    """F252 review: ERP's progress fed back to CRM would skip CRM's older rows."""
    assert _orchestrator(spark, _shared(spark))._target_watermark(_ctx(), MagicMock()) == "2026-01-01 03:00:00"


def test_a_target_with_no_row_of_this_source_system_holds(spark):
    target = _shared(spark).where("scdSourceSystem = 'ERP'")
    logger = MagicMock()
    assert _orchestrator(spark, target)._target_watermark(_ctx(), logger) == "held"
    assert "no row of source system 'CRM'" in logger.warning.call_args.args[0]


def test_a_source_system_taken_from_the_rows_holds_without_reading(spark):
    orch = _orchestrator(spark, _shared(spark))
    logger = MagicMock()
    assert orch._target_watermark(_ctx(from_source=True), logger) == "held"
    assert "source_system_from_source" in logger.warning.call_args.args[0]
    orch._adapter.resolve_delta_table.assert_not_called()


def test_the_targets_latest_value_of_the_column(spark):
    logger = MagicMock()
    assert _orchestrator(spark, _target(spark))._target_watermark(_ctx(), logger) == "2026-01-01 03:00:00"
    logger.warning.assert_not_called()


def test_the_column_is_matched_regardless_of_case(spark):
    ctx = _ctx(target_hwm_column="NAME")
    assert _orchestrator(spark, _target(spark))._target_watermark(ctx, MagicMock()) == "B"


@pytest.mark.parametrize(("hwm", "orch_kw", "why"), [
    ({"target_hwm_column": None}, {}, "target_hwm_column is null"),
    ({}, {"exists": False}, "does not exist"),
    ({"target_hwm_column": "absent"}, {}, "no column 'absent'"),
    ({}, {"fails": True}, "failed (RuntimeError: boom)"),
])
def test_otherwise_hwm_value_is_held_and_the_reason_logged(spark, hwm, orch_kw, why):
    logger = MagicMock()
    assert _orchestrator(spark, _target(spark), **orch_kw)._target_watermark(_ctx(**hwm), logger) == "held"
    message = logger.warning.call_args.args[0]
    assert why in message and "held at hwm_value 'held'" in message


def test_an_empty_target_holds(spark):
    empty = spark.createDataFrame([], "modified_at timestamp")
    logger = MagicMock()
    assert _orchestrator(spark, empty)._target_watermark(_ctx(), logger) == "held"
    assert "holds a value" in logger.warning.call_args.args[0]


def test_two_columns_differing_only_by_case_hold(spark):
    target = spark.createDataFrame([(1, 2)], "Modified_At int, modified_AT int")
    logger = MagicMock()
    assert _orchestrator(spark, target)._target_watermark(_ctx(), logger) == "held"
    assert "more than one column" in logger.warning.call_args.args[0]


def test_a_first_run_holds_none(spark):
    ctx = _ctx()
    ctx.hwm_ctx = HWMContext({"hwm_column_name": "modified_at"})
    assert _orchestrator(spark, exists=False)._target_watermark(ctx, MagicMock()) is None
