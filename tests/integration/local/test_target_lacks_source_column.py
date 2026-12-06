"""A load whose source gained a column the existing SCD target lacks, end to end on local Delta.

F242: the change detector used to hash the new column while the merge's insert-all dropped it,
so every key took a new version whose stored ``scdHash`` described a value the table did not
hold, and no later run could repair it. The load now fails before anything is written, naming the
column and the way on; once the column is added to the target, the same load versions every key
and writes the values. Skipped unless this session can round-trip a Delta table.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from spark_quick_start.adapters.local_adapter import LocalAdapter

_VIEW = "target_lacks_column_view"


@pytest.fixture(autouse=True)
def _require_working_delta(spark, tmp_path_factory):
    pytest.importorskip("delta", reason="delta-spark not installed")
    probe = str(tmp_path_factory.mktemp("delta_probe") / "t")
    try:
        spark.range(1).write.format("delta").mode("overwrite").save(probe)
    except Exception as exc:  # pragma: no cover — environment-dependent
        pytest.skip(f"Delta not usable in this Spark session: {type(exc).__name__}")


def _context(root: Path, columns: list[str]) -> str:
    return json.dumps({
        "global_context": {"id": "cust_1", "entity_name": "Customer", "source_system": "CRM",
                           "target_table_path": f"{root}/silver/customer",
                           "staging_table_path": f"{root}/staging"},
        "target_context": {'kind': 'scd2', 'business_key_column': 'id', 'properties': {}},
        "runtime_context": {"correlation_id": "c1", "pipeline_name": "p", "application_name": "a"},
        "logging_context": {"logging_level": "INFO", "log_file_name": "n", "log_file_dir": f"{root}/logs"},
        "dqd_context": {"source_kind": "view", "source_identifier": _VIEW,
                        "selection": [{"name": c} for c in columns]},
    })


def _run(spark, root: Path, columns: list[str]):
    from spark_quick_start.orchestration import (
        CandidateGuardTransformer,
        DQDTransformer,
        LoadOrchestrator,
        NativeSCDMergeTransformer,
        SCDChangeDetectorTransformer,
        SCDTargetTableTransformer,
    )

    spark.createDataFrame([(1, "a", True), (2, "b", True)], "id int, val string, test boolean") \
        .createOrReplaceTempView(_VIEW)
    try:
        return (
            LoadOrchestrator(_context(root, columns), spark, adapter=LocalAdapter())
            .add(DQDTransformer())
            .add(SCDTargetTableTransformer())
            .add(SCDChangeDetectorTransformer())
            .add(CandidateGuardTransformer())
            .add(NativeSCDMergeTransformer())
            .run()
        )
    finally:
        spark.catalog.dropTempView(_VIEW)


def _version(spark, target: str) -> int:
    from delta.tables import DeltaTable

    return DeltaTable.forPath(spark, target).history(1).collect()[0]["version"]


def test_a_column_the_target_lacks_fails_the_load_and_writes_nothing(spark, tmp_path: Path):
    target = f"{tmp_path}/silver/customer"
    assert _run(spark, tmp_path, ["id", "val"]).status == "success"
    before = _version(spark, target)

    result = _run(spark, tmp_path, ["id", "val", "test"])

    assert result.status == "error"
    assert "['test']" in result.error_details["error_message"]
    assert "ADD COLUMNS" in result.error_details["error_message"]
    assert _version(spark, target) == before, "nothing may be written"
    assert "test" not in spark.read.format("delta").load(target).columns


def test_once_the_target_has_the_column_every_key_is_versioned_with_its_value(spark, tmp_path: Path):
    target = f"{tmp_path}/silver/customer"
    assert _run(spark, tmp_path, ["id", "val"]).status == "success"
    spark.sql(f"ALTER TABLE delta.`{target}` ADD COLUMNS (test BOOLEAN)")

    result = _run(spark, tmp_path, ["id", "val", "test"])

    assert result.status == "success", result.error_details
    current = spark.read.format("delta").load(target).filter("scdCurrentFlag = 'Y'")
    assert sorted((r.id, r.test, r.scdVersion) for r in current.collect()) == [(1, True, 2), (2, True, 2)]
