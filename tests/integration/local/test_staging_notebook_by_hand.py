"""One staging notebook, run by a pipeline and by hand from the load-entity JSON (F254).

The notebook's code is the same both ways: `main` takes the orchestrator's payload or the
load-entity JSON as stored. `phase.call` runs the business function on the phase and writes
nothing. Requires a working Delta install, like the other tests in this directory.
"""
from __future__ import annotations

import json
import os

import pytest

from spark_quick_start.adapters.local_adapter import LocalAdapter
from spark_quick_start.orchestration import default_pipeline, staging_phase
from spark_quick_start.orchestration.staging_pipeline import create_staging_main_function

_NB = "NB_Stage_Customer"


@pytest.fixture(autouse=True)
def _require_working_delta(spark, tmp_path_factory):
    """Skip unless this session can round-trip a Delta table; see test_materialize_scratch_integration."""
    pytest.importorskip("delta", reason="delta-spark not installed")
    probe = str(tmp_path_factory.mktemp("delta_probe") / "t")
    try:
        spark.range(1).write.format("delta").mode("overwrite").save(probe)
    except Exception as exc:  # pragma: no cover — environment-dependent
        pytest.skip(f"Delta not usable in this Spark session: {type(exc).__name__}")


def _load_entity() -> str:
    """The load-entity JSON as a pipeline stores it, placeholders and all."""
    fields = [("customer_id", "integer"), ("name", "string"), ("region", "string")]
    return json.dumps({
        "global_context": {
            "id": "ent_1", "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "{DataStorageLakehouse}/silver/customer",
            "staging_table_path": "{DataStorageLakehouse}/staging/customer",
            "staging_table_schema": {"type": "struct", "fields": [
                {"name": n, "type": t, "nullable": True, "metadata": {}} for n, t in fields]},
        },
        "staging_context": {"stages": [{"nb_name": "NB_Other"},
                                       {"nb_name": _NB, "staging_context": {"region": "EU"}}]},
        "target_context": {'kind': 'scd2', 'business_key_column': 'customer_id', 'properties': {}},
        "runtime_context": {"correlation_id": "f254", "pipeline_name": "customer", "application_name": "crm"},
        "logging_context": {"logging_level": "INFO", "log_file_name": "customer",
                            "log_file_dir": "{DataEngineeringLakehouse}/logs"},
    })


def _stage(spark):
    def stage(storage_path, staging_context, global_context, notebook_name):
        rows = [(1, "Ada", "EU"), (2, "Grace", "US")]
        return spark.createDataFrame(rows, "customer_id int, name string, region string") \
            .where(f"region = '{staging_context['region']}'")
    return stage


def _other(spark):
    def stage(storage_path, staging_context, global_context, notebook_name):
        return spark.createDataFrame([(3, "Linus", "EU")], "customer_id int, name string, region string")
    return stage


def test_by_hand_main_takes_the_load_entity_as_stored(spark, tmp_path):
    main = create_staging_main_function(_stage(spark), adapter=LocalAdapter(current_notebook_name=_NB))
    result = main(_load_entity(), data_storage_path=str(tmp_path), data_eng_path=str(tmp_path))

    assert result.status == "success", result.error_details
    assert result.metrics["source_count"] == 1
    written = spark.read.format("delta").load(f"{tmp_path}/staging/customer__{_NB}")
    assert [(r.customer_id, r.NotebookName) for r in written.collect()] == [(1, _NB)]


def test_a_debug_call_writes_nothing(spark, tmp_path):
    phase = staging_phase(_load_entity(), adapter=LocalAdapter(current_notebook_name=_NB),
                          data_storage_path=str(tmp_path), data_eng_path=str(tmp_path))
    frame = phase.call(_stage(spark))

    assert [r.name for r in frame.collect()] == ["Ada"]
    assert not os.path.exists(f"{tmp_path}/staging"), "a debug call must create no table"


def test_the_same_notebook_runs_from_the_pipeline(spark, tmp_path):
    def notebook(main):
        return lambda args: main(args["stage_context_str"]).to_json()

    mains = {name: create_staging_main_function(fn(spark), adapter=LocalAdapter(current_notebook_name=name))
             for name, fn in ((_NB, _stage), ("NB_Other", _other))}
    adapter = LocalAdapter(notebook_registry={name: notebook(main) for name, main in mains.items()})
    result = default_pipeline(_load_entity(), spark, adapter=adapter, data_storage_path=str(tmp_path),
                              data_eng_path=str(tmp_path)).run()

    assert result.status == "success", result.error_details
    silver = spark.read.format("delta").load(f"{tmp_path}/silver/customer")
    assert sorted(r.customer_id for r in silver.collect()) == [1, 3]


def test_main_preview_returns_the_frame_and_writes_nothing(spark, tmp_path):
    """F258: the template's one-line preview, on local Delta."""
    main = create_staging_main_function(_stage(spark), adapter=LocalAdapter(current_notebook_name=_NB))
    frame = main.preview(_load_entity(), data_storage_path=str(tmp_path), data_eng_path=str(tmp_path))

    assert [r.name for r in frame.collect()] == ["Ada"]
    assert not os.path.exists(f"{tmp_path}/staging"), "a preview must create no table"
    payload = staging_phase(_load_entity(), adapter=LocalAdapter(current_notebook_name=_NB),
                            data_storage_path=str(tmp_path), data_eng_path=str(tmp_path)).to_json()
    assert main.preview(payload) is None, "from a pipeline the preview does nothing"
