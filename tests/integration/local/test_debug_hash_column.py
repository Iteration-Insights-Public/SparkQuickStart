"""A debug_hash_string_column never reaches the target (F111), on a real local Delta table.

The detector adds the column and declares it on the state; the writer drops it before the
MERGE, so the target schema does not gain it however the Delta session treats schema evolution.
Requires a working Delta install.
"""
from __future__ import annotations

import json

import pytest

from spark_quick_start.adapters.local_adapter import LocalAdapter
from spark_quick_start.orchestration import LoadOrchestrator
from spark_quick_start.orchestration.context_migration import migrate_scd_context
from spark_quick_start.orchestration.staging_pipeline import create_staging_main_function
from spark_quick_start.orchestration.transformers import (
    CandidateGuardTransformer,
    NativeSCDAppendOnlyTransformer,
    NativeSCDMergeTransformer,
    SCDChangeDetectorTransformer,
    SCDTargetTableTransformer,
    StagingTransformer,
)


@pytest.fixture(autouse=True)
def _require_working_delta(require_working_delta):
    """Skip unless Delta works here; probed once per worker by `require_working_delta` in tests/conftest.py."""


def _context(root, correlation_id, load_type="Incremental"):
    return json.dumps({
        "global_context": {
            "id": "customer", "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": f"{root}/silver/customer",
            "staging_table_path": f"{root}/staging/customer",
            "staging_table_schema": {"type": "struct", "fields": [
                {"name": "customer_id", "type": "integer", "nullable": True, "metadata": {}},
                {"name": "name", "type": "string", "nullable": True, "metadata": {}}]},
        },
        "staging_context": {"stages": [{"nb_name": "NB_Stage_Customer"}]},
        "target_context": migrate_scd_context({"business_key_column": "customer_id", "load_type": load_type, "scd_type": "scd2"}),
        "runtime_context": {"correlation_id": correlation_id, "pipeline_name": "customer", "application_name": "crm"},
        "logging_context": {"logging_level": "INFO", "log_file_name": "customer", "log_file_dir": f"{root}/logs"},
    })


@pytest.fixture
def load(spark, tmp_path):
    """load(rows, correlation_id, load_type="Incremental", debug="dbg_hash") -> ExecutionResult."""
    staged = {"rows": []}

    def stage(storage_path, staging_context, global_context, notebook_name):
        return spark.createDataFrame(staged["rows"], "customer_id int, name string")

    main = create_staging_main_function(stage, adapter=LocalAdapter(), spark=spark)
    adapter = LocalAdapter(notebook_registry={"NB_Stage_Customer": lambda a: main(a["stage_context_str"]).to_json()})

    def _load(rows, correlation_id, load_type="Incremental", debug="dbg_hash", writer=NativeSCDMergeTransformer):
        staged["rows"] = rows
        result = (
            LoadOrchestrator(
                load_context_json=_context(tmp_path, correlation_id, load_type), spark=spark, adapter=adapter)
            .add(StagingTransformer())
            .add(SCDTargetTableTransformer())
            .add(SCDChangeDetectorTransformer(debug_hash_string_column=debug))
            .add(CandidateGuardTransformer())
            .add(writer())
            .run()
        )
        assert result.status == "success", result.error_details
        return result

    return _load


def _table(spark, root):
    return spark.read.format("delta").load(f"{root}/silver/customer")


def test_the_debug_column_never_reaches_the_target(spark, tmp_path, load):
    """Four loads on one table, the target checked after each: an Incremental change, a Full load
    with a change and no delete, then a Full load whose only change is a delete. Every load changes a
    row: one that changes nothing is halted by the guard with success, and would test nothing.

    One chain where three tests each repeated the first load (#80): 4 loads instead of 6. Timed on
    their own in the CI image, the chain took about half the three tests' time. Each message names
    its load, since a failing load stops the ones after it.
    """
    def after(step):
        table = _table(spark, tmp_path)
        assert "dbg_hash" not in table.columns, f"after {step}: the debug column reached the target"
        return table.collect()

    load([(1, "Ada"), (2, "Grace")], "run-1")

    load([(1, "Ada L."), (2, "Grace")], "run-2")  # an SCD2 change: close-out plus new version
    rows = after("load 2, Incremental with a change")
    assert sum(r["customer_id"] == 1 for r in rows) == 2, "after load 2: customer 1 has a closed and a new version"

    load([(1, "Ada M."), (2, "Grace")], "run-3", load_type="Full")  # a change, no delete
    rows = after("load 3, Full with a change and no delete")
    assert sum(r["customer_id"] == 1 for r in rows) == 3, "after load 3: customer 1 has a third version"

    load([(1, "Ada M.")], "run-4", load_type="Full")  # 2 is absent: deleted
    rows = after("load 4, Full with a delete")
    current = [r["scdDeletedFlag"] for r in rows if r["customer_id"] == 2 and r["scdCurrentFlag"] == "Y"]
    assert current == ["Y"], "after load 4: customer 2's current row is the deleted one"


def test_a_target_that_already_holds_the_column_keeps_it_and_later_loads_leave_it_null(spark, tmp_path, load):
    """A target written before F111 can hold the debug column; a load whose source lacks it still works.

    Observed on local Delta: the MERGE's insert and update take the target's column as NULL for the
    new rows, and the column stays in the schema. The remedy is `ALTER TABLE ... DROP COLUMN` (needs
    column mapping) or leaving it, since it is NULL from then on. Unproven on Fabric/Databricks.
    """
    load([(1, "Ada")], "run-1")
    spark.sql(f"ALTER TABLE delta.`{tmp_path}/silver/customer` ADD COLUMNS (dbg_hash string)")
    spark.sql(f"UPDATE delta.`{tmp_path}/silver/customer` SET dbg_hash = 'old'")

    load([(1, "Ada L."), (2, "Grace")], "run-2", debug=None)

    rows = {(r["customer_id"], r["scdVersion"]): r["dbg_hash"] for r in _table(spark, tmp_path).collect()}
    assert rows == {(1, 1): "old", (1, 2): None, (2, 1): None}


def test_the_append_only_writer_into_a_target_holding_the_column_leaves_it_null(spark, tmp_path, load):
    """As above for the append: Delta fills the target column the source lacks with NULL. Unproven on Fabric/Databricks."""
    load([(1, "Ada")], "run-1")
    spark.sql(f"ALTER TABLE delta.`{tmp_path}/silver/customer` ADD COLUMNS (dbg_hash string)")

    load([(2, "Grace")], "run-2", debug=None, writer=NativeSCDAppendOnlyTransformer)

    rows = {r["customer_id"]: r["dbg_hash"] for r in _table(spark, tmp_path).collect()}
    assert rows == {1: None, 2: None}
