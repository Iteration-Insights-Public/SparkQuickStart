"""F259's characterization: what every `scd_context` meant before `target_context`, held fixed.

`_target_context_golden` was captured before F259 changed anything. Each old section, migrated
by `migrate_scd_context` and read as a `TargetContext`, must be accepted or refused as it was, with
the same `core` and `style` views and a warning exactly where there was one; messages may differ.
"""
from __future__ import annotations

import copy
import json
import warnings
from dataclasses import asdict

import pytest
from _target_context_golden import CASES, SNAPSHOT


def _observe_migrated(d: dict) -> dict:
    from spark_quick_start.orchestration import migrate_scd_context
    from spark_quick_start.orchestration.models import TargetContext

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            target = TargetContext(migrate_scd_context(copy.deepcopy(d)))
            target.validate()
        except Exception as exc:
            return {"outcome": "refused", "error": f"{type(exc).__name__}: {exc}"}
    result = {"outcome": "accepted", "warned": bool(caught),
              "core": asdict(target.core), "style": {"type": type(target.style).__name__, **asdict(target.style)}}
    return json.loads(json.dumps(result, sort_keys=True))


# The one case whose outcome the migration changes, on purpose: SCDContext crashed (an
# AttributeError, not a refusal) on `null` under a key landing does not read and null meant "not
# given"; the migration leaves the key out, so the context is accepted. The 22 other crashes on a
# null or non-string column name still fail after migration; they are a separate defect.
_CRASH_THE_MIGRATION_ENDS = {"landing/row_key_column/null"}


@pytest.mark.parametrize("case", sorted(CASES))
def test_a_migrated_scd_context_means_what_it_meant(case):
    before = json.loads(SNAPSHOT[case])
    after = _observe_migrated(json.loads(CASES[case]))
    if case in _CRASH_THE_MIGRATION_ENDS:
        assert before["error"].startswith("AttributeError") and after["outcome"] == "accepted"
        return
    assert after["outcome"] == before["outcome"], (before.get("error"), after.get("error"))
    if before["outcome"] == "accepted":
        # TargetCore.scd_type is named kind since F259; the snapshot keeps the name it had.
        old_core = {("kind" if k == "scd_type" else k): v for k, v in before["core"].items()}
        assert (after["core"], after["style"]) == (old_core, before["style"])
        assert after["warned"] == bool(before["warnings"])


# ── migrate_load_context: a whole load context ───────────────────────────────────────────


def test_a_load_context_moves_its_scd_context_to_target_context():
    from spark_quick_start.orchestration import migrate_load_context

    old = {"global_context": {"id": "e"}, "scd_context": {
        "scd_type": "dv_satellite", "business_key_column": "HK", "load_type": "Full",
        "load_ts_column": "LoadTS", "hash_algorithm": "md5"}}
    new = migrate_load_context(json.dumps(old))
    assert new == {"global_context": {"id": "e"}, "target_context": {
        "kind": "dv_satellite", "business_key_column": "HK", "load_type": "Full",
        "properties": {"load_ts_column": "LoadTS", "hash_algorithm": "md5"}}}
    assert old["scd_context"]["scd_type"] == "dv_satellite", "the input is not changed"


def test_a_missing_scd_type_becomes_scd2_explicitly():
    from spark_quick_start.orchestration import migrate_scd_context

    assert migrate_scd_context({"business_key_column": "Id"}) == {
        "kind": "scd2", "business_key_column": "Id", "properties": {}}


def test_a_key_no_style_reads_is_dropped_with_a_warning_and_kept_under_landing():
    from spark_quick_start.orchestration import migrate_scd_context

    with pytest.warns(UserWarning, match="'colour'"):
        assert "colour" not in json.dumps(migrate_scd_context(
            {"scd_type": "scd2", "business_key_column": "Id", "colour": "red"}))
    landing = migrate_scd_context({"scd_type": "landing", "business_key_column": "id", "colour": "red"})
    assert landing["properties"] == {"colour": "red"}, "landing refused it before; it still does"


def test_a_migrated_or_mixed_load_context():
    from spark_quick_start.orchestration import migrate_load_context

    done = {"target_context": {"kind": "scd2", "business_key_column": "Id"}}
    assert migrate_load_context(done) == done
    with pytest.raises(ValueError, match="both scd_context and target_context"):
        migrate_load_context({"scd_context": {}, "target_context": {}})
    assert migrate_load_context({"global_context": {}}) == {"global_context": {}}
