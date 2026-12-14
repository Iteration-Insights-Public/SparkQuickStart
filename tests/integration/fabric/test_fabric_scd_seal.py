"""F272 (issue #94) — the SCD seal on a Fabric target named in four parts.

The seal's own logic wired to the real `FabricAdapter`, over a fake session that keeps each table's
properties by the SQL reference the adapter built: `DESCRIBE DETAIL` reads them, `ALTER TABLE …
SET TBLPROPERTIES` writes them, and any other statement fails the test. Before F272 the adapter
refused these names, so the seal logged "not a target the seal supports" on every load and never
sealed. Whether Fabric runs the two statements is a live check, not provable here.
"""
from __future__ import annotations

import dataclasses
import re
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from spark_quick_start.adapters.fabric_adapter import FabricAdapter
from spark_quick_start.orchestration.models import TargetContext
from spark_quick_start.orchestration.transformers._scd_seal import (
    check_scd_seal,
    scd_settings,
    seal_after_write,
)

_SETTINGS = scd_settings(TargetContext({"kind": "scd2", "business_key_column": "id", "properties": {}}),
                         spark=SimpleNamespace(conf=SimpleNamespace(get=lambda key: "UTC")))
_TARGETS = [("ws.lh.dbo.t", "`ws`.`lh`.`dbo`.`t`"), ("`my-ws`.lh.dbo.t", "`my-ws`.`lh`.`dbo`.`t`")]


class _FabricSession:
    """Table properties by SQL reference, for the two statements the seal issues."""

    def __init__(self, properties: dict[str, dict[str, str]] | None = None) -> None:
        self.properties = properties or {}

    def sql(self, text: str) -> SimpleNamespace | None:
        if read := re.fullmatch(r"DESCRIBE DETAIL (.+)", text):
            found = dict(self.properties[read.group(1)])
            return SimpleNamespace(first=lambda: {"properties": found})
        if write := re.fullmatch(r"ALTER TABLE (.+) SET TBLPROPERTIES \((.+)\)", text):
            pairs = dict(re.findall(r"'([^']*)' = '([^']*)'", write.group(2)))
            self.properties.setdefault(write.group(1), {}).update(pairs)
            return None
        raise AssertionError(f"unexpected statement {text!r}")


@pytest.mark.parametrize("target,reference", _TARGETS)
def test_a_first_write_is_sealed_and_the_next_load_is_checked_against_it(target, reference):
    adapter, session, logger = FabricAdapter(), _FabricSession(), MagicMock()
    plan = check_scd_seal(adapter, session, target, _SETTINGS, target_exists=False, logger=logger)  # type: ignore[arg-type]
    assert plan == "first_write"
    session.properties[reference] = {}  # the write this load made, before the seal
    seal_after_write(adapter, session, target, _SETTINGS, plan, logger)  # type: ignore[arg-type]
    logger.warning.assert_not_called()
    assert session.properties == {reference: _SETTINGS.as_properties()}

    assert check_scd_seal(adapter, session, target, _SETTINGS, target_exists=True, logger=logger) == "sealed"  # type: ignore[arg-type]
    other = dataclasses.replace(_SETTINGS, current_flag_value="1")
    with pytest.raises(ValueError, match="is sealed with"):
        check_scd_seal(adapter, session, target, other, target_exists=True, logger=logger)  # type: ignore[arg-type]
    logger.warning.assert_not_called()


@pytest.mark.parametrize("target,reference", _TARGETS)
def test_a_table_left_unsealed_before_f272_is_sealed_on_its_next_load_with_the_usual_warning(target, reference):
    adapter, session, logger = FabricAdapter(), _FabricSession({reference: {}}), MagicMock()
    plan = check_scd_seal(adapter, session, target, _SETTINGS, target_exists=True, logger=logger)  # type: ignore[arg-type]
    assert plan == "unsealed"
    seal_after_write(adapter, session, target, _SETTINGS, plan, logger)  # type: ignore[arg-type]
    (message,) = [c.args[0] for c in logger.warning.call_args_list]
    assert "had no SCD seal" in message and "not a target the seal supports" not in message
    assert session.properties == {reference: _SETTINGS.as_properties()}
