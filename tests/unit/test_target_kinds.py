"""F259 step 6: a built-in step declares the target kinds it writes for, as `target_kinds`.

`target_kinds` replaces `scd_style_only`, `data_vault_style` and `required_scd_type`: one
attribute, the set of kinds, `None` for a step that works under every kind. No built-in step
carries an old attribute; `TargetContext.require_kind` refuses any other kind with the message
the old checks gave.
"""
from __future__ import annotations

import pytest

from spark_quick_start.orchestration import transformers as T
from spark_quick_start.orchestration.models import TargetContext

_SCD = frozenset({"scd1", "scd2"})
_EXPECTED = {
    "SCDTargetTableTransformer": _SCD,
    "SCDIncrementalTargetTableTransformer": _SCD,
    "SCDChangeDetectorTransformer": _SCD,
    "SCDGracefulChangeDetectorTransformer": _SCD,
    "SCDCandidateVersionGuardTransformer": _SCD,
    "NativeSCDMergeTransformer": _SCD,
    "NativeSCDAppendOnlyTransformer": _SCD,
    "DVHubTargetTransformer": frozenset({"dv_hub"}),
    "DVHubWriterTransformer": frozenset({"dv_hub"}),
    "DVLinkTargetTransformer": frozenset({"dv_link"}),
    "DVLinkWriterTransformer": frozenset({"dv_link"}),
    "DVSatelliteTargetTransformer": frozenset({"dv_satellite"}),
    "DVSatelliteIncrementalTargetTransformer": frozenset({"dv_satellite"}),
    "DVSatelliteChangeDetectorTransformer": frozenset({"dv_satellite"}),
    "DVSatelliteWriterTransformer": frozenset({"dv_satellite"}),
    "KeyMergeTransformer": frozenset({"landing"}),
}
_LEGACY = ("scd_style_only", "data_vault_style", "required_scd_type")


def _steps() -> list[type]:
    return [obj for name in T.__all__ if isinstance(obj := getattr(T, name), type)
            and issubclass(obj, (T.ProcessTransformer, T.SourceTransformer))]


@pytest.mark.parametrize("step", _steps(), ids=lambda s: s.__name__)
def test_every_shipped_step_declares_its_kinds_and_no_old_attribute(step):
    assert step.target_kinds == _EXPECTED.get(step.__name__)
    assert not [a for a in _LEGACY if hasattr(step, a)], f"{step.__name__} carries an old attribute"


def test_the_expectations_name_shipped_steps():
    """Anti-vacuity: a misspelt name above would expect None of a step that does not exist."""
    assert set(_EXPECTED) <= {s.__name__ for s in _steps()}


def _target(kind: str) -> TargetContext:
    extra = {"link_hub_key_columns": ["A", "B"]} if kind == "dv_link" else {}
    return TargetContext({"kind": kind, "business_key_column": "Id", "properties": extra})


@pytest.mark.parametrize(("kind", "kinds", "match"), [
    ("dv_hub", _SCD, r"Step: target_context.kind is 'dv_hub', a Data Vault style; this step is for the SCD styles"),
    ("landing", _SCD, r"Step: target_context.kind is 'landing', a landing table; this step is for the SCD styles"),
    ("scd2", frozenset({"dv_satellite"}), r"Step: target_context.kind is 'scd2'; this step is for 'dv_satellite' loads only"),
    ("scd2", frozenset({"landing"}), r"Step: target_context.kind is 'scd2'; this step is for 'landing' loads only"),
    ("landing", frozenset({"dv_hub", "dv_link"}), r"Step: target_context.kind is 'landing'; this step is for 'dv_hub' or 'dv_link' loads only"),
])
def test_require_kind_refuses_another_kind_naming_it(kind, kinds, match):
    with pytest.raises(ValueError, match=match):
        _target(kind).require_kind("Step", kinds)


@pytest.mark.parametrize(("kind", "kinds"), [("scd1", _SCD), ("dv_link", frozenset({"dv_link"})),
                                              ("landing", frozenset({"landing", "scd2"}))])
def test_require_kind_admits_its_kinds(kind, kinds):
    _target(kind).require_kind("Step", kinds)
