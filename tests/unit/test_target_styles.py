"""TargetContext's typed views: the core every style shares, and one config per style (F249).

The views hold only what their style reads, so a step reading another style's field fails
under mypy and at runtime, rather than getting that field's plausible default name.
"""
from __future__ import annotations

import dataclasses

import pytest

from spark_quick_start.orchestration import TargetContext
from spark_quick_start.orchestration.context_migration import migrate_scd_context
from spark_quick_start.orchestration.target_styles import (
    DataVaultConfig,
    LandingConfig,
    ScdConfig,
    TargetCore,
)

_SCD_ONLY = {"version_column", "effective_from_column", "effective_to_column",
             "current_flag_column", "current_flag_value", "inactive_flag_value",
             "default_max_timestamp", "scd_row_hashing"}
_DATA_VAULT_ONLY = {"hash_algorithm", "load_ts_column", "load_end_ts_column",
                    "pipeline_run_id_column", "link_hub_key_columns"}


def _ctx(scd_type: str, **keys) -> TargetContext:
    return TargetContext(migrate_scd_context({"scd_type": scd_type, "business_key_column": "Id", **keys}))


def _fields(cls: type) -> set[str]:
    return {f.name for f in dataclasses.fields(cls)}


@pytest.mark.parametrize(("scd_type", "style"), [
    ("scd1", ScdConfig), ("scd2", ScdConfig), ("dv_hub", DataVaultConfig),
    ("dv_satellite", DataVaultConfig), ("dv_link", DataVaultConfig), ("landing", LandingConfig),
])
def test_each_scd_type_has_its_own_style(scd_type, style):
    assert type(_ctx(scd_type).style) is style


def test_a_data_vault_config_holds_no_scd_only_field():
    assert not _fields(DataVaultConfig) & _SCD_ONLY
    with pytest.raises(AttributeError):
        _ctx("dv_satellite").style.version_column  # type: ignore[union-attr]  # noqa: B018


def test_an_scd_config_holds_no_data_vault_only_field():
    assert not _fields(ScdConfig) & _DATA_VAULT_ONLY


def test_a_landing_config_holds_neither_styles_fields():
    assert _fields(LandingConfig) & (_SCD_ONLY | _DATA_VAULT_ONLY) == {"load_ts_column"}


def test_the_core_holds_what_every_style_shares():
    assert _fields(TargetCore) == {"kind", "business_key_column", "source_system_column",
                                   "correlation_id_column", "load_type", "source_system_from_source"}


@pytest.mark.parametrize("scd_type", ["scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing"])
def test_every_view_field_equals_the_context_attribute(scd_type):
    ctx = _ctx(scd_type)
    for view in (ctx.core, ctx.style):
        for f in dataclasses.fields(view):
            assert getattr(view, f.name) == getattr(ctx, f.name) or (
                isinstance(getattr(ctx, f.name), list)
                and tuple(getattr(ctx, f.name)) == getattr(view, f.name)), f.name


def test_the_views_are_built_once_from_a_read_only_section():
    """F256: no attribute can change after construction, so the views are built once."""
    ctx = _ctx("scd2", version_column="ver")
    assert ctx.scd_config("Step") is ctx.style and ctx.style.version_column == "ver"
    with pytest.raises(AttributeError, match="read-only"):
        ctx.business_key_column = "Key"


@pytest.mark.parametrize(("scd_type", "column"), [
    ("scd2", "scdEffectiveFrom"), ("scd1", "scdEffectiveFrom"),
    ("dv_hub", "LoadDate"), ("dv_satellite", "LoadDate"), ("dv_link", "LoadDate"),
])
def test_the_watermark_column_is_the_styles(scd_type, column):
    keys = {"load_ts_column": "LoadDate"} if scd_type.startswith("dv_") else {}
    assert _ctx(scd_type, **keys).style.watermark_column() == column


def test_a_landing_target_has_no_watermark_column_of_its_own():
    """Its watermark is hwm_context's (F252); never its load time (F250)."""
    with pytest.raises(ValueError, match="target_hwm_column"):
        _ctx("landing").style.watermark_column()


def test_scd_config_refuses_another_kind_as_require_kind_does():
    ctx = _ctx("dv_hub")
    with pytest.raises(ValueError) as expected:
        ctx.require_kind("Step", frozenset({"scd1", "scd2"}))
    with pytest.raises(ValueError) as got:
        ctx.scd_config("Step")
    assert str(got.value) == str(expected.value)


def test_data_vault_config_refuses_another_kind_as_require_kind_does():
    ctx = _ctx("dv_hub")
    with pytest.raises(ValueError) as expected:
        ctx.require_kind("Step", frozenset({"dv_satellite"}))
    with pytest.raises(ValueError) as got:
        ctx.data_vault_config("Step", "dv_satellite")
    assert str(got.value) == str(expected.value)
    with pytest.raises(ValueError, match="Data Vault"):
        _ctx("scd2").data_vault_config("Step")


def test_landing_config_refuses_another_kind_as_require_kind_does():
    ctx = _ctx("scd2")
    with pytest.raises(ValueError) as expected:
        ctx.require_kind("Step", frozenset({"landing"}))
    with pytest.raises(ValueError) as got:
        ctx.landing_config("Step")
    assert str(got.value) == str(expected.value)
