"""TargetContext refuses another style's fields and warns on unknown keys (F251, F253).

Reading or setting a field of another style raises `AttributeError` pointing at the typed views
(F253; until then a `DeprecationWarning`, F251). An `scd_context` key no style knows is accepted
with a `UserWarning` naming it (F251): the load-context JSON is unchanged.
"""
from __future__ import annotations

import dataclasses
import warnings

import pytest

from spark_quick_start.orchestration import TargetContext
from spark_quick_start.orchestration.context_manager import LoadContextManager
from spark_quick_start.orchestration.context_migration import migrate_scd_context
from spark_quick_start.orchestration.models import (
    _DATA_VAULT_ONLY_KEYS,
    _LANDING_KEYS,
    _SCD_ONLY_KEYS,
)
from spark_quick_start.orchestration.target_styles import DataVaultConfig, LandingConfig, ScdConfig


def _ctx(scd_type: str, **keys) -> TargetContext:
    return TargetContext(migrate_scd_context({"scd_type": scd_type, "business_key_column": "Id", **keys}))


def _no_warning(fn):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        return fn()


_FOREIGN = [
    ("dv_satellite", "version_column"), ("dv_hub", "current_flag_value"),
    ("dv_link", "default_max_timestamp_utc"), ("scd2", "load_ts_column"),
    ("scd1", "hash_algorithm"), ("landing", "hash_column"), ("landing", "effective_from_column"),
]


@pytest.mark.parametrize(("scd_type", "foreign"), _FOREIGN)
def test_reading_another_styles_field_raises(scd_type, foreign):
    ctx = _ctx(scd_type)
    with pytest.raises(AttributeError, match=rf"{foreign}.*{scd_type}.*_config\(\)"):
        getattr(ctx, foreign)
    assert not hasattr(ctx, foreign)


@pytest.mark.parametrize(("scd_type", "foreign"), _FOREIGN)
def test_setting_another_styles_field_raises_and_changes_nothing(scd_type, foreign):
    ctx = _ctx(scd_type)
    before = dict(vars(ctx))
    with pytest.raises(AttributeError, match=rf"{foreign}.*{scd_type}"):
        setattr(ctx, foreign, "x")
    assert vars(ctx) == before


@pytest.mark.parametrize("scd_type", ["scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing"])
def test_own_and_core_fields_read_without_a_warning(scd_type):
    ctx = _ctx(scd_type)
    own = {f.name for f in dataclasses.fields(ctx.style)}
    for name in own | {"business_key_column", "source_system_column", "correlation_id_column",
                       "load_type", "kind", "source_system_from_source"}:
        _no_warning(lambda name=name: getattr(ctx, name))


@pytest.mark.parametrize("scd_type", ["scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing"])
def test_construction_views_and_validate_do_not_warn(scd_type):
    keys = {"link_hub_key_columns": ["HubA", "HubB"]} if scd_type == "dv_link" else {}
    ctx = _no_warning(lambda: _ctx(scd_type, **keys))
    _no_warning(ctx.validate)
    _no_warning(lambda: (ctx.core, ctx.style))


def test_an_own_field_is_read_only_too():
    """F256: the section is read-only; a foreign field keeps its own message (F253)."""
    ctx = _ctx("dv_satellite", load_ts_column="loaded")
    with pytest.raises(AttributeError, match="read-only"):
        ctx.load_ts_column = "other"
    assert ctx.load_ts_column == ctx.style.load_ts_column == "loaded"


def _payload(scd_type: str) -> dict:
    import json
    keys = {"link_hub_key_columns": ["HubA", "HubB"]} if scd_type == "dv_link" else {}
    hwm = {"hwm_context": {"hwm_column_name": "ts"}} if scd_type == "landing" else {}
    manager = LoadContextManager(json.dumps({
        "global_context": {"id": "e", "entity_name": "E", "source_system": "S",
                           "target_table_path": "/t", "staging_table_path": "/s",
                           "staging_table_schema": {"type": "struct", "fields": []}},
        "staging_context": {"stages": [{"nb_name": "NB_A"}]},
        "target_context": migrate_scd_context({"scd_type": scd_type, "business_key_column": "Id", **keys}),
        "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a"},
        "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"},
        **hwm,
    })).parse("storage", "engineering")
    return _no_warning(lambda: manager.build_staging_phase_context(0, "NB_A"))


@pytest.mark.parametrize(("scd_type", "flags"), [
    ("scd1", {"current_flag_column": "scdCurrentFlag", "deleted_flag_column": "scdDeletedFlag"}),
    ("scd2", {"current_flag_column": "scdCurrentFlag", "deleted_flag_column": "scdDeletedFlag"}),
    ("dv_hub", {"deleted_flag_column": "IsDeleted"}),
    ("dv_satellite", {"deleted_flag_column": "IsDeleted"}),
    ("dv_link", {"deleted_flag_column": "IsDeleted"}),
    ("landing", {}),
])
def test_the_staging_notebooks_get_only_their_styles_flag_columns(scd_type, flags):
    """F253: a flag column is sent only under a style that writes it, never another's default;
    F259: in target_context, under properties."""
    target = _payload(scd_type)["target_context"]
    assert target["kind"] == scd_type
    assert target["properties"] == flags
    assert {"business_key_column", "source_system_column", "correlation_id_column"} <= set(target)


@pytest.mark.parametrize("scd_type", ["scd2", "dv_satellite"])
def test_an_unknown_key_is_refused_naming_it(scd_type):
    """F259: target_context is strict; scd_context only warned of an unknown key (F251)."""
    from spark_quick_start.orchestration.models import TargetContext

    with pytest.raises(ValueError, match="version_colum"):
        TargetContext({"kind": scd_type, "business_key_column": "Id", "properties": {"version_colum": "ver"}})


def test_a_known_key_of_the_style_does_not_warn():
    _no_warning(_ctx("scd2", version_column="ver", load_type="Full").validate)


def test_the_style_key_lists_are_the_configs_fields():
    scd = {f.name for f in dataclasses.fields(ScdConfig)}
    dv = {f.name for f in dataclasses.fields(DataVaultConfig)}
    assert set(_SCD_ONLY_KEYS) == scd - dv
    assert set(_DATA_VAULT_ONLY_KEYS) == dv - scd - {"link_hub_key_columns"}
    assert {"scd_type", "business_key_column"} | {
        f.name for f in dataclasses.fields(LandingConfig)} == _LANDING_KEYS


def test_validate_leaves_the_attributes_as_they_were():
    ctx = _ctx("scd2")
    before = dict(vars(ctx))
    ctx.validate()
    assert vars(ctx) == before


def test_the_refusal_offers_only_keys_the_kind_accepts():
    from spark_quick_start.orchestration.models import TargetContext

    with pytest.raises(ValueError) as caught:
        TargetContext({"kind": "dv_hub", "business_key_column": "Id", "properties": {"typo": "x"}})
    assert "link_hub_key_columns" not in str(caught.value)
    with pytest.raises(ValueError) as caught:
        TargetContext({"kind": "dv_link", "business_key_column": "Id",
                       "properties": {"typo": "x", "link_hub_key_columns": ["HubA", "HubB"]}})
    assert "link_hub_key_columns" in str(caught.value)
