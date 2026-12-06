"""`target_context`: the load's target, a built-in kind with its settings under `properties` (F259).

One shape for every kind: `kind` and the core keys at the top, the kind's own keys under
`properties`. Strict from its first release: a key the library does not read there, or a key at
the wrong level or under another kind, is refused, naming it; `kind` is required.
"""
from __future__ import annotations

import pytest

from spark_quick_start.orchestration.models import TargetContext
from spark_quick_start.orchestration.target_styles import DataVaultConfig, LandingConfig, ScdConfig

KINDS = ("scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing")


def _section(kind: str, **properties) -> dict:
    if kind == "dv_link":
        properties.setdefault("link_hub_key_columns", ["HubA", "HubB"])
    return {"kind": kind, "business_key_column": "Id", "properties": properties}


@pytest.mark.parametrize(("kind", "style"), [
    ("scd1", ScdConfig), ("scd2", ScdConfig), ("dv_hub", DataVaultConfig),
    ("dv_satellite", DataVaultConfig), ("dv_link", DataVaultConfig), ("landing", LandingConfig),
])
def test_each_built_in_kind_builds_its_own_style(kind, style):
    target = TargetContext(_section(kind))
    target.validate()
    assert target.kind == kind
    assert type(target.style) is style
    assert target.core.business_key_column == "Id"


def test_the_kinds_settings_are_read_from_properties():
    target = TargetContext({"kind": "scd2", "business_key_column": "Id", "load_type": "Full",
                            "properties": {"version_column": "ver", "exclude_from_hash": ["a"]}})
    assert target.scd_config("Step").version_column == "ver"
    assert target.style.exclude_from_hash == ("a",)
    assert target.core.load_type == "Full"


def test_properties_may_be_left_out_or_null():
    assert TargetContext({"kind": "scd2", "business_key_column": "Id"}).style.version_column == "scdVersion"
    assert TargetContext({"kind": "scd2", "business_key_column": "Id", "properties": None}).kind == "scd2"


def test_a_null_property_means_not_given():
    target = TargetContext(_section("dv_hub", hash_algorithm=None))
    assert target.data_vault_config("Step").hash_algorithm == "sha256"


@pytest.mark.parametrize(("section", "match"), [
    ({"business_key_column": "Id"}, r"kind is required.*scd1.*landing"),
    ({"kind": None, "business_key_column": "Id"}, r"kind is required"),
    ({"kind": "scd3", "business_key_column": "Id"}, r"kind 'scd3' is not one of"),
    ({"kind": "scd2", "scd_type": "scd2", "business_key_column": "Id"}, r"'scd_type'.*kind"),
    ({"kind": "scd2", "business_key_column": "Id", "version_column": "v"}, r"'version_column'.*properties"),
    ({"kind": "scd2", "business_key_column": "Id", "colour": "red"}, r"unknown key.*'colour'.*extensions_context"),
    ({"kind": "scd2", "business_key_column": "Id", "properties": {"colour": "red"}},
     r"properties.*'colour'.*scd2"),
    ({"kind": "dv_hub", "business_key_column": "Id", "properties": {"version_column": "v"}},
     r"properties.*'version_column'.*dv_hub"),
    ({"kind": "dv_hub", "business_key_column": "Id", "properties": {"link_hub_key_columns": ["A", "B"]}},
     r"properties.*'link_hub_key_columns'.*dv_hub"),
    ({"kind": "scd2", "business_key_column": "Id", "properties": {"business_key_column": "X"}},
     r"'business_key_column'.*top level"),
    ({"kind": "scd2", "business_key_column": "Id", "properties": ["version_column"]},
     r"properties must be a JSON object"),
    ({"kind": "scd2", "business_key_column": "Id", "properties": {"version_column": "v"},
      "source_system_column": "ss"}, None),
])
def test_a_key_in_the_wrong_place_is_refused_naming_it(section, match):
    if match is None:
        TargetContext(section)  # a control: every key in its place
        return
    with pytest.raises(ValueError, match=match):
        TargetContext(section)


@pytest.mark.parametrize("section", [
    {"scd_type": "scd2", "business_key_column": "Id"},
    {"scd_type": "scd2", "business_key_column": "Id", "version_column": "v"},
])
def test_a_section_renamed_by_hand_is_told_scd_type_is_kind(section):
    """Review: scd_context renamed by hand, keys left in place, must hear first of `kind`."""
    with pytest.raises(ValueError, match=r"'scd_type' is named 'kind'"):
        TargetContext(section)


def test_landing_still_takes_only_its_own_keys():
    with pytest.raises(ValueError, match="source_system_column"):
        TargetContext({"kind": "landing", "business_key_column": "id", "source_system_column": "ss"}).validate()


def test_the_section_is_read_only():
    target = TargetContext(_section("scd2"))
    with pytest.raises(AttributeError, match="read-only"):
        target.business_key_column = "X"
    with pytest.raises(TypeError, match="read-only"):
        target.properties["version_column"] = "v"
