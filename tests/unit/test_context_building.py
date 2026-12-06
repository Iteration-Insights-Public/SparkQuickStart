"""How a load context is built from its JSON: once, atomically, in one place (F255).

`LoadContextManager.parse()` and `LoadContext.from_json` share one builder; a repeated
`parse()` gives the state its JSON describes, a failed one changes nothing, and the lakehouse
paths are substituted JSON-escaped, so any path survives the parse as written.
"""
from __future__ import annotations

import json

import pytest

from spark_quick_start.orchestration import LoadContext, LoadContextManager, load_context_from_json
from spark_quick_start.orchestration.context_migration import migrate_scd_context


def _entity(**sections) -> dict:
    data = {
        # A fixed load time: by default it is the moment of parsing, which differs between builds.
        "global_context": {"id": "e", "entity_name": "E", "source_system": "CRM",
                           "load_timestamp": "2026-11-13T10:00:00Z",
                           "target_table_path": "{DataStorageLakehouse}/Tables/t",
                           "staging_table_path": "{DataStorageLakehouse}/Tables/stg",
                           "staging_table_schema": {"type": "struct", "fields": []}},
        "staging_context": {"stages": [{"nb_name": "NB_A"}]},
        "target_context": {'kind': 'scd2', 'business_key_column': 'Id', 'properties': {}},
        "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a"},
        "logging_context": {"logging_level": "INFO", "log_file_name": "f",
                            "log_file_dir": "{DataEngineeringLakehouse}/logs"},
    }
    data.update(sections)
    return data


_HWM = {"hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01"}}


# ── parse() is atomic and repeatable ──────────────────────────────────────────────────────


def test_a_repeated_parse_drops_a_section_the_json_no_longer_has():
    manager = LoadContextManager(json.dumps(_entity(**_HWM))).parse("/ds", "/de")
    assert manager.hwm_ctx is not None
    manager.raw_json = json.dumps(_entity())
    manager.parse("/ds", "/de")
    assert manager.hwm_ctx is None, "the first parse's hwm_context survived the second"


@pytest.mark.parametrize("section", ["dqd_context", "source_context"])
def test_a_repeated_parse_resets_every_optional_section(section):
    value = ({"source": {"kind": "table", "table": "t"}} if section == "dqd_context"
             else {"kind": "mine"})
    manager = LoadContextManager(json.dumps(_entity(**{section: value}))).parse("/ds", "/de")
    attribute = {"dqd_context": "dqd_ctx", "source_context": "source_ctx"}[section]
    assert getattr(manager, attribute) is not None
    manager.raw_json = json.dumps(_entity())
    manager.parse("/ds", "/de")
    assert getattr(manager, attribute) is None


def test_a_failed_parse_changes_nothing():
    manager = LoadContextManager(json.dumps(_entity(**_HWM))).parse("/ds", "/de")
    before = {k: v for k, v in vars(manager).items() if k != "raw_json"}
    manager.raw_json = json.dumps(_entity(global_context={"source_system": "ERP"}, dqd_context=[1]))
    with pytest.raises(ValueError, match="dqd_context must be a JSON object"):
        manager.parse("/other", "/other")
    after = {k: v for k, v in vars(manager).items() if k != "raw_json"}
    assert after == before, "a parse that raised left the manager half-updated"


# ── the paths survive the parse as written ────────────────────────────────────────────────


@pytest.mark.parametrize("path", [
    'C:\\new\\data',      # an invalid JSON escape: the parse used to fail
    "C:\\new",             # a valid one: it used to load with a newline in the path
    'abfss://x/My "Lake"',
    "/plain/path",
])
def test_a_path_is_substituted_as_written(path):
    manager = LoadContextManager(json.dumps(_entity())).parse(path, path)
    assert manager.global_ctx.target_table_path == f"{path}/Tables/t"
    assert manager.logging_ctx.log_file_dir == f"{path}/logs"
    assert manager.platform_ctx.data_storage_lakehouse_path == path


# ── one builder ───────────────────────────────────────────────────────────────────────────


def _fields(ctx: LoadContext) -> dict:
    return {name: (None if value is None else (type(value).__name__, vars(value) if hasattr(value, "__dict__")
                                               else value))
            for name, value in vars(ctx).items()}


def test_load_context_from_json_builds_what_the_manager_builds():
    text = json.dumps(_entity(**_HWM, extensions_context={"acme": {"x": 1}}))
    manager = LoadContextManager(text).parse("/ds", "/de")
    built = load_context_from_json(text, data_storage_path="/ds", data_eng_path="/de")
    assert isinstance(built, LoadContext)
    assert _fields(built) == _fields(manager.load_context())
    assert built.hwm_ctx.hwm_column_name == "ts"
    assert built.extensions_ctx.to_dict() == {"acme": {"x": 1}}


def test_load_context_from_json_validates_unless_told_not_to():
    data = _entity()
    del data["logging_context"]["log_file_dir"]
    with pytest.raises(ValueError, match="log_file_dir"):
        load_context_from_json(json.dumps(data), data_storage_path="/ds", data_eng_path="/de")
    assert load_context_from_json(json.dumps(data), data_storage_path="/ds", data_eng_path="/de",
                                 validate=False).global_ctx.source_system == "CRM"


def test_load_context_needs_a_parsed_manager():
    with pytest.raises(ValueError, match="parsed"):
        LoadContextManager(json.dumps(_entity())).load_context()


# ── F256: the sections are read-only once built ───────────────────────────────────────────

import copy  # noqa: E402
import pickle  # noqa: E402

from _context_sections_golden import CASES, SNAPSHOT  # noqa: E402

from spark_quick_start.orchestration import models  # noqa: E402


def _build(case: str):
    name, raw = CASES[case]
    cls = getattr(models, name)
    if name in ("ExtensionsContext", "SourceContext"):
        return cls.from_raw(copy.deepcopy(raw))
    if name == "TargetContext":
        # The snapshot's raw sections are scd_context's, captured before F259: read them migrated.
        from spark_quick_start.orchestration import migrate_scd_context

        return cls(migrate_scd_context(copy.deepcopy(raw)))
    return cls(copy.deepcopy(raw))


def _state(section) -> str:
    if isinstance(section, models.ExtensionsContext):
        state = {"to_dict": section.to_dict()}
    else:
        # `properties`, TargetContext's own since F259, repeats what the attributes hold.
        state = {k: v for k, v in section.__dict__.items() if not k.startswith("_") and k != "properties"}
        if isinstance(section, models.TargetContext):
            state["scd_type"] = section.kind  # private `_kind` since F259; captured under its old name
    return json.dumps(state, sort_keys=True, default=repr)


@pytest.mark.parametrize("case", sorted(CASES))
def test_every_key_parses_to_the_value_it_always_did(case):
    """Characterization: freezing changes no default and no parsed value."""
    assert _state(_build(case)) == SNAPSHOT[case]


@pytest.mark.parametrize("case", sorted(c for c in CASES if CASES[c][0] not in ("ExtensionsContext", "SourceContext")))
def test_a_section_refuses_an_assignment_once_built(case):
    section = _build(case)
    public = next(k for k in section.__dict__ if not k.startswith("_"))
    with pytest.raises(AttributeError, match="read-only"):
        setattr(section, public, "changed")
    with pytest.raises(AttributeError, match="read-only"):
        delattr(section, public)
    with pytest.raises(AttributeError, match="read-only"):
        section.brand_new = 1
    assert _state(section) == SNAPSHOT[case]


@pytest.mark.parametrize(("case", "mutate"), [
    ("staging_stages", lambda s: s.stages.append({"nb_name": "C"})),
    ("staging_stages", lambda s: s.stages[0].update(nb_name="Z")),
    ("staging_stages", lambda s: s.stages[0]["staging_context"]["list"][1].__setitem__("x", 3)),
    ("global_full", lambda s: s.staging_table_schema["fields"].clear()),
    ("scd_scd2_full", lambda s: s.exclude_from_hash.append("z")),
    ("scd_dv_link_min", lambda s: s.link_hub_key_columns.pop()),
    ("dqd_full", lambda s: s.filters.append("b < 2")),
    ("dqd_full", lambda s: s.source_columns[0].__setitem__("name", "b")),
])
def test_nothing_inside_a_section_can_be_changed(case, mutate):
    section = _build(case)
    with pytest.raises(TypeError, match="read-only"):
        mutate(section)
    assert _state(section) == SNAPSHOT[case]


def test_extensions_are_read_only_all_the_way_down():
    ext = _build("extensions")
    with pytest.raises(TypeError, match="read-only"):
        ext["acme"]["rules"].append(3)
    assert ext.to_dict() == {"acme": {"rules": [1, 2], "on": True}}


def test_a_frozen_value_still_reads_writes_and_copies_as_before():
    """A list stays a list and a dict a dict: JSON, isinstance, equality, pickling and copying."""
    staging = _build("staging_stages")
    assert isinstance(staging.stages, list) and isinstance(staging.stages[0], dict)
    assert staging.stages == CASES["staging_stages"][1]["stages"]
    assert json.loads(json.dumps(staging.stages)) == CASES["staging_stages"][1]["stages"]
    mine = copy.deepcopy(staging.stages)
    mine.append({"nb_name": "C"})
    mine[0]["nb_name"] = "Z"
    assert staging.stages[0]["nb_name"] == "A", "a copy is the caller's own and mutable"
    assert pickle.loads(pickle.dumps(staging.stages)) == staging.stages


def test_the_typed_views_are_built_once():
    scd = _build("scd_scd2_full")
    assert scd.style is scd.style
    assert scd.core is scd.core


@pytest.mark.parametrize("scd_type", ["dv_link", "dv_hub"])
@pytest.mark.parametrize("value", [5, True, 1.5])
def test_a_non_list_link_hub_key_columns_is_refused_by_validation_naming_it(scd_type, value):
    """Building the views at construction must not turn the refusal into a TypeError; under
    dv_hub the key is not the kind's and target_context refuses it when read (F259)."""
    with pytest.raises(ValueError, match="link_hub_key_columns"):
        models.TargetContext(migrate_scd_context(
            {"scd_type": scd_type, "business_key_column": "Id", "link_hub_key_columns": value})).validate()


def test_a_section_says_to_build_another_and_a_container_to_copy():
    section = _build("global_full")
    with pytest.raises(AttributeError, match="build another from its JSON"):
        section.id = "x"
    with pytest.raises(TypeError, match=r"copy\.deepcopy"):
        section.staging_table_schema["x"] = 1
    with pytest.raises(AttributeError, match=r"to_dict\(\)"):
        _build("extensions").anything = 1
