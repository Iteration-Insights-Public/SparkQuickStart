"""One staging phase, built from the load-entity JSON or from the orchestrator's payload (F254).

A developer runs a staging notebook by hand with the load-entity JSON as stored; a pipeline
runs it with the payload the orchestrator builds. Both become one `StagingPhaseContext`, and
the payload stays byte-identical to what the notebooks received before (`_staging_phase_golden`).
"""
from __future__ import annotations

import json

import pytest
from _staging_phase_golden import GOLDEN, VARIANTS, entity

from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration import LoadContextManager, StagingPhaseContext, staging_phase


def _adapter(name: str | None = "NB_A") -> MockPlatformAdapter:
    return MockPlatformAdapter(current_nb_name=name)


# ── the payload, byte for byte ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_the_orchestrators_payload_is_unchanged(variant):
    manager = LoadContextManager(entity(**VARIANTS[variant])).parse("/ds", "/de")
    got = [json.dumps(manager.build_staging_phase_context(i, s["nb_name"]), default=str, ensure_ascii=False)
           for i, s in enumerate(manager.staging_ctx.stages)]
    assert got == GOLDEN[variant]


@pytest.mark.parametrize("variant", sorted(VARIANTS))
@pytest.mark.parametrize(("index", "name"), [(0, "NB_A"), (1, "NB_B")])
def test_a_phase_built_from_the_load_entity_is_the_payload(variant, index, name):
    phase = staging_phase(entity(**VARIANTS[variant]), adapter=_adapter(name),
                          data_storage_path="/ds", data_eng_path="/de", validate=False)
    assert phase.to_json() == GOLDEN[variant][index]
    assert (phase.stage_name, phase.stage_index) == (name, index)


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_a_phase_read_from_the_payload_is_the_payload(variant):
    phase = staging_phase(GOLDEN[variant][1], adapter=_adapter("NB_B"))
    assert phase.to_json() == GOLDEN[variant][1]
    assert phase.phase_table_path == "/ds/Tables/stg__NB_B"
    assert phase.stage_index is None, "the template's preview cell skips the call on a payload"


def test_the_payload_form_keeps_the_runtime_name_as_before():
    """The business function got the runtime name, or None, before F254; it still does."""
    assert staging_phase(GOLDEN["scd2"][0], adapter=_adapter(None)).stage_name is None
    assert staging_phase(GOLDEN["scd2"][0], adapter=_adapter("Renamed")).stage_name == "Renamed"


def test_a_payload_without_platform_context_is_still_a_payload():
    """Payloads built by hand before F254 lack `platform_context`; they are not load entities."""
    payload = json.loads(GOLDEN["scd2"][0])
    del payload["platform_context"]
    phase = staging_phase(json.dumps(payload), adapter=_adapter())
    assert phase.phase_table_path == "/ds/Tables/stg__NB_A"
    assert phase.data_storage_path == ""


def test_a_hand_built_payload_is_read_as_given():
    """Before F254 the function got the payload's global_context as written; it still does."""
    payload = {"global_context": {"staging_table_path": "/s__NB_A", "region": "EU"},
               "staging_context": {}, "logging_context": {}, "runtime_context": {}}
    phase = staging_phase(json.dumps(payload), adapter=_adapter())
    assert phase.global_context == {"staging_table_path": "/s__NB_A", "region": "EU"}
    assert phase.source_system is None
    assert phase.to_payload() == payload


@pytest.mark.parametrize(("change", "refusal"), [
    (lambda d: d.update(platform_context={"data_storage_lakehouse_path": "/x"}), "platform_context: the library sets"),
    (lambda d: d["global_context"].pop("target_table_path"), "target_table_path"),
])
def test_a_load_entity_that_does_not_validate_is_not_read_as_a_payload(change, refusal):
    """Read as a payload, it would write to the load's own staging_table_path, unvalidated."""
    data = json.loads(entity())
    change(data)
    with pytest.raises(ValueError, match=refusal):
        staging_phase(json.dumps(data), adapter=_adapter(), data_storage_path="/ds", data_eng_path="/de")


def test_a_stages_key_among_a_stages_own_settings_stays_a_payload():
    """A stage's own staging_context is passed through unread; a key `stages` in it is the user's."""
    payload = json.loads(GOLDEN["scd2"][0])
    payload["staging_context"]["stages"] = ["raw", "clean"]
    phase = staging_phase(json.dumps(payload), adapter=_adapter())
    assert phase.stage_index is None
    assert phase.to_payload() == payload


def test_the_payload_form_refuses_a_missing_section():
    payload = json.loads(GOLDEN["scd2"][0])
    del payload["logging_context"]
    with pytest.raises(ValueError, match=r"Missing required context keys: \['logging_context'\]"):
        staging_phase(json.dumps(payload), adapter=_adapter())


def test_the_payload_form_refuses_a_stage_name_it_was_not_built_for():
    with pytest.raises(ValueError, match="NB_B.*NB_A|NB_A.*NB_B"):
        staging_phase(GOLDEN["scd2"][0], adapter=_adapter(), stage_name="NB_B")


# ── choosing the stage ────────────────────────────────────────────────────────────────────


def _phase(name="NB_A", **kwargs) -> StagingPhaseContext:
    kwargs.setdefault("data_storage_path", "/ds")
    kwargs.setdefault("data_eng_path", "/de")
    return staging_phase(entity(), adapter=_adapter(name), **kwargs)


def test_the_stage_is_the_running_notebooks():
    phase = _phase("NB_B")
    assert phase.stage_name == "NB_B"
    assert phase.global_context == {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}


def test_stage_name_overrides_the_runtime_name():
    assert _phase("Untitled", stage_name="NB_B").stage_name == "NB_B"


def test_a_runtime_name_not_among_the_stages_is_refused_naming_them():
    with pytest.raises(ValueError, match=r"'Untitled'.*\['NB_A', 'NB_B'\]"):
        _phase("Untitled")


def test_no_name_from_the_runtime_and_none_given_is_refused():
    with pytest.raises(ValueError, match="stage_name"):
        _phase(None)


def test_a_name_in_two_stages_is_refused():
    data = json.loads(entity())
    data["staging_context"]["stages"][1]["nb_name"] = "NB_A"
    with pytest.raises(ValueError, match="'NB_A'.*more than one stage"):
        staging_phase(json.dumps(data), adapter=_adapter("NB_A"), data_storage_path="/ds",
                      data_eng_path="/de", validate=False)


@pytest.mark.parametrize(("given", "left"), [
    ({"data_eng_path": "/de"}, "{DataStorageLakehouse}"),
    ({"data_storage_path": "/ds"}, "{DataEngineeringLakehouse}"),
])
def test_a_placeholder_left_unresolved_is_refused_naming_it(given, left):
    with pytest.raises(ValueError, match=left.replace("{", r"\{").replace("}", r"\}")):
        staging_phase(entity(), adapter=_adapter(), **given)


def test_a_context_with_resolved_paths_needs_none_given():
    text = entity().replace("{DataStorageLakehouse}", "/ds").replace("{DataEngineeringLakehouse}", "/de")
    phase = staging_phase(text, adapter=_adapter())
    assert phase.phase_table_path == "/ds/Tables/stg__NB_A"
    assert phase.platform_context == {"data_storage_lakehouse_path": "", "data_engineering_lakehouse_path": ""}


def test_the_load_context_is_validated_unless_told_not_to():
    data = json.loads(entity())
    del data["logging_context"]["log_file_dir"]
    with pytest.raises(ValueError, match="log_file_dir"):
        staging_phase(json.dumps(data), adapter=_adapter(), data_storage_path="/ds", data_eng_path="/de")
    staging_phase(json.dumps(data), adapter=_adapter(), data_storage_path="/ds", data_eng_path="/de",
                  validate=False)


# ── build_staging_phase_context's trap ────────────────────────────────────────────────────


def test_build_staging_phase_context_refuses_a_name_not_its_stages():
    """(0, "NB_B") used to return stage A's settings with stage B's table."""
    manager = LoadContextManager(entity()).parse("/ds", "/de")
    with pytest.raises(ValueError, match="'NB_B'.*'NB_A'"):
        manager.build_staging_phase_context(0, "NB_B")


# ── parse()'s paths ───────────────────────────────────────────────────────────────────────


def test_parse_without_a_path_refuses_its_placeholder():
    with pytest.raises(ValueError, match=r"\{DataStorageLakehouse\}.*data_storage_path"):
        LoadContextManager(entity()).parse()


def test_parse_with_an_empty_path_substitutes_it_as_before():
    manager = LoadContextManager(entity()).parse("", "")
    assert manager.global_ctx.target_table_path == "/Tables/t"


# ── a debug run ───────────────────────────────────────────────────────────────────────────


def test_call_hands_the_function_its_arguments_and_writes_nothing():
    adapter = _adapter("NB_A")
    phase = staging_phase(entity(hwm=True, ext=True), adapter=adapter, data_storage_path="/ds",
                          data_eng_path="/de")
    seen = {}

    def stage(storage_path, staging_context, global_context, notebook_name, hwm_context, extensions_context):
        seen.update(locals())
        return "frame"

    assert phase.call(stage) == "frame"
    assert seen["storage_path"] == "/ds"
    assert seen["staging_context"] == {"region": "EU", "src": "/de/Files/a"}
    assert seen["global_context"] == {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}
    assert seen["notebook_name"] == "NB_A"
    assert seen["hwm_context"] == {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}
    assert seen["extensions_context"] == {"acme.rules": {"x": 1}}
    recorded = {k: v for k, v in vars(adapter).items() if k.endswith("_calls") or k == "deleted_paths"}
    assert not any(recorded.values()), recorded


def test_call_passes_four_arguments_to_a_four_parameter_function():
    assert _phase().call(lambda a, b, c, d: (a, d)) == ("/ds", "NB_A")


def test_a_function_cannot_change_the_phase():
    phase = _phase()
    phase.call(lambda path, staging_context, global_context, name: staging_context.clear())
    phase.staging_context["region"] = "US"
    assert phase.staging_context == {"region": "EU", "src": "/de/Files/a"}
    with pytest.raises(AttributeError):
        phase.stage_name = "NB_B"  # type: ignore[misc]


# ── main.preview: the business function's frame by hand, nothing from a pipeline (F258) ──


def _main(adapter):
    from spark_quick_start.orchestration.staging_pipeline import create_staging_main_function

    calls = []

    def stage(storage_path, staging_context, global_context, notebook_name):
        calls.append((storage_path, staging_context, global_context, notebook_name))
        return "frame"

    return create_staging_main_function(stage, adapter=adapter), calls


def test_preview_returns_the_frame_for_the_load_entity_and_writes_nothing():
    adapter = _adapter("NB_A")
    main, calls = _main(adapter)
    assert main.preview(entity(), data_storage_path="/ds", data_eng_path="/de") == "frame"
    assert calls == [("/ds", {"region": "EU", "src": "/de/Files/a"},
                      {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "NB_A")]
    recorded = {k: v for k, v in vars(adapter).items() if k.endswith("_calls") or k == "deleted_paths"}
    assert not any(recorded.values()), recorded


def test_preview_passes_stage_name_through():
    main, calls = _main(_adapter("Untitled"))
    main.preview(entity(), stage_name="NB_B", data_storage_path="/ds", data_eng_path="/de")
    assert calls[0][3] == "NB_B"


@pytest.mark.parametrize("text", [GOLDEN["scd2"][0], '{"global_context": {}}'])
def test_preview_does_nothing_for_a_pipeline_payload(text):
    """From a pipeline the cell costs nothing and cannot fail outside main's error handling."""
    main, calls = _main(_adapter("NB_A"))
    assert main.preview(text) is None
    assert calls == []


@pytest.mark.parametrize(("text", "match"), [("not json", "not JSON"), ("[1, 2]", "JSON list")])
def test_preview_refuses_text_that_is_neither_form(text, match):
    """Only ever typed or pasted by hand, where the error is wanted, not a silent None."""
    main, calls = _main(_adapter("NB_A"))
    with pytest.raises(ValueError, match=match):
        main.preview(text)
    assert calls == []


def test_main_is_still_called_with_the_notebook_argument():
    from spark_quick_start.orchestration.staging_pipeline import StagingMain

    main, _ = _main(_adapter("NB_A"))
    assert isinstance(main, StagingMain) and callable(main)


def test_a_payload_from_an_older_orchestrator_is_refused_naming_the_upgrade():
    """F259 review: a 0.6 orchestrator sends `scd_context`; read leniently, the notebook would get
    no business key and no flag columns, silently."""
    payload = json.loads(GOLDEN["scd2"][0])
    payload["scd_context"] = payload.pop("target_context")
    with pytest.raises(ValueError, match=r"scd_context.*before 0\.7\.0.*reads target_context"):
        staging_phase(json.dumps(payload), adapter=_adapter())
