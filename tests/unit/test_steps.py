"""Composite steps: what a wrapper may run, what it ran, and the one resolver over them (F247).

`.add_if()` and `.set_source()` each answer for their own level (`possible_steps()`,
`active_step()`); `transformers/steps.py` follows them to the real steps at any depth.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from spark_quick_start.orchestration.transformers.base import (
    AlwaysRunTransformer,
    ProcessTransformer,
    SourceTransformer,
)
from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
from spark_quick_start.orchestration.transformers.conditional_source import (
    ConditionalSourceTransformer,
)
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.transformers.steps import (
    CompositeStep,
    StepServices,
    active_leaves,
    check_kinds,
    inject_services,
    kind_of,
    possible_leaves,
    runs_when_halted,
)


class _Source(SourceTransformer):
    def _produce(self, ctx):
        return PipelineState(df=MagicMock(), frames={})


class _Step(ProcessTransformer):
    def __init__(self):
        self.ran = False

    def _run(self, state, ctx):
        self.ran = True
        return state


class _Always(AlwaysRunTransformer):
    def __init__(self):
        self.ran = False

    def _run(self, state, ctx):
        self.ran = True
        return state


def _state(halted=False):
    state = PipelineState(df=MagicMock())
    return state.with_halted("stop") if halted else state


# ── the protocol ──────────────────────────────────────────────────────────────────────────


def test_both_wrappers_are_composite_steps_of_their_kind():
    assert isinstance(ConditionalTransformer(True, _Step()), CompositeStep)
    assert isinstance(ConditionalSourceTransformer(True, _Source(), _Source()), CompositeStep)
    assert ConditionalTransformer.kind == "process" and ConditionalSourceTransformer.kind == "source"


def test_possible_steps_are_fixed_at_construction():
    a, b, step = _Source(), _Source(), _Step()
    assert ConditionalSourceTransformer(True, a, b).possible_steps() == (a, b)
    assert ConditionalTransformer(False, step).possible_steps() == (step,)


def test_no_step_is_active_before_a_run():
    assert ConditionalTransformer(True, _Step()).active_step() is None
    assert ConditionalSourceTransformer(True, _Source(), _Source()).active_step() is None


def test_add_if_is_active_only_when_it_ran():
    step = _Step()
    wrapper = ConditionalTransformer(lambda ctx: True, step)
    wrapper(_state(), MagicMock())
    assert wrapper.active_step() is step
    wrapper._predicate = lambda ctx: False
    wrapper(_state(), MagicMock())
    assert wrapper.active_step() is None, "a skip clears the last run's step"
    wrapper._predicate = lambda ctx: True
    step.ran = False
    wrapper(_state(halted=True), MagicMock())
    assert wrapper.active_step() is None and not step.ran, "a halted pipeline runs no plain step"


def test_set_source_is_active_on_its_choice():
    a, b = _Source(), _Source()
    wrapper = ConditionalSourceTransformer(lambda ctx: False, a, b)
    wrapper._select_source(MagicMock())
    assert wrapper.active_step() is b


# ── D4: an always-run step inside nested .add_if() runs on a halted pipeline ──────────────


def test_an_always_run_step_inside_nested_add_if_runs_on_a_halted_pipeline():
    chart = _Always()
    nested = ConditionalTransformer(True, ConditionalTransformer(True, chart))
    nested(_state(halted=True), MagicMock())
    assert chart.ran
    assert active_leaves(nested) == [chart]


# ── D6: a predicate that raises leaves no stale choice ────────────────────────────────────


def test_active_step_is_cleared_when_the_predicate_raises():
    a, b = _Source(), _Source()
    choose = {"fn": lambda ctx: True}
    wrapper = ConditionalSourceTransformer(lambda ctx: choose["fn"](ctx), a, b)
    wrapper._select_source(MagicMock())
    assert wrapper.active_step() is a
    choose["fn"] = lambda ctx: 1 / 0
    with pytest.raises(RuntimeError, match="predicate raised"):
        wrapper._select_source(MagicMock())
    assert wrapper.active_step() is None


# ── the resolver ──────────────────────────────────────────────────────────────────────────


def test_possible_leaves_flattens_every_depth_in_order():
    a, b, c = _Source(), _Source(), _Source()
    tree = ConditionalSourceTransformer(True, ConditionalSourceTransformer(False, a, b), c)
    assert possible_leaves(tree) == [a, b, c]
    step = _Step()
    assert possible_leaves(ConditionalTransformer(True, ConditionalTransformer(True, step))) == [step]
    assert possible_leaves(step) == [step]
    assert possible_leaves(len) == [len], "a plain callable is a leaf"


def test_active_leaves_follows_the_choice_down():
    a, b = _Source(), _Source()
    tree = ConditionalSourceTransformer(True, ConditionalSourceTransformer(False, a, b), _Source())
    assert active_leaves(tree) == []
    inner = tree._select_source(MagicMock())
    inner._select_source(MagicMock())
    assert active_leaves(tree) == [b]


def test_a_wrapper_that_holds_itself_is_refused():
    wrapper = ConditionalTransformer(True, _Step())
    wrapper._transformer = wrapper
    with pytest.raises(ValueError, match="cycle"):
        possible_leaves(wrapper)


def test_kinds_and_their_mixing():
    assert kind_of(_Source()) == "source" and kind_of(_Step()) == "process"
    assert kind_of(ConditionalTransformer(True, _Step())) == "process"
    assert kind_of(len) == "callable" and kind_of(42) is None
    check_kinds(ConditionalTransformer(True, ConditionalTransformer(True, _Step())))
    with pytest.raises(ValueError, match="_Source.*source step.*process"):
        check_kinds(ConditionalTransformer(True, _Source()))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="_Step.*process step.*source"):
        check_kinds(ConditionalSourceTransformer(True, _Step(), _Source()))  # type: ignore[arg-type]


def test_runs_when_halted_only_when_every_possible_step_does():
    assert runs_when_halted(_Always()) and not runs_when_halted(_Step())
    assert runs_when_halted(ConditionalTransformer(True, _Always()))
    assert not runs_when_halted(ConditionalTransformer(True, _Step()))


def test_services_reach_every_possible_step_and_the_wrapper():
    a, b, step = _Source(), _Source(), _Step()
    services = StepServices(spark="S", adapter="A", logger="L", metrics_collector="M", stage_index=4)
    source = ConditionalSourceTransformer(True, a, ConditionalSourceTransformer(True, b, _Source()))
    inject_services(source, services)
    nested = ConditionalTransformer(True, ConditionalTransformer(True, step))
    inject_services(nested, services)
    for target in (a, b, step, source, nested):
        assert (target._spark, target._adapter, target._logger, target._metrics_collector,
                target._stage_index) == ("S", "A", "L", "M", 4)


def test_a_wrapper_run_outside_the_orchestrator_forwards_nothing_it_was_not_given():
    """The forwarding blocks are gone: one helper injects, so a step run alone keeps its own services."""
    step, own = _Step(), MagicMock()
    step._logger = own
    ConditionalTransformer(True, step)(_state(), MagicMock())
    assert step._logger is own
