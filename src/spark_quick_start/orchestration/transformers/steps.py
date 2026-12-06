"""
steps.py — composite steps: the wrappers, and the one resolver that sees through them.

Contains: CompositeStep (the protocol a wrapper implements), StepServices and inject_services
    (the one place services are set on a step), and the resolver: possible_leaves,
    active_leaves, runs_when_halted, kind_of, check_kinds.
Does NOT contain: any wrapper class (conditional.py, conditional_source.py), any lifecycle or
    metric, PySpark logic or platform code.

A wrapper (``.add_if()``, ``.set_source()``) holds the step that does the work. Each wrapper
answers for its own level: which steps it may run (``possible_steps()``) and which one it ran
on its last call (``active_step()``). The functions here follow those answers to the real
steps at any depth, so the orchestrator asks one question in one place and a new wrapper
needs no orchestrator edit (F247).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, ClassVar, Literal, Protocol, runtime_checkable

from spark_quick_start.orchestration.transformers.base import (
    AlwaysRunTransformer,
    ProcessTransformer,
    SourceTransformer,
)

__all__ = [
    "CompositeStep",
    "StepServices",
    "active_leaves",
    "check_kinds",
    "check_target_kinds",
    "inject_services",
    "kind_of",
    "possible_leaves",
    "runs_when_halted",
]

Kind = Literal["source", "process"]


@runtime_checkable
class CompositeStep(Protocol):
    """A step that holds other steps and runs at most one of them per call (F247).

    ``kind`` says where it may stand: ``"source"`` first, with ``produce(ctx)``; ``"process"``
    after, with ``__call__(state, ctx)``. ``possible_steps()`` is fixed at construction and
    holds every step it may run, which may be composites in turn. ``active_step()`` is the
    step its last call ran, ``None`` before any call, when the last call ran nothing (a false
    ``.add_if()`` predicate, a halted pipeline) or when the call raised before choosing.
    """

    kind: ClassVar[Kind]

    def possible_steps(self) -> tuple[Any, ...]: ...

    def active_step(self) -> Any | None: ...


def _walk(step: Any, follow: Any, seen: frozenset[int]) -> list[Any]:
    if not isinstance(step, CompositeStep):
        return [step]
    if id(step) in seen:
        raise ValueError(f"{type(step).__name__} holds itself: a cycle of composite steps")
    seen = seen | {id(step)}
    return [leaf for child in follow(step) for leaf in _walk(child, follow, seen)]


def possible_leaves(step: Any) -> list[Any]:
    """Every real step *step* may run, at any depth, in order; *step* itself when not composite.

    Raises:
        ValueError: when a composite holds itself, directly or deeper.
    """
    return _walk(step, lambda s: s.possible_steps(), frozenset())


def active_leaves(step: Any) -> list[Any]:
    """The real step *step*'s last call ran, as a one-item list, or ``[]`` when it ran none.

    A step that is not composite is its own active leaf: it is always called.
    """
    def follow(s: Any) -> tuple[Any, ...]:
        active = s.active_step()
        return () if active is None else (active,)

    return _walk(step, follow, frozenset())


def runs_when_halted(step: Any) -> bool:
    """Whether *step* runs on a halted pipeline: an ``AlwaysRunTransformer``, or a composite
    whose every possible step is one (F247: a wrapper inside a wrapper used to hide it)."""
    if isinstance(step, CompositeStep):
        return all(runs_when_halted(child) for child in step.possible_steps())
    return isinstance(step, AlwaysRunTransformer)


def kind_of(step: Any) -> Literal["source", "process", "callable"] | None:
    """Where *step* may stand: ``"source"``, ``"process"``, ``"callable"`` (a plain
    ``(DataFrame, LoadContext) -> DataFrame`` function) or ``None`` (none of them)."""
    if isinstance(step, CompositeStep):
        return step.kind
    if isinstance(step, SourceTransformer):
        return "source"
    if isinstance(step, ProcessTransformer):
        return "process"
    return "callable" if callable(step) else None


def check_kinds(step: Any) -> None:
    """Refuse a composite holding a step of the other kind, or holding itself, at any depth.

    Raises:
        ValueError: naming the step, its kind and the composite's; or the cycle.
    """
    possible_leaves(step)  # refuses a cycle before the recursion below could meet it
    if not isinstance(step, CompositeStep):
        return
    for child in step.possible_steps():
        child_kind = kind_of(child)
        if child_kind != step.kind:
            raise ValueError(
                f"{type(step).__name__} is a {step.kind} step and holds {type(child).__name__}, "
                f"a {child_kind or 'non'} step; a {step.kind} composite holds {step.kind} steps only."
            )
        check_kinds(child)


@dataclass(frozen=True)
class StepServices:
    """The services a pipeline run injects into every step, at ``.run()`` time."""

    spark: Any
    adapter: Any
    logger: Any
    metrics_collector: Any
    stage_index: int


def check_target_kinds(step: Any, ctx: Any) -> None:
    """Refuse *step* when the load's ``target_context.kind`` is not one of its ``target_kinds``.

    A wrapper calls this on the step it has chosen, before running it (F259): the orchestrator
    checks the steps it holds directly before the source runs, but one inside a wrapper may
    never run, so it is checked when it is chosen. A composite is not checked; the wrapper
    inside it checks the step it chooses in turn.

    Raises:
        ValueError: naming the step, the kinds it is for and the load's.
    """
    if isinstance(step, CompositeStep):
        return
    kinds = getattr(type(step), "target_kinds", None)
    if kinds is not None:
        ctx.target_ctx.require_kind(type(step).__name__, kinds)


def inject_services(step: Any, services: StepServices) -> None:
    """Set *services* on *step* and, for a composite, on every step it may run, at any depth.

    The one place a service is set on a step (F247). A composite gets them too, for its own
    log lines; each step inside it takes the composite's position, from which a scratch
    table's name is derived (F240), so the names do not change. A plain callable is left
    alone. Only attributes are set: a branch that never runs costs nothing.
    """
    targets = [step, *possible_leaves(step)] if isinstance(step, CompositeStep) else [step]
    if isinstance(step, CompositeStep):
        stack = list(step.possible_steps())
        while stack:
            child = stack.pop()
            if isinstance(child, CompositeStep):
                targets.append(child)
                stack.extend(child.possible_steps())
    for target in targets:
        if kind_of(target) not in ("source", "process"):
            continue
        target._spark = services.spark
        target._adapter = services.adapter
        target._logger = services.logger
        target._metrics_collector = services.metrics_collector
        target._stage_index = services.stage_index
