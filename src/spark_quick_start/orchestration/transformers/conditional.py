"""conditional.py — ConditionalTransformer.

Wraps any ProcessTransformer and skips it when a predicate is False.
Predicate is evaluated once per pipeline run, before the inner transformer.
"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar, Literal, Union

from spark_quick_start.orchestration.metrics import StageMetricsCollector
from spark_quick_start.orchestration.transformers.base import (
    LoadContext,
    ProcessTransformer,
)
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.transformers.steps import (
    CompositeStep,
    check_target_kinds,
    runs_when_halted,
)

Predicate = Union[bool, Callable[[LoadContext], bool]]


class ConditionalTransformer:
    """Wraps a ProcessTransformer and skips it when a predicate is False.

    Not a transformer itself (F247): it owns no lifecycle and records no stage, so it
    subclasses nothing; it is a ``CompositeStep`` the orchestrator sees through.

    When the predicate evaluates to False the input ``state`` is returned
    unchanged (identity passthrough) and a DEBUG log entry is emitted.
    When True the inner transformer is called normally.

    Args:
        predicate: A plain ``bool`` or ``Callable[[LoadContext], bool]``.
            Evaluated once per ``run()`` call after ``LoadContext`` is built.
            A plain ``bool`` is normalised to a constant lambda at construction.
        transformer: The ``ProcessTransformer`` to conditionally apply.
        label: Optional human-readable name for this conditional step.
            Used in log messages and ``__repr__`` instead of the inner
            transformer's class name.

    A ``CompositeStep`` of kind ``"process"`` (F247): ``possible_steps()`` is
    ``(transformer,)``, and ``active_step()`` is ``transformer`` when the last call ran it,
    ``None`` when the predicate was false, the pipeline halted, or before any call. The
    transformer may itself be an ``.add_if()``.

    Raises:
        TypeError: If ``predicate`` is neither ``bool`` nor callable.
        RuntimeError: If ``predicate`` itself raises; wraps the original
            exception and includes the step name for diagnostics.

    Example::

        .add_if(
            lambda ctx: ctx.target_ctx.load_type == "Incremental",
            SCDIncrementalTargetTableTransformer(),
            label="target filtered to incoming keys",
        )
        .add_if(
            lambda ctx: ctx.target_ctx.load_type == "Full",
            SCDTargetTableTransformer(),
            label="full target",
        )
    """

    kind: ClassVar[Literal["process"]] = "process"
    # Set by inject_services before a run, for this wrapper's own log lines and position.
    _spark: Any = None
    _adapter: Any = None
    _logger: Any = None
    _metrics_collector: StageMetricsCollector | None = None
    _stage_index: int = 0

    def __init__(
        self,
        predicate: Predicate,
        transformer: ProcessTransformer | CompositeStep,
        label: str | None = None,
    ) -> None:
        if isinstance(predicate, bool):
            self._predicate: Callable[[LoadContext], bool] = lambda _: predicate
        elif callable(predicate):
            self._predicate = predicate
        else:
            raise TypeError(
                f"ConditionalTransformer: predicate must be bool or "
                f"Callable[[LoadContext], bool], got {type(predicate).__name__}"
            )
        self._transformer = transformer
        self._label = label
        self._active: Any = None

    def possible_steps(self) -> tuple[Any, ...]:
        """The one step this may run."""
        return (self._transformer,)

    def active_step(self) -> Any | None:
        """The step the last call ran, or ``None``."""
        return self._active

    @property
    def _name(self) -> str:
        return self._label or type(self._transformer).__name__

    def __repr__(self) -> str:
        return f"ConditionalTransformer({self._name})"

    def __call__(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        """Route to the inner transformer, which runs its own whole lifecycle.

        A conditional is pure routing, not a pipeline stage, and has no lifecycle of its
        own: a second before_run/after_run pair would double-record StageMetrics, and
        calling the inner's ``_run`` directly would drop what an inner ``after_run``
        contributes (``NativeSCDMergeTransformer`` attaches ``inserted``/``updated`` there).
        Delegating the whole call gives exactly one lifecycle — the inner's —
        with its own name, its own extra metrics, and its own halted semantics.

        The halted short-circuit is also the inner transformer's to make:
        ``AlwaysRunTransformer`` subclasses (``MetricsChartTransformer``,
        ``PlanReportTransformer``) exist precisely to run on a halted pipeline,
        and short-circuiting here would silently downgrade one to a
        skip-on-halt step just because it was wrapped in ``.add_if()``.

        A skipped conditional records no StageMetrics entry (it emits the DEBUG
        skip log only). Previously the wrapper's own hooks left a zero-duration
        entry carrying the inner's name, which read as though the step had run.
        """
        self._active = None
        # A wrapper inside this one runs on a halt when every step it may run does (F247).
        if state.halted and not runs_when_halted(self._transformer):
            return state
        # Services are not forwarded here: inject_services gave them to the inner step,
        # at this wrapper's position, before the run (F247).
        try:
            should_run = self._predicate(ctx)
        except Exception as exc:
            raise RuntimeError(
                f"ConditionalTransformer: predicate raised while evaluating "
                f"whether to run {self._name}: {exc}"
            ) from exc

        if not should_run:
            if self._logger:
                self._logger.debug(f"Skipping {self._name}: predicate evaluated to False")
            return state
        # A step chosen here was not checked at composition: it might not have run (F259).
        check_target_kinds(self._transformer, ctx)
        # Full inner lifecycle: before_run -> _run -> after_run. See __call__.
        self._active = self._transformer
        inner: Any = self._transformer  # a ProcessTransformer or a "process" composite: both callable
        result: PipelineState = inner(state, ctx)
        return result
