"""conditional_source.py — ConditionalSourceTransformer.

Selects between two SourceTransformers at runtime based on a predicate,
allowing the pipeline source to vary without pre-parsing the context JSON.
"""
from __future__ import annotations

import warnings
from collections.abc import Callable
from typing import Any, ClassVar, Literal, Union

from spark_quick_start.orchestration.metrics import StageMetricsCollector
from spark_quick_start.orchestration.transformers.base import (
    LoadContext,
    SourceTransformer,
)
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.transformers.steps import CompositeStep, check_target_kinds

Predicate = Union[bool, Callable[[LoadContext], bool]]


class ConditionalSourceTransformer:
    """Select between two SourceTransformers based on a predicate.

    Not a transformer itself (F247): it owns no lifecycle and records no stage, so it
    subclasses nothing; it is a ``CompositeStep`` the orchestrator sees through.

    When the predicate evaluates to True, ``source_if_true`` is used.
    When False, ``source_if_false`` is used.  Both branches receive the
    run's services from ``inject_services``, before the run.

    Args:
        predicate: A plain ``bool`` or ``Callable[[LoadContext], bool]``.
        source_if_true: SourceTransformer to run when predicate is True.
        source_if_false: SourceTransformer to run when predicate is False.
        label: Optional name for log messages.

    A ``CompositeStep`` of kind ``"source"`` (F247): ``possible_steps()`` is
    ``(source_if_true, source_if_false)``, and ``active_step()`` is the one the last
    ``produce()`` chose, ``None`` before it or when the predicate raised. Either source may
    itself be a ``.set_source()`` choice. ``sources`` and ``selected_source`` are their
    deprecated names.

    Example::

        .set_source(
            lambda ctx: ctx.dqd_ctx is not None,
            DQDTransformer(),
            StagingTransformer(),
        )
    """

    kind: ClassVar[Literal["source"]] = "source"
    # Set by inject_services before a run, for this wrapper's own log lines and position.
    _spark: Any = None
    _adapter: Any = None
    _logger: Any = None
    _metrics_collector: StageMetricsCollector | None = None
    _stage_index: int = 0

    def __init__(
        self,
        predicate: Predicate,
        source_if_true: SourceTransformer | CompositeStep,
        source_if_false: SourceTransformer | CompositeStep,
        label: str | None = None,
    ) -> None:
        if isinstance(predicate, bool):
            self._predicate: Callable[[LoadContext], bool] = lambda _: predicate
        elif callable(predicate):
            self._predicate = predicate
        else:
            raise TypeError(
                f"ConditionalSourceTransformer: predicate must be bool or "
                f"Callable[[LoadContext], bool], got {type(predicate).__name__}"
            )
        self._source_if_true = source_if_true
        self._source_if_false = source_if_false
        self._label = label
        self._active: Any = None

    def possible_steps(self) -> tuple[Any, ...]:
        """Both sources the predicate chooses between, ``(source_if_true, source_if_false)``."""
        return (self._source_if_true, self._source_if_false)

    def active_step(self) -> Any | None:
        """The source the last ``produce()`` chose; ``None`` before one or if it raised."""
        return self._active

    @property
    def sources(self) -> tuple[Any, ...]:
        """Deprecated name of ``possible_steps()`` (F247); removed in the next minor release."""
        warnings.warn(
            "ConditionalSourceTransformer.sources is deprecated (F247) and will be removed; "
            "call possible_steps().", FutureWarning, stacklevel=2)
        return self.possible_steps()

    @property
    def selected_source(self) -> Any | None:
        """Deprecated name of ``active_step()`` (F247); removed in the next minor release."""
        warnings.warn(
            "ConditionalSourceTransformer.selected_source is deprecated (F247) and will be "
            "removed; call active_step().", FutureWarning, stacklevel=2)
        return self.active_step()

    @property
    def _name(self) -> str:
        return self._label or (
            f"{type(self._source_if_true).__name__}|{type(self._source_if_false).__name__}"
        )

    def _select_source(self, ctx: LoadContext) -> Any:
        """Evaluate the predicate, record the choice, return it.

        Services are not forwarded here: ``inject_services`` gave them to both sources before
        the run (F247).
        """
        self._active = None
        try:
            should_use_true = self._predicate(ctx)
        except Exception as exc:
            raise RuntimeError(
                f"ConditionalSourceTransformer: predicate raised while selecting "
                f"source for {self._name}: {exc}"
            ) from exc

        source = self._source_if_true if should_use_true else self._source_if_false
        # The source not chosen is never checked: it does not run (F259).
        check_target_kinds(source, ctx)
        self._active = source

        if self._logger:
            self._logger.info(f"[{self._name}] selected {type(source).__name__}")
        return source

    def produce(self, ctx: LoadContext) -> PipelineState:
        """Delegate the whole SourceTransformer lifecycle to the selected source.

        Like ``ConditionalTransformer``, this wrapper is routing rather than a
        pipeline stage and has no lifecycle of its own: one would either
        double-record StageMetrics or suppress the selected source's own hooks.

        Delegating gives exactly one lifecycle — the selected source's — so an
        override of ``before_run``/``after_run`` on that source contributes its
        metrics, and a missing-SCD-column error names the real transformer
        rather than this wrapper.
        """
        state: PipelineState = self._select_source(ctx).produce(ctx)
        return state
