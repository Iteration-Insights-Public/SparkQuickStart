"""
staging_phase.py — one staging notebook's context, built from the load entity or its payload.

Contains: StagingPhaseContext (frozen, one phase's settings plus the load-wide ones),
    staging_phase (the builder a staging notebook calls), phase_of (the builder the
    orchestrator calls with its parsed sections).
Does NOT contain: PySpark logic, platform-specific code, Delta operations, notebook
    execution, or any import from spark_load_orchestration.

A staging notebook receives one JSON string. From a pipeline it is the payload the
orchestrator builds for that stage; run by hand it may be the load-entity JSON as stored.
Both become the same `StagingPhaseContext` (F254). The forms are told apart by
`_is_load_entity`: a load entity lists its stages or names its target; a payload does neither.

Usage (staging notebook)::

    phase = staging_phase(stage_context_str, adapter=adapter)
    staging_df = phase.call(create_staging_dataframe)   # writes nothing
"""
from __future__ import annotations

import copy
import inspect
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from spark_quick_start.adapters.platform_adapter import PlatformAdapter
    from spark_quick_start.orchestration.models import (
        ExtensionsContext,
        GlobalContext,
        HWMContext,
        LoggingContext,
        PlatformContext,
        RuntimeContext,
        StagingContext,
        TargetContext,
    )

__all__ = ["StagingPhaseContext", "phase_of", "staging_phase"]

# The sections a phase payload must hold; the same four `parse_context` has always required.
_PAYLOAD_KEYS = ("global_context", "staging_context", "logging_context", "runtime_context")


class _Sections(Protocol):
    """What a phase is built from: a parsed `LoadContextManager`, or a `LoadContext`."""

    global_ctx: GlobalContext | None
    staging_ctx: StagingContext | None
    target_ctx: TargetContext | None
    runtime_ctx: RuntimeContext | None
    logging_ctx: LoggingContext | None
    hwm_ctx: HWMContext | None
    extensions_ctx: ExtensionsContext
    platform_ctx: PlatformContext


def _accepts_keyword(fn: Callable[..., Any], name: str) -> bool:
    """Whether a staging function declares a parameter *name* that can be passed by keyword.

    A function taking only ``**kwargs`` is not asked, so it keeps receiving exactly its four
    arguments. A callable whose signature cannot be read is treated as four-parameter.
    """
    try:
        parameter = inspect.signature(fn).parameters.get(name)
    except (TypeError, ValueError):
        return False
    return parameter is not None and parameter.kind is not inspect.Parameter.POSITIONAL_ONLY


@dataclass(frozen=True, eq=False)
class StagingPhaseContext:
    """One staging phase: its own settings and the load-wide ones a notebook may read.

    Frozen, and every section is handed out as a copy, so neither a caller nor the business
    function changes the phase. Build it with `staging_phase` (or `phase_of`), not directly.
    `to_payload()` is the JSON object a staging notebook receives from the orchestrator; a phase
    read from a payload keeps that payload as it was given.

    Attributes:
        stage_name: The stage's `nb_name`. Read from a payload, it is the running notebook's
            name as the platform reports it, or None: what the business function was always given.
        stage_index: The stage's position in `staging_context.stages`; None when read from a
            payload, so not None exactly when the phase was built from a load entity.
    """

    stage_name: str | None
    stage_index: int | None
    # The payload's sections, in the order the orchestrator sends them; private, so the
    # constructor's shape is not the API.
    _sections: dict[str, Any] = field(repr=False, compare=False)

    def _section(self, name: str, default: Any) -> Any:
        return copy.deepcopy(self._sections.get(name, default))

    @property
    def global_context(self) -> dict[str, Any]:
        """The notebook's `global_context`: the source system and this phase's table."""
        return self._section("global_context", {})  # type: ignore[no-any-return]

    @property
    def source_system(self) -> str | None:
        """`global_context.source_system`."""
        return self._sections["global_context"].get("source_system")  # type: ignore[no-any-return]

    @property
    def phase_table_path(self) -> str:
        """This phase's own staging table, `<staging_table_path>__<nb_name>`."""
        return str(self._sections["global_context"]["staging_table_path"])

    @property
    def staging_context(self) -> dict[str, Any]:
        """This stage's own `staging_context`, `{}` when it has none."""
        return self._section("staging_context", {})  # type: ignore[no-any-return]

    @property
    def extensions_context(self) -> dict[str, Any]:
        """The load's `extensions_context`, whole, `{}` when it has none."""
        return self._section("extensions_context", {})  # type: ignore[no-any-return]

    @property
    def platform_context(self) -> dict[str, Any]:
        """The two lakehouse paths the load was given, `{}` in a payload without the section."""
        return self._section("platform_context", {})  # type: ignore[no-any-return]

    @property
    def runtime_context(self) -> dict[str, Any]:
        """The load's run identity: correlation id, pipeline and application names, serverless."""
        return self._section("runtime_context", {})  # type: ignore[no-any-return]

    @property
    def target_context(self) -> dict[str, Any]:
        """The target columns a notebook may stage: key, source system, flags, correlation id."""
        return self._section("target_context", {})  # type: ignore[no-any-return]

    @property
    def logging_context(self) -> dict[str, Any]:
        """The load's logging level and log file name, and its directory when set."""
        return self._section("logging_context", {})  # type: ignore[no-any-return]

    @property
    def hwm_context(self) -> dict[str, Any] | None:
        """The load's watermark, None when the load has none."""
        return self._section("hwm_context", None)  # type: ignore[no-any-return]

    @property
    def data_storage_path(self) -> str:
        """`platform_context.data_storage_lakehouse_path`, `""` when not given: the business
        function's first argument."""
        return str(self._sections.get("platform_context", {}).get("data_storage_lakehouse_path") or "")

    def to_payload(self) -> dict[str, Any]:
        """The JSON object the orchestrator sends this phase's notebook, keys in their order."""
        return copy.deepcopy(self._sections)

    def to_json(self) -> str:
        """`to_payload()` as the string the orchestrator passes as `stage_context_str`."""
        return json.dumps(self._sections, default=str, ensure_ascii=False)

    def call(self, create_staging_dataframe: Callable[..., Any]) -> Any:
        """Run the business function on this phase and return what it returns. Writes nothing.

        The function is called as ``(storage_path, staging_context, global_context,
        notebook_name)``; one that also declares ``hwm_context`` or ``extensions_context``,
        passable by keyword, is given that section too. The same rule the staging wrapper uses,
        so a debug run sees what a pipeline run sees. No table is dropped or written here; what
        Spark does is what the function does.
        """
        extra: dict[str, Any] = {}
        if _accepts_keyword(create_staging_dataframe, "hwm_context"):
            extra["hwm_context"] = self.hwm_context
        if _accepts_keyword(create_staging_dataframe, "extensions_context"):
            extra["extensions_context"] = self.extensions_context
        return create_staging_dataframe(
            self.data_storage_path, self.staging_context, self.global_context, self.stage_name, **extra
        )

    @classmethod
    def from_payload(cls, payload: dict[str, Any], *, notebook_name: str | None) -> StagingPhaseContext:
        """Read the payload the orchestrator built, as given; *notebook_name* is the runtime's, or None."""
        if "scd_context" in payload:
            # F259 review: read leniently, an older orchestrator's payload would hand the notebook
            # no business key and no flag columns, without a word.
            raise ValueError(
                "This staging payload carries scd_context, which an orchestrator before 0.7.0 sends; "
                "this library reads target_context. Run the staging notebook and the orchestrator "
                "on the same spark_quick_start release.")
        missing = [k for k in _PAYLOAD_KEYS if k not in payload]
        if missing:
            raise ValueError(f"Missing required context keys: {missing}")
        if not isinstance(payload["global_context"], dict) or "staging_table_path" not in payload["global_context"]:
            raise ValueError("global_context.staging_table_path is missing from the phase's context")
        return cls(stage_name=notebook_name, stage_index=None, _sections=copy.deepcopy(payload))


def phase_of(sections: _Sections, stage_index: int) -> StagingPhaseContext:
    """Build stage *stage_index*'s phase from parsed sections: the orchestrator's builder.

    Raises:
        ValueError: when *stage_index* is not a stage of the load.
    """
    staging, global_ctx = sections.staging_ctx, sections.global_ctx
    target, runtime, logging_ctx = sections.target_ctx, sections.runtime_ctx, sections.logging_ctx
    assert (staging is not None and global_ctx is not None and target is not None
            and runtime is not None and logging_ctx is not None), "the sections are parsed"
    if not 0 <= stage_index < len(staging.stages):
        raise ValueError(f"Invalid stage index: {stage_index}")
    stage = staging.stages[stage_index]
    name = stage["nb_name"]
    sections_out: dict[str, Any] = {
        "global_context": {"source_system": global_ctx.source_system,
                           "staging_table_path": f"{global_ctx.staging_table_path}__{name}"},
        "extensions_context": sections.extensions_ctx.to_dict(),
        "platform_context": sections.platform_ctx.to_dict(),
        "staging_context": copy.deepcopy(stage.get("staging_context", {})),
        "runtime_context": {
            "correlation_id": runtime.correlation_id,
            "pipeline_name": runtime.pipeline_name,
            "application_name": runtime.application_name,
            "serverless": runtime.serverless,
        },
        # The load's target_context, in its own shape (F259): the core columns a notebook may
        # stage at the top, and under properties the flag columns of a kind that writes them
        # (F253), never another kind's default.
        "target_context": {
            "kind": target.kind,
            "business_key_column": target.business_key_column,
            "source_system_column": target.source_system_column,
            "correlation_id_column": target.correlation_id_column,
            "properties": {key: getattr(target.style, key)
                           for key in ("deleted_flag_column", "current_flag_column")
                           if hasattr(target.style, key)},
        },
        "logging_context": {
            "logging_level": logging_ctx.logging_level,
            "log_file_name": logging_ctx.log_file_name,
            **({"log_file_dir": logging_ctx.log_file_dir} if logging_ctx.log_file_dir else {}),
        },
    }
    if sections.hwm_ctx is not None:
        sections_out["hwm_context"] = sections.hwm_ctx.to_dict()
    return StagingPhaseContext(stage_name=name, stage_index=stage_index, _sections=sections_out)


def _is_load_entity(data: Any) -> bool:
    """Whether the notebook's argument is the load-entity JSON rather than a phase payload.

    A load entity names its target (`global_context.target_table_path`), which a payload's
    `global_context` never holds, and lists its stages (`staging_context.stages`). The target
    alone decides, so a load entity with a stray `platform_context` is refused by `parse()`
    rather than read as a payload and written to the wrong table. The stages decide only without
    `platform_context`: a payload's `staging_context` is one stage's own settings, passed through
    unread, and may hold a key `stages` of the user's. One without either mark, such as a payload
    built by hand without `platform_context`, is a payload.
    """
    if not isinstance(data, dict):
        return False
    staging, global_context = data.get("staging_context"), data.get("global_context")
    if isinstance(global_context, dict) and "target_table_path" in global_context:
        return True
    return "platform_context" not in data and isinstance(staging, dict) and "stages" in staging


def _runtime_name(adapter: PlatformAdapter | None) -> str | None:
    """The running notebook's name, stripped, or None when the platform cannot report it."""
    name = adapter.get_current_notebook_name() if adapter is not None else None
    return name.strip() if isinstance(name, str) and name.strip() else None


def _stage_index(stages: list[dict[str, Any]], name: str | None) -> int:
    """The position of the stage named *name*, refused loudly when it is not exactly one."""
    names = [stage.get("nb_name") for stage in stages]
    if name is None:
        raise ValueError(
            "staging_phase: the platform reports no notebook name, so the stage cannot be chosen; "
            f"pass stage_name=, one of {names}."
        )
    found = [i for i, n in enumerate(names) if n == name]
    if not found:
        raise ValueError(
            f"staging_phase: notebook {name!r} is not a stage of this load; its stages are {names}. "
            "Run the notebook a stage names, or pass stage_name=."
        )
    if len(found) > 1:
        raise ValueError(
            f"staging_phase: nb_name {name!r} names more than one stage (positions {found}); "
            "each stage writes <staging_table_path>__<nb_name>, so the names must differ."
        )
    return found[0]


def staging_phase(
    stage_context_str: str,
    *,
    adapter: PlatformAdapter | None = None,
    stage_name: str | None = None,
    data_storage_path: str | None = None,
    data_eng_path: str | None = None,
    validate: bool = True,
) -> StagingPhaseContext:
    """Build the running staging notebook's phase from the JSON string it was given.

    The string is either the payload the orchestrator sends, read as it is, or the load-entity
    JSON as stored (see `_is_load_entity`), from which the phase is built here:

    - the stage is the one whose `nb_name` is ``adapter.get_current_notebook_name()``, or
      *stage_name* when given;
    - ``{DataStorageLakehouse}`` and ``{DataEngineeringLakehouse}`` are replaced by
      *data_storage_path* and *data_eng_path*; a placeholder left without its path is refused;
    - the whole load context is validated as the orchestrator would, unless *validate* is False.

    No Spark, no table and no notebook is touched.

    Args:
        stage_context_str: The notebook's one argument.
        adapter: Reports the running notebook's name.
        stage_name: The stage to build, when the runtime name is not the stage's `nb_name`.
            With a payload it must be the stage the payload was built for.
        data_storage_path: Replaces ``{DataStorageLakehouse}`` in a load-entity JSON.
        data_eng_path: Replaces ``{DataEngineeringLakehouse}`` in a load-entity JSON.
        validate: Run the load context's full validation (a load-entity JSON only).

    Raises:
        ValueError: a payload without one of its four sections, or built for another stage;
            a load entity whose stage cannot be chosen (no name, a name no stage has, a name two
            stages have), with a placeholder left, or that fails validation.
    """
    data = json.loads(stage_context_str)
    runtime_name = _runtime_name(adapter)
    if not _is_load_entity(data):
        if not isinstance(data, dict):
            raise ValueError(f"staging_phase: expected a JSON object, got {type(data).__name__}")
        phase = StagingPhaseContext.from_payload(data, notebook_name=runtime_name)
        if stage_name is not None and not phase.phase_table_path.endswith(f"__{stage_name}"):
            raise ValueError(
                f"staging_phase: stage_name {stage_name!r} was given, but this payload was built for "
                f"the stage whose table is {phase.phase_table_path!r}."
            )
        return phase

    from spark_quick_start.orchestration.context_manager import LoadContextManager

    manager = LoadContextManager(stage_context_str).parse(data_storage_path, data_eng_path)
    if validate:
        manager.validate_all()
    assert manager.staging_ctx is not None, "parse() sets staging_ctx"
    index = _stage_index(manager.staging_ctx.stages, stage_name or runtime_name)
    return phase_of(manager, index)
