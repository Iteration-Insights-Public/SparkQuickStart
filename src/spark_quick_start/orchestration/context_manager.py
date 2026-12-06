"""
context_manager.py — LoadContextManager and parse_context.

Contains: LoadContextManager (unified parser for every context section),
    load_context_from_json and load_context_of (the frozen LoadContext, built once, F255),
    ParsedSections (the shape load_context_of reads),
    parse_context (raw JSON → 6-tuple for staging notebooks).
Does NOT contain: PySpark logic, platform-specific code, Delta operations,
    or any import from spark_load_orchestration.

Usage::

    from spark_quick_start.orchestration.context_manager import LoadContextManager

    ctx = LoadContextManager(load_context_json)
    ctx.parse(data_storage_path, data_eng_path)
    ctx.validate_all()
"""
from __future__ import annotations

import json
import logging
import uuid
import warnings
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from spark_quick_start.adapters.platform_adapter import PlatformAdapter
    from spark_quick_start.orchestration.transformers.base import LoadContext

from spark_quick_start.orchestration.models import (
    DQDContext,
    ExtensionsContext,
    GlobalContext,
    HWMContext,
    LoggingContext,
    PlatformContext,
    RuntimeContext,
    SourceContext,
    StagingContext,
    TargetContext,
)
from spark_quick_start.orchestration.staging_phase import phase_of

__all__ = [
    "LoadContextManager",
    "ParsedSections",
    "load_context_from_json",
    "load_context_of",
    "parse_context",
]


class ParsedSections(Protocol):
    """The parsed sections of a load context, as a `LoadContextManager` holds them."""

    global_ctx: GlobalContext | None
    staging_ctx: StagingContext | None
    target_ctx: TargetContext | None
    runtime_ctx: RuntimeContext | None
    logging_ctx: LoggingContext | None
    hwm_ctx: HWMContext | None
    dqd_ctx: DQDContext | None
    source_ctx: SourceContext | None
    extensions_ctx: ExtensionsContext
    platform_ctx: PlatformContext


# ============================================================================
# LOAD CONTEXT MANAGER
# ============================================================================

def _substitute(raw_json: str, data_storage_path: str | None, data_eng_path: str | None) -> str:
    """Replace the two lakehouse placeholders in the JSON text, each path JSON-escaped.

    Escaped, so a path holding ``"`` or ``\\`` reads back as written rather than breaking the
    parse or turning ``\\n`` into a newline (F255). Still into the text, so every key and
    `extensions_context` sees the paths as it always has.
    """
    processed = raw_json
    for placeholder, path, parameter in (
        ("{DataStorageLakehouse}", data_storage_path, "data_storage_path"),
        ("{DataEngineeringLakehouse}", data_eng_path, "data_eng_path"),
    ):
        if path is not None:
            processed = processed.replace(placeholder, json.dumps(path)[1:-1])
        elif placeholder in processed:
            raise ValueError(
                f"the load context holds the placeholder {placeholder} and no {parameter} was "
                f"given to replace it; pass {parameter}, or write the resolved path into the JSON."
            )
    return processed


def _sections_from_json(
    raw_json: str, data_storage_path: str | None, data_eng_path: str | None,
) -> dict[str, Any]:
    """Build every section of a load context, keyed by its `LoadContextManager` attribute.

    The one place a load context is built from its JSON (F255): `LoadContextManager.parse()`
    assigns the result, and `LoadContext.from_json` goes through it. Pure: it raises before
    anything is assigned anywhere.
    """
    data = json.loads(_substitute(raw_json, data_storage_path, data_eng_path))

    # Built and checked in the order parse() always used, so a context with several faults
    # is refused for the same one as before.
    global_ctx = GlobalContext(data.get("global_context", {}))
    staging_ctx = StagingContext(data.get("staging_context", {}))
    if "scd_context" in data:
        # F259: the section was replaced, not renamed in place: refused, naming the way on.
        from spark_quick_start.orchestration.context_migration import migrate_scd_context

        try:
            with warnings.catch_warnings():  # the refusal is the message; a dropped key shows in it
                warnings.simplefilter("ignore")
                translated = json.dumps(migrate_scd_context(data["scd_context"]), sort_keys=False)
        except (TypeError, ValueError):  # not an object: refused all the same, untranslated
            translated = None
        raise ValueError(
            "scd_context was replaced by target_context in 0.7.0: 'scd_type' is now 'kind', and "
            "every setting of the kind moves under 'properties'. Rewrite the load context with "
            "spark_quick_start.orchestration.migrate_load_context"
            + (f"; this one's target_context is {translated}" if translated else "")
            + ". See docs/reference/load-context.md, 'Migrating from scd_context'."
        )
    target_ctx = TargetContext(data.get("target_context", {}))
    runtime_ctx = RuntimeContext(data.get("runtime_context", {}))
    logging_ctx = LoggingContext(data.get("logging_context", {}))

    if "dqf_context" in data:
        # F146: the DQF engine was removed. A pipeline that still sends its section is
        # refused here, naming the way on, rather than ignored like an unknown key and left
        # to fail later on missing staging stages.
        raise ValueError(
            "dqf_context: DQF was removed (backlog F146); describe the source as a "
            "dqd_context instead, see docs/reference/dqd-definition.md"
        )
    if "platform_context" in data:
        # The library fills this section from the paths the caller gave; a pipeline that
        # writes it is refused rather than overwritten, so a value there is never trusted.
        raise ValueError(
            "platform_context: the library sets this section (the two lakehouse paths the "
            "caller gave LoadOrchestrator); remove it from the load context. Your own data "
            "goes in extensions_context."
        )
    extensions_ctx = ExtensionsContext.from_raw(data.get("extensions_context", {}))

    hwm_raw = data.get("hwm_context")
    if hwm_raw is not None and not isinstance(hwm_raw, dict):
        raise ValueError(f"hwm_context must be a JSON object (dict), got {type(hwm_raw).__name__}")
    hwm_ctx = None if hwm_raw is None else HWMContext(hwm_raw)
    dqd_raw = data.get("dqd_context")
    if dqd_raw is not None and not isinstance(dqd_raw, dict):
        raise ValueError(f"dqd_context must be a JSON object (dict), got {type(dqd_raw).__name__}")
    dqd_ctx = None if dqd_raw is None else DQDContext(dqd_raw)
    source_raw = data.get("source_context")
    source_ctx = None if source_raw is None else SourceContext.from_raw(source_raw)

    return {
        "global_ctx": global_ctx,
        "staging_ctx": staging_ctx,
        "target_ctx": target_ctx,
        "runtime_ctx": runtime_ctx,
        "logging_ctx": logging_ctx,
        "extensions_ctx": extensions_ctx,
        "hwm_ctx": hwm_ctx,
        "dqd_ctx": dqd_ctx,
        "source_ctx": source_ctx,
        # The resolved paths, for the steps and for downstream notebooks
        "platform_ctx": PlatformContext(
            data_storage_lakehouse_path=data_storage_path or "",
            data_engineering_lakehouse_path=data_eng_path or "",
        ),
    }


class LoadContextManager:
    """Unified manager for every context section with placeholder resolution."""

    def __init__(self, load_context_json: str) -> None:
        self.raw_json = load_context_json
        self.global_ctx: GlobalContext | None = None
        self.staging_ctx: StagingContext | None = None
        self.target_ctx: TargetContext | None = None
        self.runtime_ctx: RuntimeContext | None = None
        self.logging_ctx: LoggingContext | None = None
        self.hwm_ctx: HWMContext | None = None
        self.dqd_ctx: DQDContext | None = None
        self.source_ctx: SourceContext | None = None
        # Never None: a load without the section has an empty one, and parse() fills both.
        self.extensions_ctx: ExtensionsContext = ExtensionsContext()
        self.platform_ctx: PlatformContext = PlatformContext()
        self._parsed = False

    def parse(self, data_storage_path: str | None = None, data_eng_path: str | None = None) -> LoadContextManager:
        """Parse JSON, replacing ``{DataStorageLakehouse}`` and ``{DataEngineeringLakehouse}``.

        A path left out (None) is for a context that holds its resolved paths: a placeholder
        still in the JSON without its path is refused, naming it (F254). An empty string is
        substituted as before. Every section is built first and assigned together, the optional
        ones reset when absent (F255): a repeated parse gives the state the JSON describes, and
        one that raises leaves the manager as it was.
        """
        for name, section in _sections_from_json(self.raw_json, data_storage_path, data_eng_path).items():
            setattr(self, name, section)
        self._parsed = True
        return self

    def load_context(self) -> LoadContext:
        """The parsed sections as the frozen `LoadContext` every pipeline step receives (F255)."""
        if not self._parsed:
            raise ValueError("Load context must be parsed before building a LoadContext")
        return load_context_of(self)

    def validate_all(self) -> None:
        """Validate all context categories. Raises ValueError on the first failure."""
        if not self._parsed:
            raise ValueError("Load context must be parsed before validation")
        self.global_ctx.validate()
        self.staging_ctx.validate(has_dqd=self.dqd_ctx is not None, has_source=self.source_ctx is not None)
        if self.source_ctx is not None:
            assert self.staging_ctx is not None, "parse() must have run — checked above"
            # A source of the user's own replaces the library's two; with either beside it,
            # which one feeds the load would depend on the code, not the context (F222).
            others = [name for name, present in (("staging_context.stages", bool(self.staging_ctx.stages)),
                                                 ("dqd_context", self.dqd_ctx is not None)) if present]
            if others:
                raise ValueError(
                    f"source_context is set alongside {' and '.join(others)}; a load context names "
                    "one source, so keep source_context or the other, not both."
                )
        assert self.global_ctx is not None, "parse() must have run — checked above"
        if self.staging_ctx.stages and not self.global_ctx.staging_table_schema:
            # Each staging notebook writes its own table, `<staging_table_path>__<nb_name>`;
            # only the schema-checked merge turns them into the table the load reads (F107).
            raise ValueError(
                "staging_context.stages is set but global_context.staging_table_schema is "
                "missing or empty: without it nothing merges the staging notebooks' tables into "
                "staging_table_path, so the load would read a table no notebook wrote. Add "
                "staging_table_schema (Spark StructType JSON) to global_context."
                + (" Or remove staging_context.stages if the source is the dqd_context."
                   if self.dqd_ctx is not None else "")
            )
        # Narrowed explicitly rather than added to mypy-baseline.txt, which is a gate file
        # on CLAUDE.md §3's floor. `target_ctx` is Optional only to describe the pre-parse
        # state — parse() always constructs it — and validate_all() already refuses to run
        # unparsed, so this branch is unreachable. Stated as an assertion rather than
        # silently skipped: skipping would make a missing target_context pass validation and
        # fail later, which is the whole defect F4 is about.
        assert self.target_ctx is not None, "parse() must have run — checked above"
        self.target_ctx.validate()
        if self.target_ctx.kind == "landing" and self.hwm_ctx is None:
            # The landing writer orders a key's rows by the watermark column (F223).
            raise ValueError(
                "target_context.kind is 'landing', which orders each key's rows by the "
                "watermark column, and the load context has no hwm_context; add one naming "
                "the column."
            )
        if not self.target_ctx.is_data_vault and self.target_ctx.kind != "landing":
            # The close-out sentinel is the open row's effective-to: at or before the load time it
            # would make every open row look closed (F106). The Data Vault styles have no sentinel.
            sentinel = self.target_ctx.default_max_timestamp_utc
            load_time = self.global_ctx.load_timestamp_utc
            if sentinel <= load_time:
                raise ValueError(
                    f"target_context.properties.default_max_timestamp {self.target_ctx.default_max_timestamp!r} is not "
                    f"after global_context.load_timestamp {self.global_ctx.load_timestamp!r}; the "
                    "sentinel marks a row as open, so it must lie after every load time. Give a "
                    "later default_max_timestamp or an earlier load_timestamp."
                )
        self.runtime_ctx.validate()
        self.logging_ctx.validate()
        if self.hwm_ctx is not None:
            self.hwm_ctx.validate()
        if self.dqd_ctx is not None:
            self.dqd_ctx.validate()
            if self.hwm_ctx is not None and self.target_ctx.load_type == "Full":
                # A DQD filters its own source by the watermark, and a Full load closes out every
                # target key the source lacks: together they would delete every key unchanged
                # since the last run, permanent SCD history (F139 review).
                raise ValueError(
                    "dqd_context with hwm_context reads only rows past the watermark, and "
                    "target_context.load_type 'Full' would then delete every other target key; "
                    "use load_type 'Incremental', or remove hwm_context"
                )
            stages = self.staging_ctx.stages if self.staging_ctx is not None else []
            if stages:
                logging.getLogger(__name__).warning(
                    "dqd_context is set alongside staging_context.stages; which one is used "
                    "depends on the source step the pipeline adds, and the other is ignored."
                )

    def build_staging_phase_context(self, stage_index: int, staging_nb_name: str) -> dict[str, Any]:
        """Return the complete context dict for one staging phase notebook.

        The payload `phase_of` builds, unchanged since before F254. *staging_nb_name* must be
        stage *stage_index*'s `nb_name`: a mismatch used to return one stage's settings with
        another's table.
        """
        if not self._parsed:
            raise ValueError("Load context must be parsed before building staging phase context")
        phase = phase_of(self, stage_index)
        if phase.stage_name != staging_nb_name:
            raise ValueError(
                f"build_staging_phase_context: staging_nb_name {staging_nb_name!r} is not the nb_name "
                f"of stage {stage_index}, {phase.stage_name!r}."
            )
        return phase.to_payload()


def load_context_of(sections: ParsedSections) -> LoadContext:
    """The `LoadContext` holding *sections*' parsed sections: the one place it is assembled (F255).

    *sections* is a parsed `LoadContextManager`, or anything with its section attributes.
    """
    # Function-local to break an import cycle: the transformers package imports the staging
    # pipeline, which imports this module.
    from spark_quick_start.orchestration.transformers.base import LoadContext

    assert (sections.global_ctx is not None and sections.staging_ctx is not None
            and sections.target_ctx is not None and sections.runtime_ctx is not None
            and sections.logging_ctx is not None), "the sections are parsed"
    return LoadContext(
        global_ctx=sections.global_ctx,
        staging_ctx=sections.staging_ctx,
        target_ctx=sections.target_ctx,
        runtime_ctx=sections.runtime_ctx,
        logging_ctx=sections.logging_ctx,
        hwm_ctx=sections.hwm_ctx,
        dqd_ctx=sections.dqd_ctx,
        extensions_ctx=sections.extensions_ctx,
        platform_ctx=sections.platform_ctx,
        source_ctx=sections.source_ctx,
    )


def load_context_from_json(
    load_context_json: str,
    *,
    data_storage_path: str | None = None,
    data_eng_path: str | None = None,
    validate: bool = True,
) -> LoadContext:
    """Build the load context from its JSON, as `LoadOrchestrator.run()` does (F255).

    The same builder as `LoadContextManager.parse()`: placeholders replaced by the paths given
    (one left out while its placeholder is in the JSON raises), then, unless *validate* is
    False, the whole context validated.

    Raises:
        ValueError: the JSON is refused by parsing or by validation.
    """
    manager = LoadContextManager(load_context_json).parse(data_storage_path, data_eng_path)
    if validate:
        manager.validate_all()
    return manager.load_context()


# ============================================================================
# CONTEXT PARSING  (used by staging notebooks)
# ============================================================================

def parse_context(
    stage_context_str: str,
    adapter: PlatformAdapter | None = None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], str, str | None]:
    """Parse and validate the staging-phase context JSON string.

    Returns:
        (global_context, staging_context, logging_context, runtime_context,
         correlation_id, current_nb_name)

    Raises:
        ValueError: if any of the four required top-level keys are missing.
    """
    current_nb_name = adapter.get_current_notebook_name() if adapter else None

    ctx = json.loads(stage_context_str)
    required = ["global_context", "staging_context", "logging_context", "runtime_context"]
    missing = [k for k in required if k not in ctx]
    if missing:
        raise ValueError(f"Missing required context keys: {missing}")

    runtime_ctx = ctx["runtime_context"]
    correlation_id = runtime_ctx.get("correlation_id") or str(uuid.uuid4())

    return (
        ctx["global_context"],
        ctx["staging_context"],
        ctx["logging_context"],
        runtime_ctx,
        correlation_id,
        current_nb_name,
    )
