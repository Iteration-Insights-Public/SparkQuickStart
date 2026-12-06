"""
models.py — Pure data types for the orchestration layer.

Contains: Constants, ErrorDetails, ExecutionMetrics, ExecutionResult,
    GlobalContext, StagingContext, TargetContext, RuntimeContext, LoggingContext, HWMContext,
    DQDContext, ExtensionsContext, PlatformContext.
Does NOT contain: PySpark logic, platform-specific code, Delta operations,
    or any import from spark_load_orchestration.

Usage::

    from spark_quick_start.orchestration.models import ExecutionResult, ExecutionMetrics
    from dataclasses import asdict

    result = ExecutionResult(status="success", has_error=False,
                             metrics=asdict(ExecutionMetrics(source_count=10)))
"""
from __future__ import annotations

import copy
import json
import re
import warnings
from collections.abc import Iterator, Mapping
from dataclasses import asdict, dataclass, field, fields
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any

from spark_quick_start.orchestration.column_policy import ColumnNamingPolicy
from spark_quick_start.orchestration.target_styles import (
    DataVaultConfig,
    LandingConfig,
    ScdConfig,
    TargetCore,
)

__all__ = [
    "Constants",
    "DQDContext",
    "ErrorDetails",
    "ExecutionMetrics",
    "ExecutionResult",
    "ExtensionsContext",
    "GlobalContext",
    "HWMContext",
    "LoggingContext",
    "PlatformContext",
    "RuntimeContext",
    "StagingContext",
    "TargetContext",
]


# ============================================================================
# CONSTANTS
# ============================================================================

_default_policy = ColumnNamingPolicy.default()


class Constants:
    """Application-wide constants for SCD load processes."""

    ANSI_ENABLED: bool = False
    PARALLEL_EXECUTION_ENABLED: int = 0
    NOTEBOOK_TIMEOUT_SECONDS: int = 90

    # SCD flag values
    FLAG_CURRENT: str = "Y"
    FLAG_INACTIVE: str = "N"
    FLAG_DELETED: str = "Y"
    FLAG_NOT_DELETED: str = "N"

    # SCD column name defaults — sourced from ColumnNamingPolicy.default() so
    # this stays in sync with the single source of truth instead of drifting
    # as an independent copy.
    COL_ROW_KEY: str = _default_policy.row_key_column
    COL_SOURCE_SYSTEM: str = _default_policy.source_system_column
    COL_DELETED_FLAG: str = _default_policy.deleted_flag_column
    COL_CURRENT_FLAG: str = _default_policy.current_flag_column
    COL_CORRELATION_ID: str = _default_policy.correlation_id_column
    COL_EFFECTIVE_FROM: str = _default_policy.effective_from_column
    COL_EFFECTIVE_TO: str = _default_policy.effective_to_column
    COL_VERSION: str = _default_policy.version_column
    COL_HASH: str = _default_policy.hash_column

    DEFAULT_MAX_TIMESTAMP: str = "2999-12-31 23:59:59.999999"
    HASH_SEPARATOR: str = "~"
    # The Data Vault styles' load-audit names and hash separator (F170). Constants, not
    # ColumnNamingPolicy fields: every policy field is read as an SCD meta column, and a Data
    # Vault name there would take a same-named SCD1 business column out of the MERGE's update set.
    DV_LOAD_TS_COLUMN: str = "LoadTS"
    DV_LOAD_END_TS_COLUMN: str = "LoadEndTS"
    DV_HASH_SEPARATOR: str = "||"  # sealed on the table, so one value
    # The token a hash puts where a value is NULL: the SCD detector's default and the Data Vault
    # hash diff's, one value because both are sealed or compared across runs (F158).
    HASH_NULL_TOKEN: str = "<NULL>"
    # The Data Vault hash diff's algorithms, sha256 the default (F156, F158).
    DV_HASH_ALGORITHMS: tuple[str, ...] = ("sha256", "md5")

    # Technical columns injected by the orchestration layer (excluded from schema comparison)
    EXCLUDE_COLUMNS: tuple[str, ...] = ("NotebookName",)


# ============================================================================
# MODELS
# ============================================================================

@dataclass
class ErrorDetails:
    """Structured error information.

    The one source of the ``error_details`` shape on ``ExecutionResult`` (F114): every
    producer builds an instance and stores ``to_dict()``. ``ExecutionResult.error_details``
    stays a plain ``dict`` so the JSON a calling pipeline receives is unchanged.
    """
    error_type: str
    error_message: str
    traceback: str | None = None
    context: dict[str, Any] | None = None

    @classmethod
    def from_exception(cls, exc: BaseException, traceback_text: str | None = None) -> ErrorDetails:
        """Describe *exc*: its class name and ``str()``, plus the formatted traceback the
        caller already holds (``traceback.format_exc()``), or ``None`` when it has none."""
        return cls(error_type=type(exc).__name__, error_message=str(exc), traceback=traceback_text)

    def to_dict(self) -> dict[str, Any]:
        """The ``error_details`` dict: ``error_type``, ``error_message`` and ``traceback``,
        plus ``context`` only when it is set. ``context`` is left out when ``None`` because
        the dicts pipelines already receive have never carried the key."""
        out: dict[str, Any] = {
            "error_type": self.error_type,
            "error_message": self.error_message,
            "traceback": self.traceback,
        }
        if self.context is not None:
            out["context"] = self.context
        return out


@dataclass
class ExecutionMetrics:
    """Metrics captured during execution.

    source_count / target_count: row counts for the pipeline's data-acquisition
        step. On this dataclass they're always plain ``int`` (0 when not
        applicable/not computed — see below), but the two source types this
        library supports produce them very differently:

        - StagingTransformer (the normal path): both are read for free from
          the staging write's own Delta commit metadata
          (``operationMetrics['numOutputRows']``, the same mechanism
          ``NativeSCDAppendOnlyTransformer``'s raw-append WRITE path uses) —
          no extra ``.count()``, always populated, no configuration needed.
          See ``delta_utils.write_staging_data``.
        - DQDTransformer (F144): counted in the aggregation it already runs for
          the ``hwm_context`` watermark's ``max`` — no added action — and
          mirrored to ``target_count``. Without ``hwm_context`` there is no
          aggregation, nothing is counted, and both show as ``0`` here, whatever
          ``verbose`` is.

        Both come from ``SourceMetricsProvider`` — LoadOrchestrator.run()
        scans the registered source transformer for it the same way it does
        for ``HWMProvider``.
    inserted_count / updated_count: set by LoadOrchestrator.run()'s harvest from the
        ``SCDMetricsProvider`` writer that ran (its own Delta commit metrics); 0 when no
        writer ran.
    hwm_value_before / hwm_value_after: set by LoadOrchestrator.run()'s harvest from an
        ``HWMProvider`` (see its docstring for which one wins), so their meaning follows
        the step that reported:

        - With ``hwm_context``: the source watermark on ``hwm_column_name`` —
          before is the incoming ``hwm_value``, after the max over the rows staged or
          read (before again when there were none).
        - Otherwise, an SCD writer: max effective-from in the target read immediately
          before and after the write. None if not read (first load before the table
          exists, or a read that failed). "" means the table was empty.
        - Otherwise, a Data Vault writer: this run's ``LoadTS`` as after, no before.
        - No provider at all: both read once from the target table after the run.

        With ``hwm_context`` and no step reporting for ``hwm_column_name``, both are the
        target's latest ``target_hwm_column``, or the incoming ``hwm_value`` when the target
        lacks it: never another column's value, such as a load time (F252).
    hwm_column: the column ``hwm_value_before`` and ``hwm_value_after`` are values of:
        ``hwm_column_name`` with ``hwm_context``, the reporting writer's column without it;
        None when no watermark was taken (F252).
    """
    source_count: int = 0
    target_count: int = 0
    inserted_count: int = 0
    updated_count: int = 0
    duration_seconds: float = 0.0
    start_time: str = ""
    end_time: str = ""
    hwm_value_before: str | None = None
    hwm_value_after: str | None = None
    hwm_column: str | None = None


@dataclass
class ExecutionResult:
    """Standardized result returned by staging notebooks via notebook.exit()."""
    status: str          # "success" | "error" | "warning"
    has_error: bool
    error_details: dict[str, Any] | None = None
    metrics: dict[str, Any] | None = None
    logs: str = ""
    correlation_id: str = ""
    early_exit: bool = False
    early_exit_reason: str = ""
    # Per-transformer StageMetrics captured during run(). After a JSON round-trip
    # via to_json()/from_json(), each entry is a plain dict rather than a
    # StageMetrics instance — from_json() does not reconstruct nested dataclasses.
    stages: list[Any] = field(default_factory=list)

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, json_str: str) -> ExecutionResult:
        data = json.loads(json_str)
        known = {k for k in data if k in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: data[k] for k in known})

    def _repr_markdown_(self) -> str:
        """Render a human-friendly Markdown summary for Fabric/Databricks notebooks."""
        status_icon = {"success": "✅", "error": "❌", "warning": "⚠️"}.get(self.status, "ℹ️")
        lines = [
            f"## {status_icon} ExecutionResult — `{self.status}`",
            "",
        ]

        if self.early_exit:
            lines += [f"> **Early exit:** {self.early_exit_reason}", ""]

        if self.error_details:
            lines += [f"> **Error:** {self.error_details}", ""]

        if self.metrics:
            m = self.metrics
            lines += [
                "### Metrics",
                "| metric | value |",
                "| ------ | ----- |",
            ]
            key_order = [
                "source_count", "target_count", "inserted_count", "updated_count",
                "duration_seconds", "start_time", "end_time",
                "hwm_value_before", "hwm_value_after", "hwm_column",
            ]
            shown = {k: m[k] for k in key_order if k in m}
            shown.update({k: v for k, v in m.items() if k not in shown})
            for k, v in shown.items():
                lines.append(f"| `{k}` | {v} |")
            lines.append("")

        if self.logs:
            try:
                log_data = json.loads(self.logs)
            except (json.JSONDecodeError, TypeError):
                log_data = None

            if log_data:
                lines += ["### Logs", ""]
                for k in ("run_id", "base_name", "success"):
                    if k in log_data:
                        lines.append(f"- **{k}:** `{log_data[k]}`")
                if "stderr_tail" in log_data:
                    lines += [
                        "",
                        "<details><summary>stderr tail</summary>",
                        "",
                        "```",
                        log_data["stderr_tail"].strip(),
                        "```",
                        "</details>",
                    ]
                if "stdout_tail" in log_data:
                    lines += [
                        "",
                        "<details><summary>stdout tail</summary>",
                        "",
                        "```",
                        log_data["stdout_tail"].strip(),
                        "```",
                        "</details>",
                    ]

        if self.correlation_id:
            lines += ["", f"*correlation_id: `{self.correlation_id}`*"]

        return "\n".join(lines)

    def __repr__(self) -> str:
        m = self.metrics or {}
        early = f", early_exit={self.early_exit_reason!r}" if self.early_exit else ""
        return (
            f"ExecutionResult(status={self.status!r}, "
            f"inserted={m.get('inserted_count', '?')}, "
            f"updated={m.get('updated_count', '?')}, "
            f"source={m.get('source_count', '?')}, "
            f"duration={m.get('duration_seconds', '?')}s"
            f"{early}, "
            f"correlation_id={self.correlation_id!r})"
        )


# ============================================================================
# CONTEXT CLASSES
# ============================================================================

_ID_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")
_DATE_ONLY = re.compile(r"^\d{4}-?\d{2}-?\d{2}$")


def _parse_utc_instant(raw: Any, field: str, *, naive_is_utc: bool) -> datetime:
    """Read a context value as one instant, in UTC (F106). Pure; no clock, no Spark.

    Accepts what ``datetime.fromisoformat`` reads on Python 3.11: ``Z`` or a numeric offset, a
    ``T`` or a space between date and time, and up to any number of fractional digits (the
    seven ADF and Fabric ``utcNow()`` writes are cut to microseconds).

    Args:
        raw: the value as given in the load context.
        field: the dotted name quoted in the error, e.g. ``global_context.load_timestamp``.
        naive_is_utc: read a value with no offset as UTC (``default_max_timestamp``, whose shipped
            default is naive); otherwise refuse it, so a load time never depends on the session's
            time zone.

    Raises:
        ValueError: naming the field and value, for a non-string, a date with no time, an
            unreadable value, or (unless *naive_is_utc*) a value with no offset.
    """
    if not isinstance(raw, str):
        raise ValueError(
            f"{field} is {raw!r} ({type(raw).__name__}); it must be an ISO 8601 string, "
            "e.g. '2026-10-03T12:00:00.000000Z'."
        )
    text = raw.strip()
    if _DATE_ONLY.fullmatch(text):
        raise ValueError(
            f"{field} is {raw!r}, a date with no time; give an instant, "
            "e.g. '2026-10-03T00:00:00Z'."
        )
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise ValueError(
            f"{field} is {raw!r}, which is not an ISO 8601 date and time, "
            "e.g. '2026-10-03T12:00:00.000000Z'."
        ) from None
    if parsed.tzinfo is None:
        if not naive_is_utc:
            raise ValueError(
                f"{field} is {raw!r}, which has no UTC offset, so it names a different instant "
                "in each time zone. Add Z or +00:00, e.g. "
                f"{text.replace(' ', 'T')!r}+00:00 if it is UTC."
            )
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


_READ_ONLY = (
    "the load context is read-only once built (F256); take a mutable copy with copy.deepcopy()"
)
# A section's own attributes: a deep copy of a section is sealed too, so the way on is a new one.
_READ_ONLY_SECTION = "the load context is read-only once built (F256); build another from its JSON"
_READ_ONLY_MAPPING = (
    "the load context is read-only once built (F256); to_dict() gives a mutable copy"
)


class _ReadOnlyDict(dict):  # type: ignore[type-arg]
    """A ``dict`` nothing can change (F256): still a ``dict`` to ``isinstance``, JSON and ``==``.

    ``copy.copy`` and ``copy.deepcopy`` return a plain, mutable ``dict``: a copy is its taker's.
    """

    __slots__ = ()

    def _refuse(self, *args: Any, **kwargs: Any) -> Any:
        raise TypeError(_READ_ONLY)

    __setitem__ = __delitem__ = __ior__ = _refuse
    clear = pop = popitem = setdefault = update = _refuse

    def __copy__(self) -> dict[str, Any]:
        return dict(self)

    def __deepcopy__(self, memo: dict[int, Any]) -> dict[str, Any]:
        return {copy.deepcopy(k, memo): copy.deepcopy(v, memo) for k, v in self.items()}

    def __reduce__(self) -> tuple[Any, ...]:
        return (_ReadOnlyDict, (dict(self),))


class _ReadOnlyList(list):  # type: ignore[type-arg]
    """A ``list`` nothing can change (F256): still a ``list`` to ``isinstance``, JSON and ``==``.

    ``copy.copy`` and ``copy.deepcopy`` return a plain, mutable ``list``.
    """

    __slots__ = ()

    def _refuse(self, *args: Any, **kwargs: Any) -> Any:
        raise TypeError(_READ_ONLY)

    __setitem__ = __delitem__ = __iadd__ = __imul__ = _refuse
    append = extend = insert = remove = pop = clear = sort = reverse = _refuse

    def __copy__(self) -> list[Any]:
        return list(self)

    def __deepcopy__(self, memo: dict[int, Any]) -> list[Any]:
        return [copy.deepcopy(v, memo) for v in self]

    def __reduce__(self) -> tuple[Any, ...]:
        return (_ReadOnlyList, (list(self),))


def _freeze(value: Any) -> Any:
    """*value* with every ``dict`` and ``list`` in it, at any depth, made read-only (F256)."""
    if isinstance(value, dict):
        return _ReadOnlyDict({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return _ReadOnlyList(_freeze(v) for v in value)
    return value


class _ReadOnlySection:
    """A load-context section whose attributes cannot change once its constructor has sealed it.

    Validation runs once per run, on the section as built; a change after it would skip every
    check (F256). Each section's ``__init__`` ends with ``self._seal()``.
    """

    def _seal(self) -> None:
        object.__setattr__(self, "_sealed", True)

    def __setattr__(self, name: str, value: Any) -> None:
        if "_sealed" in self.__dict__:
            raise AttributeError(f"{type(self).__name__}.{name}: {_READ_ONLY_SECTION}")
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if "_sealed" in self.__dict__:
            raise AttributeError(f"{type(self).__name__}.{name}: {_READ_ONLY_SECTION}")
        object.__delattr__(self, name)


class GlobalContext(_ReadOnlySection):
    """Business domain parameters — what entity to load and where.

    ``id`` identifies the load: required, non-empty, letters, digits and underscores only, and
    unique, ignoring case, among load contexts that share a staging_table_path; two concurrent runs of one context still share scratch tables (F129). It is part of every scratch table's name
    (``{staging_table_path}_{id}_{stage_index}_{name}``), lower-cased there, because it becomes
    a Delta path or a Unity Catalog name, which UC and Hive compare ignoring case.

    Note: ``parallel_execution_enabled`` moved to ``RuntimeContext`` in v0.3.
    Supplying it here raises ``ValueError`` with a migration message.

    Any other key outside ``_RESERVED`` raises ``ValueError`` too, naming the key, the accepted
    keys and ``extensions_context``, where the user's own data goes. A misspelt key is therefore
    an error, not a value the load silently never reads. ``hwm_context`` and ``dqd_context`` are
    strict too; every other section ignores a key it does not read.
    """

    _RESERVED: frozenset = frozenset({
        "id", "entity_name", "source_system", "target_table_path", "staging_table_path",
        "staging_table_schema",
        "load_timestamp", "notebook_timeout_seconds",
    })

    def __init__(self, data: dict[str, Any]) -> None:
        if "parallel_execution_enabled" in data:
            raise ValueError(
                "GlobalContext: 'parallel_execution_enabled' has moved to runtime_context. "
                "Update your load_context JSON to place this field under 'runtime_context'."
            )
        unknown = sorted(k for k in data if k not in self._RESERVED)
        if unknown:
            raise ValueError(
                f"global_context: unknown key(s) {', '.join(repr(k) for k in unknown)}; it accepts "
                f"{', '.join(sorted(self._RESERVED))}. Put your own data in extensions_context; "
                "the lakehouse paths are set by the library in platform_context."
            )
        self.id: str = data.get("id", "")
        self.entity_name: str = data.get("entity_name", "")
        self.source_system: str | None = data.get("source_system")
        self.target_table_path: str | None = data.get("target_table_path")
        self.staging_table_path: str | None = data.get("staging_table_path")
        self.staging_table_schema: dict[str, Any] = _freeze(data.get("staging_table_schema", {}))
        self.notebook_timeout_seconds: int = int(
            data.get("notebook_timeout_seconds", Constants.NOTEBOOK_TIMEOUT_SECONDS)
        )
        self.load_timestamp: str = data.get(
            "load_timestamp",
            datetime.now(UTC).isoformat(timespec="microseconds"),
        )
        self._seal()

    def validate(self) -> None:
        required = {
            "id": self.id,
            "entity_name": self.entity_name,
            "source_system": self.source_system,
            "target_table_path": self.target_table_path,
            "staging_table_path": self.staging_table_path,
        }
        missing = [k for k, v in required.items() if not v or (isinstance(v, str) and not v.strip())]
        if missing:
            raise ValueError(f"Missing required global_context parameters: {', '.join(missing)}")
        _ = self.load_timestamp_utc  # refuses an unreadable value here, before any Spark work (F106)
        if not isinstance(self.id, str) or not _ID_PATTERN.fullmatch(self.id):
            raise ValueError(
                f"global_context.id is {self.id!r}; it must be a string of letters, digits and "
                "underscores only (^[A-Za-z0-9_]+$), because it becomes part of the scratch "
                "tables' Delta path or Unity Catalog name"
            )

    @property
    def load_timestamp_utc(self) -> datetime:
        """The run's load time T as a timezone-aware UTC ``datetime`` (F106).

        ``load_timestamp`` is the string given, or the instant the context was built, with
        microseconds. It must carry an offset (``Z`` or ``+00:00``): a naive value would mean
        a different instant in each session time zone.

        Raises:
            ValueError: if the value is not a string, is a date with no time, is not ISO 8601,
                or has no offset.
        """
        return _parse_utc_instant(self.load_timestamp, "global_context.load_timestamp", naive_is_utc=False)


class ExtensionsContext:
    """The user's own data in the load context: policies, rules and parameters for custom
    transformers and pipeline control. The library never interprets it.

    Built from the ``extensions_context`` section, a JSON object whose values are any JSON. It
    reads like a read-only mapping over a deep copy, so changing the parsed JSON afterwards does
    not reach it and an assignment to it raises ``TypeError``, at any depth: a ``dict`` or
    ``list`` nested inside a value is read-only too (F256). ``to_dict()`` is a mutable copy.

    By convention, not enforced, a step namespaces its top-level keys, such as
    ``"acme.quality"``, so two teams' steps do not collide.
    """

    __slots__ = ("_data",)
    _data: Mapping[str, Any]

    def __init__(self, data: Mapping[str, Any] | None = None) -> None:
        object.__setattr__(self, "_data", MappingProxyType(_freeze(copy.deepcopy(dict(data or {})))))

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__}.{name}: {_READ_ONLY_MAPPING}")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"{type(self).__name__}.{name}: {_READ_ONLY_MAPPING}")

    @classmethod
    def from_raw(cls, raw: Any) -> ExtensionsContext:
        """Build from the parsed section, refusing anything that is not a JSON object.

        Raises:
            ValueError: if *raw* is not a ``dict``.
        """
        if not isinstance(raw, dict):
            raise ValueError(
                f"extensions_context must be a JSON object (dict), got {type(raw).__name__}"
            )
        return cls(raw)

    def get(self, key: str, default: Any = None) -> Any:
        """The value for *key*, or *default* when the section has none."""
        return self._data.get(key, default)

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def to_dict(self) -> dict[str, Any]:
        """A deep copy of the section, as a staging notebook receives it."""
        return copy.deepcopy(dict(self._data))

    def __reduce__(self) -> tuple[Any, ...]:
        # A MappingProxyType cannot be pickled or deep-copied; rebuild from the data instead.
        return (ExtensionsContext, (self.to_dict(),))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ExtensionsContext) and dict(self._data) == dict(other._data)

    __hash__ = None  # type: ignore[assignment]  # holds mutable data, like a dict

    def __repr__(self) -> str:
        return f"ExtensionsContext({dict(self._data)!r})"


class SourceContext(ExtensionsContext):
    """The configuration of a source step the library does not ship (F222).

    Built from the ``source_context`` section: a JSON object whose one required key, ``kind``,
    is a non-empty string naming the source, such as ``"business_central"``. The top level is the
    library's; the step's own keys go under ``properties``, which the library never reads, and the
    step checks them itself, before it calls anything (F233). A key beside ``kind`` is still
    accepted and handed to the step, since refusing it would break a load context the library
    accepted, but a later release may claim its name. It reads like ``ExtensionsContext``: a
    read-only mapping over a deep copy.

    A load context names one kind of source: ``staging_context.stages``, ``dqd_context`` or
    ``source_context`` (``LoadContextManager.validate_all``). A source step that declares
    ``source_kind`` is refused at composition unless this section's ``kind`` equals it.
    """

    __slots__ = ()

    def __init__(self, data: Mapping[str, Any] | None = None) -> None:
        kind = (data or {}).get("kind")
        if not isinstance(kind, str) or not kind.strip():
            raise ValueError(
                f"source_context.kind must be a non-empty string naming the source, got {kind!r}"
            )
        super().__init__(data)

    @classmethod
    def from_raw(cls, raw: Any) -> SourceContext:
        """Build from the parsed section, refusing anything that is not a JSON object.

        Raises:
            ValueError: if *raw* is not a ``dict``, or its ``kind`` is missing, empty or not a
                string.
        """
        if not isinstance(raw, dict):
            raise ValueError(
                f"source_context must be a JSON object (dict), got {type(raw).__name__}"
            )
        return cls(raw)

    @property
    def kind(self) -> str:
        """The source's name, as the source step's ``source_kind`` declares it."""
        return str(self._data["kind"])

    def __reduce__(self) -> tuple[Any, ...]:
        return (SourceContext, (self.to_dict(),))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SourceContext) and dict(self._data) == dict(other._data)

    __hash__ = None

    def __repr__(self) -> str:
        return f"SourceContext({dict(self._data)!r})"


@dataclass(frozen=True)
class PlatformContext:
    """What the library knows about where it runs, filled by it and never by the user.

    A load context JSON that carries ``platform_context`` is refused. Staging notebooks receive
    it as their own ``platform_context`` section.

    Attributes:
        data_storage_lakehouse_path: The data storage lakehouse path the caller gave
            ``LoadOrchestrator``, after which ``{DataStorageLakehouse}`` is substituted.
        data_engineering_lakehouse_path: The data engineering lakehouse path, likewise.
    """

    data_storage_lakehouse_path: str = ""
    data_engineering_lakehouse_path: str = ""

    def to_dict(self) -> dict[str, str]:
        """Both paths, as a staging notebook receives them."""
        return asdict(self)


class StagingContext(_ReadOnlySection):
    """Multi-phase staging orchestration — list of notebooks to execute."""

    def __init__(self, data: dict[str, Any]) -> None:
        self.stages: list[dict[str, Any]] = _freeze(data.get("stages", []))
        self._seal()

    def validate(self, *, has_dqd: bool = False, has_source: bool = False) -> None:
        if not self.stages:
            if not (has_dqd or has_source):
                raise ValueError(
                    "the load context names no source: give staging_context.stages (staging "
                    "notebooks), a dqd_context (a declared query) or a source_context (a source "
                    "step of your own)."
                )
            return
        for idx, stage in enumerate(self.stages):
            if not stage.get("nb_name"):
                raise ValueError(f"staging_context.stages[{idx}] missing required 'nb_name'")
            path_override = stage.get("path")
            if path_override is not None and not str(path_override).strip():
                raise ValueError(
                    f"staging_context.stages[{idx}] 'path' is present but blank. "
                    "Provide a valid path suffix or remove the key entirely."
                )


_VALID_SCD_TYPES = frozenset({"scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing"})
# A landing table holds the latest state of each key, no history (F223). It takes the business
# key and the load-time column, a Data Vault key otherwise; every other style's key is refused.
_LANDING = "landing"
_SCD_KINDS = frozenset({"scd1", "scd2"})
_LANDING_KEYS = frozenset({"scd_type", "business_key_column", *(f.name for f in fields(LandingConfig))})
# The Data Vault styles (F156; the accepted design of 2026-10-01); dv_link since F167.
_DATA_VAULT_TYPES = frozenset({"dv_hub", "dv_satellite", "dv_link"})
_HASH_ALGORITHMS = Constants.DV_HASH_ALGORITHMS
# Keys of one Data Vault style, refused under every other (F167, the link design of 2026-10-01).
_DV_LINK_ONLY_KEYS = ("link_hub_key_columns",)
# Keys that belong to one style; set under the other, each is refused rather than ignored. Each
# style's keys are its config's fields (F251): a field added to a config is a key of its style.
_SCD_FIELDS = tuple(f.name for f in fields(ScdConfig))
_DATA_VAULT_FIELDS = tuple(f.name for f in fields(DataVaultConfig))
_SCD_ONLY_KEYS = tuple(k for k in _SCD_FIELDS if k not in _DATA_VAULT_FIELDS)
_DATA_VAULT_ONLY_KEYS = tuple(k for k in _DATA_VAULT_FIELDS
                              if k not in _SCD_FIELDS and k not in _DV_LINK_ONLY_KEYS)
# Every key some style reads. One that is none of them is accepted with a warning (F251): it has
# no effect, and refusing it would fail a load context that loads today.
_KNOWN_KEYS = frozenset({"scd_type", *(f.name for f in fields(TargetCore)), *_SCD_FIELDS, *_DATA_VAULT_FIELDS})
# The attributes of TargetContext that belong to a style, by the styles that own them. Reading one
# or setting one under another style raises (F253); the core's attributes are every style's.
_OWN_FIELDS: dict[str, frozenset[str]] = {
    **dict.fromkeys(("scd1", "scd2"), frozenset({*_SCD_FIELDS, "default_max_timestamp_utc"})),
    **dict.fromkeys(_DATA_VAULT_TYPES, frozenset(_DATA_VAULT_FIELDS)),
    _LANDING: frozenset(f.name for f in fields(LandingConfig)),
}
_STYLE_FIELDS = frozenset().union(*_OWN_FIELDS.values())
_VALID_LOAD_TYPES = frozenset({"Full", "Incremental"})


def _path(key: str) -> str:
    """Where *key* is written in the load context: at the top of target_context or under properties."""
    core = {f.name for f in fields(TargetCore)} - {"kind"}
    return f"target_context.{key}" if key in core else f"target_context.properties.{key}"


def _foreign_field_message(name: str, scd_type: Any) -> str:
    """The refusal of TargetContext's field *name* under kind *scd_type*, which does not use it (F253)."""
    return (
        f"TargetContext.{name} is not a setting of kind {scd_type!r}, which does not use it; "
        "read the load's own settings through scd_config(), data_vault_config() or "
        "landing_config() (F253)."
    )


class _TargetSettings:
    """The settings of a load's target, parsed from their flat form: the parser behind TargetContext.

    Private since F259: a load context names its target in ``target_context``, which
    ``TargetContext`` checks for shape and flattens into this. Formerly ``TargetContext``, read from
    ``scd_context``; its defaults, ``null``-as-not-given and validation are unchanged.

    Meta column names resolve in order: per-column JSON key > ``policy`` > the style's policy,
    ``ColumnNamingPolicy.default()`` for ``scd1``/``scd2`` and ``ColumnNamingPolicy.data_vault()``
    for the Data Vault styles (F156). Non-naming fields (flags, timestamps, load_type, scd_type)
    continue to default to ``Constants``; under a Data Vault style ``hash_separator`` defaults to
    ``||``.
    """

    def __init__(self, data: dict[str, Any], policy: ColumnNamingPolicy | None = None) -> None:
        # A key counts as given only with a value: a template writing `null` sets nothing (F156).
        self._given_keys: frozenset[str] = frozenset(k for k, v in data.items() if v is not None)
        data_vault = data.get("scd_type") in _DATA_VAULT_TYPES
        _pol = policy or (ColumnNamingPolicy.data_vault() if data_vault else ColumnNamingPolicy.default())

        bk = data.get("business_key_column", "")
        if not bk or not bk.strip():
            raise ValueError("target_context requires 'business_key_column'")
        self.business_key_column: str = bk

        # Meta column names — resolution order: per-column JSON override > policy > default()
        self.row_key_column: str = data.get("row_key_column", _pol.row_key_column)
        self.hash_column: str = data.get("hash_column", _pol.hash_column)
        self.version_column: str = data.get("version_column", _pol.version_column)
        self.effective_from_column: str = data.get("effective_from_column", _pol.effective_from_column)
        self.effective_to_column: str = data.get("effective_to_column", _pol.effective_to_column)
        self.current_flag_column: str = data.get("current_flag_column", _pol.current_flag_column)
        self.deleted_flag_column: str = data.get("deleted_flag_column", _pol.deleted_flag_column)
        self.source_system_column: str = data.get("source_system_column", _pol.source_system_column)
        self.correlation_id_column: str = data.get("correlation_id_column", _pol.correlation_id_column)

        # Non-naming attrs (unchanged)
        # `null` is "not given" here, as for every key of this class; an empty string is kept, for validate().
        _dmt = data.get("default_max_timestamp")
        self.default_max_timestamp: str = Constants.DEFAULT_MAX_TIMESTAMP if _dmt is None else _dmt
        # Two vocabularies (F106). Written, and compared with the target's flag: the current-row
        # pair and the deleted pair. Read from the source: `source_deleted_flag_value`, what the
        # delete signal is compared with, which is the resolved `deleted_flag_value` unless given.
        # `null` is "not given", as for every key of this class; anything else is kept for validate().
        def _flag(key: str, default: str) -> Any:
            value = data.get(key)
            return default if value is None else value

        self.current_flag_value: str = _flag("current_flag_value", Constants.FLAG_CURRENT)
        self.inactive_flag_value: str = _flag("inactive_flag_value", Constants.FLAG_INACTIVE)
        self.deleted_flag_value: str = _flag("deleted_flag_value", Constants.FLAG_DELETED)
        self.not_deleted_flag_value: str = _flag("not_deleted_flag_value", Constants.FLAG_NOT_DELETED)
        self.source_deleted_flag_value: str = _flag("source_deleted_flag_value", self.deleted_flag_value)
        _sep = data.get("hash_separator")  # `null` is "not given" here too (F156)
        self.hash_separator: str = (Constants.DV_HASH_SEPARATOR if data_vault else Constants.HASH_SEPARATOR) if _sep is None else _sep
        self.load_type: str = data.get("load_type", "Incremental")
        # The load's kind; `kind` reads it. Private since F259: one public name for one value.
        self._kind: str = data.get("scd_type", "scd2")
        self.source_system_from_source: bool = bool(data.get("source_system_from_source", False))
        self.source_deleted_flag_column: str | None = data.get("source_deleted_flag_column") or None
        self.exclude_from_hash: list[str] = _freeze(list(data.get("exclude_from_hash") or []))
        self.scd_row_hashing: bool = bool(data.get("scd_row_hashing", False))

        # Data Vault only (F156): the hash diff's algorithm and the load-audit columns.
        # `null` means "not given" and takes the default; an empty string is kept, for validate().
        def _given(key: str, default: str) -> str:
            value = data.get(key)
            return default if value is None else value

        self.hash_algorithm: str = _given("hash_algorithm", "sha256")
        self.load_ts_column: str = _given("load_ts_column", Constants.DV_LOAD_TS_COLUMN)
        self.load_end_ts_column: str = _given("load_end_ts_column", Constants.DV_LOAD_END_TS_COLUMN)
        self.pipeline_run_id_column: str | None = data.get("pipeline_run_id_column") or None
        # dv_link only (F167): the staged columns holding each connected hub's hash key.
        # Kept as given, not passed through list(): a string would split into characters.
        self.link_hub_key_columns: list[str] = _freeze(data.get("link_hub_key_columns") or [])
        # The typed views, built once: nothing below changes (F256).
        self._views = (self._build_core(), self._build_style())
        # From here on, another style's field cannot be read, and no field can be set (F253, F256).
        self._built = True

    @property
    def kind(self) -> str:
        """The target's kind: one of scd1, scd2, dv_hub, dv_satellite, dv_link, landing."""
        return str(self._kind)

    @property
    def is_data_vault(self) -> bool:
        """True under `dv_hub`, `dv_satellite` or `dv_link` (F156)."""
        return self._kind in _DATA_VAULT_TYPES

    def was_given(self, key: str) -> bool:
        """Whether the load context gave *key* a value; `null` and an absent key are both "not given"."""
        return key in self._given_keys

    def __getattribute__(self, name: str) -> Any:
        """Every attribute as stored, except one of another style, which raises (F253).

        A field of another style, such as ``version_column`` under ``dv_satellite``, would answer
        with a default name the load never writes, so reading it raises ``AttributeError``
        (until F253, a ``DeprecationWarning``, F251). Read the load's own settings through
        ``scd_config()``, ``data_vault_config()`` or ``landing_config()``. The library's own
        reads across styles, in ``validate()``, go through ``_read``.
        """
        if name in _STYLE_FIELDS:
            state = object.__getattribute__(self, "__dict__")
            if "_built" in state and name not in _OWN_FIELDS.get(state["_kind"], _STYLE_FIELDS):
                raise AttributeError(_foreign_field_message(name, state["_kind"]))
        return object.__getattribute__(self, name)

    def __setattr__(self, name: str, value: Any) -> None:
        """Set an attribute while the constructor runs; once built, every assignment raises.

        A field of another style is refused with its own message (F253): no step of the load
        would read it. Any other is refused because the section is read-only (F256).
        """
        state = self.__dict__
        if "_built" in state:
            if name in _STYLE_FIELDS and name not in _OWN_FIELDS.get(state["_kind"], _STYLE_FIELDS):
                raise AttributeError(_foreign_field_message(name, state["_kind"]))
            raise AttributeError(f"TargetContext.{name}: {_READ_ONLY_SECTION}")
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"TargetContext.{name}: {_READ_ONLY_SECTION}")

    def _read(self, name: str) -> Any:
        """*name*'s value under any style, for ``validate()``'s own reads across styles (F251, F253).

        Explicit at each read rather than a flag on the instance, which two threads validating
        one context could race on.
        """
        return object.__getattribute__(self, name)

    # Typed views (F249), built once by the constructor: the section is read-only (F256).
    @property
    def core(self) -> TargetCore:
        """The settings every style shares, as a ``TargetCore`` (F249)."""
        return self._views[0]

    @property
    def style(self) -> ScdConfig | DataVaultConfig | LandingConfig:
        """The settings of the load's own style, and only those (F249)."""
        return self._views[1]

    def _build_core(self) -> TargetCore:
        return TargetCore(
            kind=self._kind,
            business_key_column=self.business_key_column,
            source_system_column=self.source_system_column,
            correlation_id_column=self.correlation_id_column,
            load_type=self.load_type,
            source_system_from_source=self.source_system_from_source,
        )

    def _build_style(self) -> ScdConfig | DataVaultConfig | LandingConfig:
        if self._kind == _LANDING:
            return LandingConfig(load_ts_column=self.load_ts_column)
        if self.is_data_vault:
            return DataVaultConfig(
                row_key_column=self.row_key_column,
                hash_column=self.hash_column,
                deleted_flag_column=self.deleted_flag_column,
                deleted_flag_value=self.deleted_flag_value,
                not_deleted_flag_value=self.not_deleted_flag_value,
                source_deleted_flag_value=self.source_deleted_flag_value,
                source_deleted_flag_column=self.source_deleted_flag_column,
                hash_separator=self.hash_separator,
                exclude_from_hash=tuple(self.exclude_from_hash),
                hash_algorithm=self.hash_algorithm,
                load_ts_column=self.load_ts_column,
                load_end_ts_column=self.load_end_ts_column,
                pipeline_run_id_column=self.pipeline_run_id_column,
                # Only a list becomes the view's tuple: anything else is validate()'s to refuse,
                # by name, not the constructor's to fail on (F256 review).
                link_hub_key_columns=(tuple(self.link_hub_key_columns)
                                      if isinstance(self.link_hub_key_columns, list) else ()),
            )
        return ScdConfig(
            row_key_column=self.row_key_column,
            hash_column=self.hash_column,
            version_column=self.version_column,
            effective_from_column=self.effective_from_column,
            effective_to_column=self.effective_to_column,
            current_flag_column=self.current_flag_column,
            deleted_flag_column=self.deleted_flag_column,
            current_flag_value=self.current_flag_value,
            inactive_flag_value=self.inactive_flag_value,
            deleted_flag_value=self.deleted_flag_value,
            not_deleted_flag_value=self.not_deleted_flag_value,
            source_deleted_flag_value=self.source_deleted_flag_value,
            source_deleted_flag_column=self.source_deleted_flag_column,
            default_max_timestamp=self.default_max_timestamp,
            hash_separator=self.hash_separator,
            exclude_from_hash=tuple(self.exclude_from_hash),
            scd_row_hashing=self.scd_row_hashing,
        )

    def scd_config(self, step: str) -> ScdConfig:
        """The load's ``ScdConfig``, refusing any other kind as ``require_kind`` does (F249).

        Raises:
            ValueError: naming the step, the style and what to use instead.
        """
        self._require_scd_kinds(step)
        style = self.style
        assert isinstance(style, ScdConfig), "_require_scd_kinds admits scd1 and scd2 only"
        return style

    def data_vault_config(self, step: str, style: str | None = None) -> DataVaultConfig:
        """The load's ``DataVaultConfig`` (F249).

        With *style*, any other kind is refused as ``require_kind`` does; without
        it, any style that is not a Data Vault one.

        Raises:
            ValueError: naming the step, the style it is for, and the load's.
        """
        if style is not None:
            self._require_one_kind(step, style)
        config = self.style
        if not isinstance(config, DataVaultConfig):
            raise ValueError(
                f"{step}: target_context.kind is {self._kind!r}; this step is for the Data "
                "Vault styles (dv_hub, dv_satellite, dv_link). Compose the steps of the load's own style."
            )
        return config

    def landing_config(self, step: str) -> LandingConfig:
        """The load's ``LandingConfig``, refusing any other kind as ``require_kind`` does (F249).

        Raises:
            ValueError: naming the step, the style it is for, and the load's.
        """
        self._require_one_kind(step, _LANDING)
        config = self.style
        assert isinstance(config, LandingConfig), "_require_one_kind admits landing only"
        return config

    @property
    def default_max_timestamp_utc(self) -> datetime:
        """``default_max_timestamp`` as a timezone-aware UTC ``datetime`` (F106).

        A value with no offset is read as UTC: the shipped default, ``2999-12-31 23:59:59.999999``,
        has none.

        Raises:
            ValueError: if the value is not a string, is a date with no time, or is not ISO 8601.
        """
        return _parse_utc_instant(
            self._read("default_max_timestamp"), "target_context.properties.default_max_timestamp", naive_is_utc=True)

    def _require_one_kind(self, step: str, kind: str) -> None:
        """Refuse any kind but *kind*, for a step built for one (F159, F223; private since F259).

        Raises:
            ValueError: naming the step, the kind it is for, and the load's.
        """
        if self._kind != kind:
            raise ValueError(
                f"{step}: target_context.kind is {self._kind!r}; this step is for {kind!r} "
                "loads only. Compose the steps of the load's own style."
            )

    def require_kind(self, step: str, kinds: frozenset[str]) -> None:
        """Refuse a load whose kind is not one of *kinds*, a step's ``target_kinds`` (F259).

        The SCD kinds are refused with a message saying what the load's kind is, a Data Vault
        style or a landing table; a single kind, naming it.

        Raises:
            ValueError: naming the step, the kinds it is for, and the load's.
        """
        if self._kind in kinds:
            return
        if kinds == _SCD_KINDS:
            self._require_scd_kinds(step)
        if len(kinds) == 1:
            self._require_one_kind(step, next(iter(kinds)))
        raise ValueError(
            f"{step}: target_context.kind is {self._kind!r}; this step is for "
            f"{' or '.join(repr(k) for k in sorted(kinds))} loads only. Compose the steps of the "
            "load's own style."
        )

    def _require_scd_kinds(self, step: str) -> None:
        """Refuse a Data Vault style in a step built for SCD, before it reads anything (F156).

        Raises:
            ValueError: naming the step, the style and what to use instead.
        """
        if self.is_data_vault or self._kind == _LANDING:
            kind = "a Data Vault style" if self.is_data_vault else "a landing table"
            raise ValueError(
                f"{step}: target_context.kind is {self._kind!r}, {kind}; this step is for the "
                "SCD styles (scd1, scd2). Compose the steps of the load's own style."
            )


    def validate(self) -> None:
        """Reject an unusable SCD configuration before any Spark work starts.

        Every other validated context class (global, staging, runtime, logging, and hwm and
        dqd when present) owns a validate(), and validate_all() calls all of them. This one owned none: a missing business_key_column raised in the
        constructor, and scd_type and load_type were checked inside
        SCDChangeDetectorTransformer._run() — which runs after every staging notebook has
        executed and written Delta tables. So a typo'd scd_type cost a full staging run
        before anyone heard about it, against configuration-and-context.md's "validation
        happens once, up front, before any Spark work" (F4).

        Each message names the offending value, not just the field, per errors-and-logging:
        the caller is looking at a JSON document written by a pipeline outside this repo and
        needs to find the token.

        Raises:
            ValueError: if scd_type or load_type is not one of its permitted values, if
                the row key differs from the business key only by case, if scd_row_hashing
                is set while the row key is the business key, or if a meta
                column name other than the row key collides with the business key or source
                system column, or the row key with the source system column.

        Warns:
            UserWarning: for a given key no style reads, under scd and Data Vault, which still
                accept it (F251); landing refuses it.
        """
        # The checks read fields of every style by design, through _read: no warning (F251).
        self._check()
        if self._kind != _LANDING:
            unknown = sorted(self._given_keys - _KNOWN_KEYS)
            if unknown:
                known = sorted({"scd_type", *(f.name for f in fields(TargetCore)),
                                *_OWN_FIELDS.get(self._kind, frozenset())}
                               - {"default_max_timestamp_utc"}
                               - (set() if self._kind == "dv_link" else set(_DV_LINK_ONLY_KEYS)))
                warnings.warn(
                    f"target_context has key(s) {unknown} that no kind reads; they have no effect. "
                    f"The keys of kind {self._kind!r} are {known}.",
                    UserWarning,
                    stacklevel=2,
                )

    def _check(self) -> None:
        """The checks of ``validate``; see it."""
        if self._kind not in _VALID_SCD_TYPES:
            raise ValueError(
                f"target_context.kind is {self._kind!r}; must be one of "
                f"{sorted(_VALID_SCD_TYPES)}. Note the comparison is case-sensitive."
            )
        if self.load_type not in _VALID_LOAD_TYPES:
            raise ValueError(
                f"target_context.load_type is {self.load_type!r}; must be one of "
                f"{sorted(_VALID_LOAD_TYPES)}. Note the comparison is case-sensitive."
            )
        self._validate_flag_values()
        self._validate_hash_separator()
        # A key of the other style is refused rather than ignored (F156): a setting that has no
        # effect reads as one that does.
        if self._kind == _LANDING:
            # Any other key would be a setting with no effect, such as load_type "Full" (F223 review).
            foreign = sorted(self._given_keys - _LANDING_KEYS)
            if foreign:
                raise ValueError(
                    f"{_path(foreign[0])} is not a landing key: kind 'landing' takes "
                    f"business_key_column and load_ts_column only; remove {foreign}."
                )
            if not isinstance(self._read("load_ts_column"), str) or not self._read("load_ts_column").strip():
                raise ValueError(
                    "target_context.properties.load_ts_column is empty; a landing table is stamped with it, so "
                    "name the column or leave the key out for its default."
                )
        elif self.is_data_vault:
            foreign = [k for k in _SCD_ONLY_KEYS if k in self._given_keys]
            if foreign:
                raise ValueError(
                    f"{_path(foreign[0])} is an SCD key, but kind is {self._kind!r}, a "
                    f"Data Vault style, which does not use it; remove {foreign}."
                )
            blank = [k for k in ("load_ts_column", "load_end_ts_column")
                     if not isinstance(self._read(k), str) or not self._read(k).strip()]
            if blank:
                raise ValueError(
                    f"{_path(blank[0])} is empty; a Data Vault style writes it, so name the "
                    "column or leave the key out for its default."
                )
            if self._read("hash_algorithm") not in _HASH_ALGORITHMS:
                raise ValueError(
                    f"target_context.properties.hash_algorithm {self._read('hash_algorithm')!r} is not one of "
                    f"{list(_HASH_ALGORITHMS)}."
                )
            if self._kind == "dv_link":
                self._validate_link_hub_key_columns()
        else:
            # The Data Vault styles refuse the key above, so only these read it (F106).
            _ = self.default_max_timestamp_utc  # refuses an unreadable value before any Spark work
            foreign = [k for k in _DATA_VAULT_ONLY_KEYS if k in self._given_keys]
            if foreign:
                raise ValueError(
                    f"{_path(foreign[0])} is a Data Vault key, but kind is "
                    f"{self._kind!r}, an SCD style, which does not use it; remove {foreign}."
                )

        if self._kind != "dv_link":
            foreign = [k for k in _DV_LINK_ONLY_KEYS if k in self._given_keys]
            if foreign:
                raise ValueError(
                    f"{_path(foreign[0])} is a dv_link key, but kind is {self._kind!r}, "
                    f"which does not use it; remove {foreign}."
                )

        # The row key may be the business key itself (F148, case 1): the staged key is the
        # target's row key under one name, and the detector passes it through as staged, so
        # scd_row_hashing would have no effect and is refused rather than ignored. A spelling
        # that differs only by case is refused too: whether Spark reads it as the same column
        # depends on the session's spark.sql.caseSensitive, which validation cannot see, and
        # under the default it would be the key, rewritten before the target is matched on it.
        if self._read("row_key_column") != self.business_key_column \
                and self._read("row_key_column").lower() == self.business_key_column.lower():
            raise ValueError(
                f"target_context.properties.row_key_column {self._read('row_key_column')!r} differs from "
                f"business_key_column {self.business_key_column!r} only by case. Spell them "
                "the same to make the business key the row key, or give the row key a name of "
                "its own."
            )
        if self._read("row_key_column") == self.business_key_column and self._read("scd_row_hashing"):
            raise ValueError(
                f"target_context.properties.scd_row_hashing is true, but row_key_column is the business_key_column "
                f"{self.business_key_column!r}, which passes through as staged, so the hashing would "
                "have no effect. Hash the key where it is built, or give the row key its own name."
            )

        # Any other meta column that collides with a business column silently overwrites it —
        # the hash excludes meta names, so the collision removes a business column from
        # the hash and every change to it becomes invisible.
        meta = {
            "row_key_column": self._read("row_key_column"),
            "hash_column": self._read("hash_column"),
            "version_column": self._read("version_column"),
            "current_flag_column": self._read("current_flag_column"),
            "deleted_flag_column": self._read("deleted_flag_column"),
            "effective_from_column": self._read("effective_from_column"),
            "effective_to_column": self._read("effective_to_column"),
            "correlation_id_column": self.correlation_id_column,
        }
        if self._kind == _LANDING:
            # A landing table writes the key, the source's columns and the load time, nothing else.
            meta = {"load_ts_column": self._read("load_ts_column")}
        elif self.is_data_vault:
            meta |= {"load_ts_column": self._read("load_ts_column"), "load_end_ts_column": self._read("load_end_ts_column")}
            if self._read("pipeline_run_id_column"):
                meta["pipeline_run_id_column"] = self._read("pipeline_run_id_column")
        reserved = {self.business_key_column, self.source_system_column}
        collisions = sorted(
            f"{field}={value!r}" for field, value in meta.items()
            if value in reserved
            and not (field == "row_key_column" and value == self.business_key_column)
        )
        if collisions:
            raise ValueError(
                f"target_context meta column name(s) collide with the business key or source "
                f"system column {sorted(reserved)!r}: {collisions}. A meta column that "
                "shares a name is excluded from the hash, so every change to the business "
                "column it shadows would be invisible."
            )

    def _validate_hash_separator(self) -> None:
        """The hash separator, under every style (F106): a non-empty string without a quote,
        backslash, backtick, `$` or control character.

        A Data Vault table seals it as a table property, which may not hold those characters
        (F157, F158), and refusing it here is before any staging runs, rather than at the seal
        after the first write. An SCD style hashes with it too, since F106, so the one rule holds
        for both: an empty separator makes ("a", "bc") and ("ab", "c") hash alike.

        Raises:
            ValueError: naming the value.
        """
        value = self._read("hash_separator")
        if not isinstance(value, str) or not value or any(
                ch in "'\\`$" or ord(ch) < 32 or ord(ch) == 127 for ch in value):
            where = "sealed on a Data Vault table" if self.is_data_vault else "used"
            raise ValueError(
                f"target_context.properties.hash_separator {value!r} cannot be {where}: it must be a non-empty "
                "string with no quote, backslash, backtick, `$` or control character."
            )

    def _validate_flag_values(self) -> None:
        """The five flag values (F106): non-empty strings the merge SQL can carry, and distinct pairs.

        The current, inactive and deleted values are written into the SQL of the merge as
        quoted literals (load_pipeline.py), so a quote, backslash, backtick, `$` or control
        character is refused as `hash_separator` is for the seal (F157): such a value would break
        the statement or, with `$`, be substituted by Spark inside a quoted string.

        Raises:
            ValueError: naming the key and the value, or the pair that is equal.
        """
        values = {
            "current_flag_value": self._read("current_flag_value"),
            "inactive_flag_value": self._read("inactive_flag_value"),
            "deleted_flag_value": self._read("deleted_flag_value"),
            "not_deleted_flag_value": self._read("not_deleted_flag_value"),
            "source_deleted_flag_value": self._read("source_deleted_flag_value"),
        }
        for key, value in values.items():
            if not isinstance(value, str) or not value:
                raise ValueError(
                    f"{_path(key)} is {value!r}; it must be a non-empty string."
                )
            if any(ch in "'\\`$" or ord(ch) < 32 or ord(ch) == 127 for ch in value):
                raise ValueError(
                    f"{_path(key)} {value!r} may not contain a quote, backslash, backtick, "
                    "`$` or control character: it is written into the merge statement."
                )
        for first, second in (("current_flag_value", "inactive_flag_value"),
                              ("deleted_flag_value", "not_deleted_flag_value")):
            if values[first] == values[second]:
                raise ValueError(
                    f"{_path(first)} and {_path(second)} are both {values[first]!r}; "
                    "the two must differ, or the flag could not tell its states apart."
                )

    def _validate_link_hub_key_columns(self) -> None:
        """A link's hub key columns (F167): two or more, distinct, none the key or a load column.

        Names are compared case-insensitively, as Spark and Delta match them under the default
        `spark.sql.caseSensitive`: two spellings of one name would be one column.
        """
        columns = self._read("link_hub_key_columns")
        if not isinstance(columns, list):
            raise ValueError(
                "target_context.properties.link_hub_key_columns must be a list of column names; it is "
                f"{type(columns).__name__} {columns!r}."
            )
        if len(columns) < 2:
            raise ValueError(
                "target_context.properties.link_hub_key_columns must name at least two staged columns, the hash "
                f"key of each hub the link connects; it has {columns!r}."
            )
        taken = {c.lower(): f for f, c in (
            ("business_key_column", self.business_key_column),
            ("source_system_column", self.source_system_column),
            ("correlation_id_column", self.correlation_id_column),
            ("load_ts_column", self._read("load_ts_column")),
            ("load_end_ts_column", self._read("load_end_ts_column")),
            ("pipeline_run_id_column", self._read("pipeline_run_id_column")),
        ) if isinstance(c, str) and c}
        seen: set[str] = set()
        for column in columns:
            if not isinstance(column, str) or not column.strip():
                raise ValueError(
                    f"target_context.properties.link_hub_key_columns holds {column!r}, which is not a column name."
                )
            if column.lower() in taken:
                raise ValueError(
                    f"target_context.properties.link_hub_key_columns holds {column!r}, which is the "
                    f"{taken[column.lower()]}; a hub key needs a column of its own."
                )
            if column.lower() in seen:
                raise ValueError(
                    f"target_context.properties.link_hub_key_columns holds {column!r} twice (names are matched "
                    "case-insensitively)."
                )
            seen.add(column.lower())


# Keys RuntimeContext once parsed and nothing read, so a setting had no effect and no message
# (F198, F106). Each is refused with its reason, as GlobalContext refuses its moved key.
_REMOVED_RUNTIME_KEYS: dict[str, str] = {
    "num_partitions": "the library never repartitioned by it, so it had no effect.",
    "scd_append_only": "it never selected a load style; an append-only load is built by hand with "
                       "NativeSCDAppendOnlyTransformer (docs/guides/choose-a-load-style.md).",
}


_MATERIALIZE_STRATEGIES: tuple[str, ...] = ("delta", "cache")


# target_context (F259): one shape for every kind — `kind` and the core keys at the top, the
# kind's own keys under `properties` — strict from its first release, built-in kinds only.
_TARGET_KINDS = ("scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing")
_TARGET_CORE_KEYS = tuple(f.name for f in fields(TargetCore) if f.name != "kind")
_TARGET_PROPERTIES: dict[str, frozenset[str]] = {
    **dict.fromkeys(("scd1", "scd2"), frozenset(_SCD_FIELDS)),
    **dict.fromkeys(("dv_hub", "dv_satellite"), frozenset(_DATA_VAULT_FIELDS) - set(_DV_LINK_ONLY_KEYS)),
    "dv_link": frozenset(_DATA_VAULT_FIELDS),
    _LANDING: frozenset(f.name for f in fields(LandingConfig)),
}
_STYLE_KEYS = frozenset().union(*_TARGET_PROPERTIES.values())


def _quoted(names: Any) -> str:
    return ", ".join(repr(n) for n in sorted(names))


class TargetContext(_TargetSettings):
    """The load's target: a built-in `kind` and its settings, from the `target_context` section (F259).

    Shape: ``{"kind": ..., <core keys>, "properties": {<the kind's keys>}}``. The core keys are
    ``TargetCore``'s (business key, source-system and correlation-id columns, load type,
    ``source_system_from_source``); a kind's keys are its config's fields (``ScdConfig``,
    ``DataVaultConfig``, ``LandingConfig``). The constructor refuses, naming the key: a missing or
    unknown ``kind``, ``scd_type``, a key the library does not read, a kind's key at the top level,
    a core key under ``properties``, and a key of another kind. ``null`` still means not given.
    Defaults, views and ``validate()`` are those the same settings had under ``scd_context``.
    """

    def __init__(self, data: dict[str, Any], policy: ColumnNamingPolicy | None = None) -> None:
        if not isinstance(data, dict):
            raise ValueError(f"target_context must be a JSON object, got {type(data).__name__}")
        # `scd_type` first: a section renamed by hand from scd_context hears of `kind` before
        # being told `kind` is missing (F259 review).
        if "scd_type" in data:
            raise ValueError(
                "target_context: 'scd_type' is named 'kind' in target_context, and every setting of "
                "the kind goes under 'properties'; rewrite the section with "
                "spark_quick_start.orchestration.migrate_scd_context.")
        kind = data.get("kind")
        if kind is None:
            raise ValueError(f"target_context.kind is required: one of {', '.join(_TARGET_KINDS)}.")
        if kind not in _TARGET_KINDS:
            raise ValueError(f"target_context.kind {kind!r} is not one of {', '.join(_TARGET_KINDS)}.")
        misplaced = sorted(k for k in data if k in _STYLE_KEYS)
        if misplaced:
            raise ValueError(
                f"target_context: {_quoted(misplaced)} belong(s) under properties, as settings of "
                f"kind {kind!r}, not at the top level.")
        unknown = sorted(k for k in data if k not in (*_TARGET_CORE_KEYS, "kind", "properties"))
        if unknown:
            raise ValueError(
                f"target_context: unknown key(s) {_quoted(unknown)}; its top level accepts 'kind', "
                f"'properties' and {_quoted(_TARGET_CORE_KEYS)}. Put your own data in extensions_context.")
        properties = data.get("properties")
        if properties is None:
            properties = {}
        if not isinstance(properties, dict):
            raise ValueError(f"target_context.properties must be a JSON object, got {type(properties).__name__}")
        core_inside = sorted(k for k in properties if k in _TARGET_CORE_KEYS or k == "kind")
        if core_inside:
            raise ValueError(
                f"target_context.properties: {_quoted(core_inside)} belong(s) at the top level of "
                "target_context, not under properties.")
        foreign = sorted(k for k in properties if k not in _TARGET_PROPERTIES[kind])
        if foreign:
            raise ValueError(
                f"target_context.properties: {_quoted(foreign)} is not a setting of kind {kind!r}; "
                f"its settings are {_quoted(_TARGET_PROPERTIES[kind])}.")
        self.properties: Mapping[str, Any] = _freeze(copy.deepcopy(properties))
        flat = {k: v for k, v in data.items() if k not in ("kind", "properties")}
        super().__init__({"scd_type": kind, **flat, **copy.deepcopy(properties)}, policy)




class RuntimeContext(_ReadOnlySection):
    """Pipeline execution metadata.

    Execution-concurrency fields: ``parallel_execution_enabled`` (toggle) and
    ``max_parallel_staging`` (degree). Both live here so parallelism behavior
    is configured in one place.
    """

    def __init__(self, data: dict[str, Any]) -> None:
        # `in`, not `.get`: a removed key is refused whatever its value, `null` included, and the
        # documentation check's recorder counts only reads (F198, F106).
        for removed, why in _REMOVED_RUNTIME_KEYS.items():
            if removed in data:
                raise ValueError(
                    f"runtime_context.{removed} was removed: {why} Remove it from your "
                    "load_context JSON."
                )
        self.correlation_id: str | None = data.get("correlation_id")
        # The calling platform's run id, written to a Data Vault table when it names a
        # pipeline_run_id_column (F156); unused otherwise.
        self.pipeline_run_id: str | None = data.get("pipeline_run_id") or None
        self.pipeline_name: str | None = data.get("pipeline_name")
        self.application_name: str | None = data.get("application_name")
        self.max_parallel_staging: int | None = data.get("max_parallel_staging")
        self.serverless: bool = data.get("serverless", False)
        self.capture_partitions: bool = bool(data.get("capture_partitions", True))
        self.capture_row_counts: bool = bool(data.get("capture_row_counts", False))
        self.capture_plans: bool = bool(data.get("capture_plans", False))
        # Kept as given (not coerced) so validate() can refuse a wrong value by name.
        self.materialize_strategy: str = data.get("materialize_strategy", "delta")
        self.parallel_execution_enabled: bool = (
            data.get("parallel_execution_enabled", Constants.PARALLEL_EXECUTION_ENABLED) == 1
        )
        self._seal()

    def validate(self) -> None:
        required = {
            "correlation_id": self.correlation_id,
            "pipeline_name": self.pipeline_name,
            "application_name": self.application_name,
        }
        missing = [k for k, v in required.items() if not v or (isinstance(v, str) and not v.strip())]
        if missing:
            raise ValueError(f"Missing required runtime_context parameters: {', '.join(missing)}")
        if (
            not isinstance(self.materialize_strategy, str)
            or self.materialize_strategy not in _MATERIALIZE_STRATEGIES
        ):
            raise ValueError(
                f"runtime_context.materialize_strategy must be 'delta' or 'cache'; "
                f"got {self.materialize_strategy!r}."
            )


class LoggingContext(_ReadOnlySection):
    """Log output configuration.

    Attributes:
        logging_level: Python log level string (e.g. ``"INFO"``).
        log_file_name: Base name for the output log file.
        log_file_dir: Destination directory (OneLake path or local path).
        verbose: When ``True``, all log messages are emitted. When ``False``
            (default), the orchestrator suppresses low-signal diagnostic
            messages and only emits always-on events (pipeline start/end,
            merge stats, errors).
        suppress_stdout_tail: When ``True``, the captured stdout of the run is
            omitted from the persisted log payload. Everything printed during a
            run is otherwise recorded in the log file's ``stdout_tail`` — which
            includes real row data whenever something prints it, e.g.
            ``DebugTransformer``. Logs are typically written to a lakehouse
            volume whose read permissions differ from the source table's, so a
            pipeline over sensitive data should set this. Defaults to ``False``,
            preserving the stdout trail that makes a run diagnosable.
    """

    def __init__(self, data: dict[str, Any]) -> None:
        self.logging_level: str | None = data.get("logging_level")
        self.log_file_name: str | None = data.get("log_file_name")
        self.log_file_dir: str | None = data.get("log_file_dir")
        self.verbose: bool = bool(data.get("verbose", False))
        self.suppress_stdout_tail: bool = bool(data.get("suppress_stdout_tail", False))
        self._seal()

    def validate(self) -> None:
        required = {
            "logging_level": self.logging_level,
            "log_file_name": self.log_file_name,
            "log_file_dir": self.log_file_dir,
        }
        missing = [k for k, v in required.items() if not v or (isinstance(v, str) and not v.strip())]
        if missing:
            raise ValueError(f"Missing required logging_context parameters: {', '.join(missing)}")


class HWMContext(_ReadOnlySection):
    """The load's high-water mark: the source column that grows with every change, and the
    value the previous run reached (F138). Read by staging-notebook and DQD loads.

    Two keys by the owner's decision of 2026-09-29, a third since F252; any other is refused,
    so an old DQF-style `hwmColumnName` fails loudly instead of being dropped.

    Attributes:
        hwm_column_name: The source column the watermark is taken from.
        hwm_value: The previous run's watermark, or ``None`` on the first run. A string, such
            as a timestamp formatted by Spark, or a number.
        target_hwm_column: The target's column holding ``hwm_column_name``'s values, read for
            the watermark when no step reports one (F252). ``hwm_column_name`` when not given;
            ``None`` (JSON ``null``) when the target does not keep them, and the watermark is
            then held at ``hwm_value``.
    """

    _KEYS = frozenset({"hwm_column_name", "hwm_value", "target_hwm_column"})

    def __init__(self, data: dict[str, Any]) -> None:
        self._keys = sorted(data)
        self.hwm_column_name: Any = _freeze(data.get("hwm_column_name"))
        self.hwm_value: Any = _freeze(data.get("hwm_value"))
        # Absent is the source's name; an explicit null says the target lacks the column.
        self.target_hwm_column: Any = _freeze(data.get("target_hwm_column", self.hwm_column_name))
        self._seal()

    def validate(self) -> None:
        unknown = [k for k in self._keys if k not in self._KEYS]
        if unknown:
            raise ValueError(f"hwm_context: unknown key '{unknown[0]}'; its keys are {sorted(self._KEYS)}")
        if not isinstance(self.hwm_column_name, str) or not self.hwm_column_name.strip():
            raise ValueError("hwm_context: hwm_column_name is required and must be a non-empty string")
        if self.hwm_value is not None and (
                isinstance(self.hwm_value, bool) or not isinstance(self.hwm_value, (str, int, float))):
            raise ValueError(
                f"hwm_context: hwm_value must be a string or a number, not {type(self.hwm_value).__name__}")
        if self.target_hwm_column is not None and (
                not isinstance(self.target_hwm_column, str) or not self.target_hwm_column.strip()):
            raise ValueError(
                "hwm_context: target_hwm_column must be a non-empty string, or null when the "
                f"target does not keep hwm_column_name's values; got {self.target_hwm_column!r}")

    def to_dict(self) -> dict[str, Any]:
        """``hwm_column_name`` and ``hwm_value``, as a staging notebook receives them.

        Not ``target_hwm_column``: a notebook reads the source, never the target (F252).
        """
        return {"hwm_column_name": self.hwm_column_name, "hwm_value": self.hwm_value}


class DQDContext(_ReadOnlySection):
    """A Declarative Query Definition: one source, row by row, into the load (F139).

    Only the shape is checked here, before any Spark work; the expressions inside `filters`,
    `transformations` and `selection` are parsed by `DQDTransformer`, through the DQD library,
    which this pure-data module does not import (rule: layering §7). The design is
    docs/architecture/decisions/2026-09-29-declarative-query-definition-design.md.

    Attributes:
        source_kind: ``delta``, ``parquet``, ``view`` (a catalog view) or ``warehouse_view`` (a
            Fabric Warehouse or SQL-endpoint view, F140).
        source_identifier: A catalog name, or a path for ``delta`` and ``parquet``.
        source_columns: The columns to read, before anything else; empty reads them all.
        filters: Predicates, AND-ed, on the source columns.
        transformations: ``{"name", "expression"}`` entries added in order.
        selection: ``{"name", "expression"?}`` entries, the output in order; empty passes
            every column through.
        workspace_id, lakehouse_id: For ``warehouse_view`` only: the workspace and the
            lakehouse whose SQL endpoint holds the view, when not the notebook's own; the old
            DQF spec's ``defaultWorkspaceId`` and ``defaultLakehouseId``.
        eager_materialize_source: ``false`` by default. When ``true`` the step writes the filtered,
            watermarked source once to a scratch table under ``global_context.staging_table_path``
            and everything after reads that (F201); worth it for an expensive source, not a cheap
            Delta one. Must be a boolean.
    """

    _KEYS = frozenset({"source_kind", "source_identifier", "source_columns", "filters",
                       "transformations", "selection", "workspace_id", "lakehouse_id",
                       "eager_materialize_source"})
    _KINDS = ("delta", "parquet", "view", "warehouse_view")

    def __init__(self, data: dict[str, Any]) -> None:
        self._keys = sorted(data)
        self.source_kind: Any = data.get("source_kind")
        self.source_identifier: Any = data.get("source_identifier")
        self.source_columns: Any = _freeze(data.get("source_columns", []))
        self.filters: Any = _freeze(data.get("filters", []))
        self.transformations: Any = _freeze(data.get("transformations", []))
        self.selection: Any = _freeze(data.get("selection", []))
        self.workspace_id: Any = data.get("workspace_id")
        self.lakehouse_id: Any = data.get("lakehouse_id")
        self.eager_materialize_source: Any = data.get("eager_materialize_source", False)
        self._seal()

    def validate(self) -> None:
        unknown = [k for k in self._keys if k not in self._KEYS]
        if unknown:
            raise ValueError(f"dqd_context: unknown key '{unknown[0]}'; its keys are {sorted(self._KEYS)}")
        if self.source_kind not in self._KINDS:
            raise ValueError(f"dqd_context: source_kind {self.source_kind!r} is not one of {list(self._KINDS)}")
        if not isinstance(self.source_identifier, str) or not self.source_identifier.strip():
            raise ValueError("dqd_context: source_identifier is required and must be a non-empty string")
        for key in ("workspace_id", "lakehouse_id"):
            value = getattr(self, key)
            if value is None:
                continue
            if self.source_kind != "warehouse_view":
                raise ValueError(f"dqd_context: {key} applies to source_kind 'warehouse_view' only")
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"dqd_context: {key} must be a non-empty string")
        if not isinstance(self.eager_materialize_source, bool):
            raise ValueError(
                f"dqd_context: eager_materialize_source must be true or false, got "
                f"{self.eager_materialize_source!r}"
            )
        if not isinstance(self.source_columns, list) or not all(
                isinstance(c, str) and c.strip() for c in self.source_columns):
            raise ValueError("dqd_context: source_columns must be a list of non-empty strings")
        if not isinstance(self.filters, list) or not all(isinstance(f, dict) for f in self.filters):
            raise ValueError("dqd_context: filters must be a list of predicate objects")
        self._check_entries("transformations", self.transformations, expression_required=True)
        self._check_entries("selection", self.selection, expression_required=False)

    @staticmethod
    def _check_entries(section: str, entries: Any, *, expression_required: bool) -> None:
        if not isinstance(entries, list):
            raise ValueError(f"dqd_context: {section} must be a list")
        seen: set[str] = set()
        for i, entry in enumerate(entries):
            where = f"dqd_context.{section}[{i}]"
            if not isinstance(entry, dict):
                raise ValueError(f"{where}: must be an object")
            unknown = [k for k in entry if k not in ("name", "expression")]
            if unknown:
                raise ValueError(f"{where}: unknown key '{unknown[0]}'; the keys are 'name' and 'expression'")
            name = entry.get("name")
            if not isinstance(name, str) or not name.strip():
                raise ValueError(f"{where}: missing required key 'name'")
            if expression_required and "expression" not in entry:
                raise ValueError(f"{where}: missing required key 'expression'")
            if name in seen:
                raise ValueError(f"dqd_context.{section}: names '{name}' more than once")
            seen.add(name)

