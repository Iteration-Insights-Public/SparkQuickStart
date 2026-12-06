"""
target_styles.py — typed views of TargetContext: the core every style shares, one config per style.

Contains: DataVaultConfig, LandingConfig, ScdConfig, TargetCore.
Does NOT contain: parsing, defaults or validation (TargetContext owns all three, and the
    load-context JSON is unchanged), PySpark logic, or platform-specific code.

`TargetContext` holds the fields of all six target styles in one class, so under a Data Vault
style it still answers `version_column` with the SCD default name. A step that reads its
settings through the view of its own style cannot read another style's field: mypy refuses
it, and so does an `AttributeError` at runtime (F249). The views are built from the
context's attributes on each access, so an attribute set after construction is seen.

Usage::

    s = ctx.target_ctx.scd_config(type(self).__name__)   # ScdConfig, or ValueError
    k = ctx.target_ctx.core                              # TargetCore
    cond = f"tgt.`{k.business_key_column}` = src.`{k.business_key_column}`"
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

__all__ = [
    "DataVaultConfig",
    "LandingConfig",
    "ScdConfig",
    "TargetCore",
]


@dataclass(frozen=True)
class TargetCore:
    """The settings every target style shares: the key, the source columns and the load type.

    Landing refuses all but `business_key_column` in the JSON; it still has the others, at
    their defaults, because the staging notebooks receive them under every style.
    """

    kind: str
    business_key_column: str
    source_system_column: str
    correlation_id_column: str
    load_type: str
    source_system_from_source: bool


@dataclass(frozen=True)
class ScdConfig:
    """The settings of an `scd1` or `scd2` target: Kimball history columns, flags and the hash."""

    row_key_column: str
    hash_column: str
    version_column: str
    effective_from_column: str
    effective_to_column: str
    current_flag_column: str
    deleted_flag_column: str
    current_flag_value: str
    inactive_flag_value: str
    deleted_flag_value: str
    not_deleted_flag_value: str
    source_deleted_flag_value: str
    source_deleted_flag_column: str | None
    default_max_timestamp: str
    hash_separator: str
    exclude_from_hash: tuple[str, ...]
    scd_row_hashing: bool

    @property
    def default_max_timestamp_utc(self) -> datetime:
        """``default_max_timestamp`` as a timezone-aware UTC ``datetime``, as on TargetContext (F106).

        Parsed on access, not when the view is built, so a step that never reads the sentinel
        is not refused by it.

        Raises:
            ValueError: if the value is not a string, is a date with no time, or is not ISO 8601.
        """
        # Function-local to break an import cycle: models imports this module.
        from spark_quick_start.orchestration.models import _parse_utc_instant

        return _parse_utc_instant(
            self.default_max_timestamp, "target_context.properties.default_max_timestamp", naive_is_utc=True)

    def watermark_column(self) -> str:
        """The column a load without `hwm_context` reads its watermark from on the target."""
        return self.effective_from_column


@dataclass(frozen=True)
class DataVaultConfig:
    """The settings of a `dv_hub`, `dv_satellite` or `dv_link` target: hash diff and load audit."""

    row_key_column: str
    hash_column: str
    deleted_flag_column: str
    deleted_flag_value: str
    not_deleted_flag_value: str
    source_deleted_flag_value: str
    source_deleted_flag_column: str | None
    hash_separator: str
    exclude_from_hash: tuple[str, ...]
    hash_algorithm: str
    load_ts_column: str
    load_end_ts_column: str
    pipeline_run_id_column: str | None
    link_hub_key_columns: tuple[str, ...]

    def watermark_column(self) -> str:
        """The column a load without `hwm_context` reads its watermark from on the target."""
        return self.load_ts_column


@dataclass(frozen=True)
class LandingConfig:
    """The settings of a `landing` target: the load-time column it stamps."""

    load_ts_column: str

    def watermark_column(self) -> str:
        """None: a landing load always has `hwm_context`, whose watermark is read elsewhere.

        Never `load_ts_column`: a load time reported as the watermark of a source column
        would, fed back as `hwm_value`, skip older source rows (F138). Under `hwm_context` the
        watermark is `target_hwm_column`'s (F252).

        Raises:
            ValueError: always.
        """
        raise ValueError(
            "a landing load's watermark is its hwm_context's, read from "
            "hwm_context.target_hwm_column; it has no column of its own."
        )
