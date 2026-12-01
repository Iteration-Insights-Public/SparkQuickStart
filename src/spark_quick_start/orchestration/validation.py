"""
validation.py — DataFrame and schema validation utilities.

Contains: schema_to_primitive_map, compare_schemas_primitive_ignore_order,
    column_name_differences.
Does NOT contain: platform-specific code, Delta merge logic,
    or any import from spark_load_orchestration.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from pyspark.sql.types import ArrayType, MapType, StructField, StructType


def _base_type_str(field_: StructField) -> str:
    dt = field_.dataType
    if isinstance(dt, (StructType, ArrayType, MapType)):
        raise ValueError(
            f"Complex type not supported in schema comparison for '{field_.name}': {dt.simpleString()}"
        )
    return dt.simpleString()


def schema_to_primitive_map(schema: StructType, case_insensitive: bool = True) -> dict[str, str]:
    """Return a ``{column_name: type_string}`` map of all primitive fields in *schema*."""
    result: dict[str, str] = {}
    for f in schema.fields:
        key = f.name.lower() if case_insensitive else f.name
        if key in result:
            raise ValueError(f"Duplicate column after case-normalisation: '{f.name}'")
        result[key] = _base_type_str(f)
    return result


def compare_schemas_primitive_ignore_order(
    actual: StructType,
    expected: StructType,
    case_insensitive: bool = True,
) -> tuple[bool, dict[str, Any]]:
    """Compare two StructType schemas for compatibility, ignoring column order.

    Returns:
        (ok, report) — *ok* is True when schemas match exactly.
        *report* has keys ``"missing"``, ``"extra"``, ``"type_mismatches"``.
    """
    a = schema_to_primitive_map(actual, case_insensitive)
    e = schema_to_primitive_map(expected, case_insensitive)

    missing = sorted(set(e) - set(a))
    extra = sorted(set(a) - set(e))
    type_mismatches = [
        {"column": k, "expected": e[k], "actual": a[k]}
        for k in sorted(set(a) & set(e))
        if a[k] != e[k]
    ]
    ok = not (missing or extra or type_mismatches)
    return ok, {"missing": missing, "extra": extra, "type_mismatches": type_mismatches}


def column_name_differences(
    load_columns: Sequence[str],
    table_columns: Sequence[str],
    *,
    case_insensitive: bool = True,
) -> tuple[list[str], list[str]]:
    """Compare two column-name lists by name alone: ``(only_in_load, only_in_table)``.

    Each list keeps its input's order. Names are compared ignoring case by default, as Spark
    and Delta resolve them, so ``Test`` and ``test`` are one column. Types are not compared,
    and a nested column is just its top-level name. Pure Python, no Spark work.

    Raises:
        ValueError: if either list holds two names that are equal after case folding.
    """
    def keys(columns: Sequence[str]) -> list[str]:
        folded = [c.lower() if case_insensitive else c for c in columns]
        seen: set[str] = set()
        for name, key in zip(columns, folded, strict=True):
            if key in seen:
                raise ValueError(f"Duplicate column after case-normalisation: '{name}'")
            seen.add(key)
        return folded

    load_keys, table_keys = keys(load_columns), keys(table_columns)
    only_in_load = [c for c, k in zip(load_columns, load_keys, strict=True) if k not in set(table_keys)]
    only_in_table = [c for c, k in zip(table_columns, table_keys, strict=True) if k not in set(load_keys)]
    return only_in_load, only_in_table

