"""
context_migration.py — rewrite a load context written for scd_context into target_context.

Contains: migrate_load_context (a whole load context), migrate_scd_context (the section alone).
Does NOT contain: parsing or validation (models.py, context_manager.py), PySpark logic or platform
    code. Pure Python, so a pipeline owner can run it anywhere to rewrite stored load contexts.

0.7.0 refuses ``scd_context`` (F259). Its keys move: ``scd_type`` becomes ``kind`` (``scd2`` when it
was absent, as before), the core keys stay at the top, every setting of a style goes under
``properties``. A migrated context means what the old one did: the same accepted or refused
outcome and the same settings, pinned by ``tests/unit/test_target_context_migration.py``.
"""
from __future__ import annotations

import copy
import json
import warnings
from collections.abc import Mapping
from typing import Any

from spark_quick_start.orchestration.models import (
    _LANDING,
    _STYLE_KEYS,
    _TARGET_CORE_KEYS,
    _TARGET_PROPERTIES,
)

__all__ = ["migrate_load_context", "migrate_scd_context"]


def migrate_scd_context(scd_context: Mapping[str, Any]) -> dict[str, Any]:
    """The ``target_context`` section that says what *scd_context* said.

    ``scd_type`` becomes ``kind`` (``"scd2"`` when absent; a ``null`` or unknown value is kept, to
    be refused as it was). A ``null`` under a key the kind does not read said nothing —
    ``scd_context`` refused another style's key, and warned of an unknown one, only when it had a
    value — and is left out; a ``null`` under a core key or one of the kind's keys is kept, as its
    meaning is the parser's. Core keys stay at the top; a key some style reads goes under
    ``properties``, where ``target_context`` refuses one that is not the kind's, as ``scd_context``
    refused it. A key no style reads had no effect and is dropped with a ``UserWarning``, except
    under ``landing``, which refused it, and still does: it is kept under ``properties``.
    """
    old = copy.deepcopy(dict(scd_context))
    kind = old.pop("scd_type", "scd2")
    own = _TARGET_PROPERTIES.get(kind) if isinstance(kind, str) else None
    section: dict[str, Any] = {"kind": kind}
    properties: dict[str, Any] = {}
    dropped = []
    for key, value in old.items():
        if value is None and own is not None and key not in _TARGET_CORE_KEYS and key not in own:
            continue  # another kind's, or no kind's, key: scd_context ignored it when null
        if key in _TARGET_CORE_KEYS:
            section[key] = value
        elif key in _STYLE_KEYS or kind == _LANDING:
            properties[key] = value
        else:
            dropped.append(key)
    if dropped:
        warnings.warn(
            f"migrate_scd_context: dropped scd_context key(s) {sorted(dropped)}, which no kind reads "
            "and which had no effect; target_context refuses them. Put your own data in "
            "extensions_context.",
            UserWarning,
            stacklevel=2,
        )
    section["properties"] = properties
    return section


def migrate_load_context(load_context: str | Mapping[str, Any]) -> dict[str, Any]:
    """A load context, given as JSON text or a dict, with ``scd_context`` rewritten as ``target_context``.

    One already migrated, or without ``scd_context``, comes back unchanged. The input is not
    modified. Write the result back where the pipeline stores its load contexts.

    Raises:
        ValueError: the context holds both ``scd_context`` and ``target_context``.
    """
    data: dict[str, Any] = (json.loads(load_context) if isinstance(load_context, str)
                            else copy.deepcopy(dict(load_context)))
    if "scd_context" not in data:
        return data
    if "target_context" in data:
        raise ValueError(
            "migrate_load_context: the load context holds both scd_context and target_context; "
            "keep target_context and remove scd_context.")
    migrated: dict[str, Any] = {}
    for key, value in data.items():
        if key == "scd_context":
            migrated["target_context"] = migrate_scd_context(value)
        else:
            migrated[key] = value
    return migrated
