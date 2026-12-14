"""F272 (issue #94) — DatabricksAdapter keeps the 1-3 plain-part name rule, and its message.

Fabric accepts a four-part name and backtick-quoted parts; Unity Catalog has no four-part name,
and quoted parts stay a Fabric-only form (the owner's decision, 2026-12-10). These pin that the
default, which Databricks inherits, refuses both exactly as before F272.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from spark_quick_start.adapters.databricks_adapter import DatabricksAdapter
from spark_quick_start.adapters.platform_adapter import UnsupportedTableIdentifier

_MESSAGE = ("Refusing to build DDL for unsafe table identifier {!r}. Expected a plain "
            "catalog.schema.table name (letters, digits, underscores, at most three "
            "dot-separated parts).")


class _Spark:
    def __init__(self, tables: set[str]) -> None:
        self.statements: list[str] = []
        self.catalog = SimpleNamespace(tableExists=lambda name: name in tables)

    def sql(self, text: str) -> SimpleNamespace:
        self.statements.append(text)
        return SimpleNamespace(first=lambda: {"properties": {}})


@pytest.mark.parametrize("identifier", ["ws.lh.dbo.t", "`my-cat`.sch.t", "`cat`.sch.t"])
def test_a_name_only_fabric_accepts_is_refused_with_the_message_it_had(identifier):
    with pytest.raises(UnsupportedTableIdentifier) as caught:
        DatabricksAdapter().check_table_reference(identifier)
    assert str(caught.value) == _MESSAGE.format(identifier)


@pytest.mark.parametrize("identifier", ["données.sch.t", "K.sch.t", "cat.sch.t٣", "cat.sch.t\n"])
def test_a_plain_part_is_ascii_and_nothing_follows_the_name(identifier):
    """A Unicode letter or digit (`\\w` would take it) and a trailing newline are refused, as before."""
    with pytest.raises(UnsupportedTableIdentifier) as caught:
        DatabricksAdapter().check_table_reference(identifier)
    assert str(caught.value) == _MESSAGE.format(identifier)


@pytest.mark.parametrize("identifier", ["ws.lh.dbo.t", "`my-cat`.sch.t"])
def test_no_statement_is_built_for_it(identifier):
    adapter, spark = DatabricksAdapter(), _Spark({identifier})
    with pytest.raises(UnsupportedTableIdentifier):
        adapter.drop_delta(spark, identifier)  # type: ignore[arg-type]
    with pytest.raises(UnsupportedTableIdentifier):
        adapter.get_table_properties(spark, identifier)  # type: ignore[arg-type]
    assert spark.statements == []


def test_a_three_part_name_is_quoted_as_before():
    adapter, spark = DatabricksAdapter(), _Spark({"cat.sch.t"})
    assert adapter.check_table_reference("cat.sch.t") is None
    adapter.drop_delta(spark, "cat.sch.t")  # type: ignore[arg-type]
    adapter.get_table_properties(spark, "cat.sch.t")  # type: ignore[arg-type]
    assert spark.statements == ["DROP TABLE IF EXISTS `cat`.`sch`.`t`", "DESCRIBE DETAIL `cat`.`sch`.`t`"]
