"""F272 (issue #94) — FabricAdapter's table-name grammar: four parts, and backtick-quoted parts.

A Fabric notebook with no default lakehouse names a table `workspace.lakehouse.schema.table`, and a
workspace part Spark cannot read bare (a hyphen, a space, a dot) arrives backtick-quoted, as Spark's
own parser requires. Every SQL statement the library builds from a table name (`DROP TABLE`,
`DESCRIBE DETAIL`, `ALTER TABLE … SET TBLPROPERTIES`, `ALTER TABLE … ADD COLUMNS`) must accept
those and quote each part, and still refuse anything that could leave its quotes. Whether Fabric
itself runs these statements is not provable here (F272's plan lists the live checks).
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from pyspark.sql.types import IntegerType, StructField

from spark_quick_start.adapters.fabric_adapter import FabricAdapter
from spark_quick_start.adapters.platform_adapter import UnsupportedTableIdentifier

# (configured identifier, the SQL reference built for it, the parts Spark reads back from it)
_NAMES = [
    ("t", "`t`", ["t"]),
    ("dbo.t", "`dbo`.`t`", ["dbo", "t"]),
    ("lh.dbo.t", "`lh`.`dbo`.`t`", ["lh", "dbo", "t"]),
    ("ws.lh.dbo.t", "`ws`.`lh`.`dbo`.`t`", ["ws", "lh", "dbo", "t"]),
    ("`my-ws`.lh.dbo.t", "`my-ws`.`lh`.`dbo`.`t`", ["my-ws", "lh", "dbo", "t"]),
    ("`My Workspace`.lh.dbo.t", "`My Workspace`.`lh`.`dbo`.`t`", ["My Workspace", "lh", "dbo", "t"]),
    ("`my.ws`.lh.dbo.t", "`my.ws`.`lh`.`dbo`.`t`", ["my.ws", "lh", "dbo", "t"]),
    ("`ws`.`lh`.`dbo`.`t`", "`ws`.`lh`.`dbo`.`t`", ["ws", "lh", "dbo", "t"]),
    # Controls from F272's check-adversary: Spark keeps each inside its part.
    ("`a\\b`.lh.dbo.t", "`a\\b`.`lh`.`dbo`.`t`", ["a\\b", "lh", "dbo", "t"]),
    ("`;DROP TABLE x --`.lh.dbo.t", "`;DROP TABLE x --`.`lh`.`dbo`.`t`", [";DROP TABLE x --", "lh", "dbo", "t"]),
    ("`a'\"/*b`.lh.dbo.t", "`a'\"/*b`.`lh`.`dbo`.`t`", ["a'\"/*b", "lh", "dbo", "t"]),
    ("`my-ws`.lh.dbo.stage_x__NB_Stage_1", "`my-ws`.`lh`.`dbo`.`stage_x__NB_Stage_1`",
     ["my-ws", "lh", "dbo", "stage_x__NB_Stage_1"]),
]

_PATHS = [
    ("/lake/x", "delta.`/lake/x`"),
    ("abfss://w@onelake.dfs.fabric.microsoft.com/l.Lakehouse/Tables/t",
     "delta.`abfss://w@onelake.dfs.fabric.microsoft.com/l.Lakehouse/Tables/t`"),
]

_REFUSED = [
    "a.b.c.d.e",                  # five parts
    "my-ws.lh.dbo.t",             # a hyphen outside backticks: Spark refuses it too
    "My Workspace.lh.dbo.t",      # a space outside backticks
    "`a``b`.lh.dbo.t",            # a backtick inside a quoted part, even doubled
    "`$ws`.lh.dbo.t",             # `$`: Spark substitutes ${…} inside backticks before parsing
    "`a${x}`.lh.dbo.t",
    "`a\nb`.lh.dbo.t",            # control characters
    "`a\x00b`.lh.dbo.t",
    "`a\x7fb`.lh.dbo.t",
    "`ws$1`.lh.dbo.t",            # `$` without `{` too: refused everywhere SQL text is built (F157)
    # Inside the quotes, printable ASCII only (the owner's decision, 2026-12-11):
    "`a\ud800b`.lh.dbo.t",        # a lone surrogate: py4j cannot encode it (F272's check-adversary)
    "`a\x85b`.lh.dbo.t",          # a C1 control
    "`a b`.lh.dbo.t",        # a line separator
    "`＄{x}`.lh.dbo.t",       # a full-width `$`, which NFKC would turn into `${x}`
    "`a．b`.lh.dbo.t",        # a full-width dot
    "`Ventes Été`.lh.dbo.t",      # non-ASCII, however plain
    "``.lh.dbo.t",                # an empty quoted part
    "`ws.lh.dbo.t",               # an unterminated quote
    "ws`.lh.dbo.t",               # a stray backtick
    "ws..t",                      # an empty part
    ".ws.lh.t",
    "ws.lh.t.",
    "ws.lh.dbo.t -- c",           # Spark reads a comment or whitespace inside a name; the library does not
    "`ws` .lh.dbo.t",
    "ws. lh.dbo.t",
    "`ws`.lh.dbo.`t`_x",          # a suffix after a quoted last part: Spark cannot parse it
    "`ws`lh.dbo.t",               # two parts with no dot between
    "ws.lh.dbo.t\n",              # a trailing newline, which `$` in a regex would let through
    "`ws`.lh.dbo.`t`\n",
    "K.lh.dbo.t",            # a plain part is ASCII: no Kelvin sign, long s, Arabic digit, é
    "ſws.lh.dbo.t",
    "ws٣.lh.dbo.t",
    "données.lh.dbo.t",
    "tbl; DROP TABLE x",
    "Tables/x",                   # a relative path counts as a name, and is not one
    "",
    "/lake/a`b",                  # paths are refused as before
    "/lake/$x",
]


class _Spark:
    """Records each SQL statement; knows which names exist, as `spark.catalog.tableExists` would."""

    def __init__(self, tables: frozenset[str] = frozenset()) -> None:
        self.statements: list[str] = []
        self.catalog = SimpleNamespace(tableExists=lambda name: name in tables)

    def sql(self, text: str) -> SimpleNamespace:
        self.statements.append(text)
        return SimpleNamespace(first=lambda: {"properties": {}})


@pytest.mark.parametrize("identifier,reference,_parts", _NAMES + [(i, r, None) for i, r in _PATHS])
def test_a_four_part_or_quoted_name_is_accepted_and_every_part_quoted(identifier, reference, _parts):
    adapter = FabricAdapter()
    assert adapter.check_table_reference(identifier) is None
    assert adapter._table_reference(identifier) == reference


@pytest.mark.parametrize("identifier,reference,parts", _NAMES)
def test_spark_reads_each_reference_back_into_the_parts_that_were_meant(spark, identifier, reference, parts):
    jvm = getattr(spark, "_jsparkSession", None)
    if jvm is None:
        pytest.skip("Spark's parser is read through the JVM, which Spark Connect does not expose")
    # \x1f cannot be inside an accepted part (a control character), so it splits the parts safely.
    read = jvm.sessionState().sqlParser().parseMultipartIdentifier(FabricAdapter()._table_reference(identifier))
    assert read.mkString("\x1f").split("\x1f") == parts


@pytest.mark.parametrize("identifier", _REFUSED)
def test_anything_else_is_refused_with_the_specific_error(identifier):
    with pytest.raises(UnsupportedTableIdentifier):
        FabricAdapter().check_table_reference(identifier)


def test_the_refusal_of_a_name_says_what_fabric_accepts():
    with pytest.raises(UnsupportedTableIdentifier, match="at most four dot-separated parts"):
        FabricAdapter().check_table_reference("a.b.c.d.e")


def test_a_str_subclass_is_refused():
    class _Sneaky(str):
        pass

    with pytest.raises(UnsupportedTableIdentifier):
        FabricAdapter().check_table_reference(_Sneaky("ws.lh.dbo.t"))


@pytest.mark.parametrize("identifier,reference", [
    ("ws.lh.dbo.t", "`ws`.`lh`.`dbo`.`t`"),
    ("`my-ws`.lh.dbo.t", "`my-ws`.`lh`.`dbo`.`t`"),
])
def test_every_statement_the_library_builds_names_a_four_part_table(identifier, reference):
    """The staging drop (its second run), the SCD and Data Vault seals, and the landing writer's
    new column: each statement it issues, exactly."""
    adapter, spark = FabricAdapter(), _Spark(frozenset({identifier}))
    adapter.drop_delta(spark, identifier)  # type: ignore[arg-type]
    adapter.get_table_properties(spark, identifier)  # type: ignore[arg-type]
    adapter.set_table_properties(spark, identifier, {"spark_quick_start.scd_x": "y"})  # type: ignore[arg-type]
    adapter.add_delta_columns(spark, identifier, [StructField("n", IntegerType())])  # type: ignore[arg-type]
    assert spark.statements == [
        f"DROP TABLE IF EXISTS {reference}",
        f"DESCRIBE DETAIL {reference}",
        f"ALTER TABLE {reference} SET TBLPROPERTIES ('spark_quick_start.scd_x' = 'y')",
        f"ALTER TABLE {reference} ADD COLUMNS (`n` int)",
    ]


@pytest.mark.parametrize("identifier", ["a.b.c.d.e", "my-ws.lh.dbo.t", "`a``b`.lh.dbo.t"])
def test_no_statement_is_issued_for_a_refused_name(identifier):
    adapter, spark = FabricAdapter(), _Spark(frozenset({identifier}))
    for call in (lambda: adapter.drop_delta(spark, identifier),  # type: ignore[arg-type]
                 lambda: adapter.get_table_properties(spark, identifier),  # type: ignore[arg-type]
                 lambda: adapter.set_table_properties(spark, identifier, {"spark_quick_start.scd_x": "y"}),  # type: ignore[arg-type]
                 lambda: adapter.add_delta_columns(spark, identifier, [StructField("n", IntegerType())])):  # type: ignore[arg-type]
        with pytest.raises(UnsupportedTableIdentifier):
            call()
    assert spark.statements == []
