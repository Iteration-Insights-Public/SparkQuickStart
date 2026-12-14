"""Microsoft Fabric platform adapter.

Contains: FabricAdapter — implements PlatformAdapter using notebookutils (lazy import).
Does NOT contain: orchestration logic, Spark logic, or any non-Fabric platform code.
"""
from __future__ import annotations

from typing import Any

from spark_quick_start.adapters.platform_adapter import PlatformAdapter, _sql_reference

_FABRIC_NAME = ("a Fabric table name of at most four dot-separated parts, "
                "workspace.lakehouse.schema.table, each letters, digits and underscores, or "
                "backtick-quoted printable ASCII with no backtick or `$` inside (a workspace "
                "name with a hyphen, a space or a dot must be backtick-quoted)")


class FabricAdapter(PlatformAdapter):
    """Microsoft Fabric adapter — delegates to notebookutils (lazy import)."""

    def _table_reference(self, identifier: str) -> str:
        """A lakehouse table by its full name, `workspace.lakehouse.schema.table` (F272).

        A notebook with no default lakehouse, or one reaching a table in another workspace, names
        the table in four parts. Spark's parser reads a part holding a hyphen, a space or a dot only
        when it is backtick-quoted (observed on Spark 3.5.1), so such a part arrives quoted, and is
        kept as given; a plain part is quoted here. One to three parts are accepted as everywhere.
        A quoted part holds printable ASCII only, with no backtick or `$`, so a non-ASCII workspace
        name is refused. Not provable here: whether Fabric runs each statement with a four-part
        name, and which workspace names it allows in one (F272).
        """
        return _sql_reference(identifier, max_parts=4, quoted_parts=True, expected=_FABRIC_NAME)

    def run_notebook(self, name: str, timeout: int, args: dict[str, Any]) -> str:
        import notebookutils  # type: ignore
        return notebookutils.notebook.run(name, timeout, args)

    def run_notebooks_parallel(self, dag: dict[str, Any]) -> dict[str, Any]:
        import notebookutils  # type: ignore
        return notebookutils.notebook.runMultiple(dag, {"displayDAGViaGraphviz": False})

    def delete_path(self, path: str) -> None:
        import notebookutils  # type: ignore
        notebookutils.fs.rm(path, recurse=True)

    def get_current_notebook_name(self) -> str | None:
        try:
            import notebookutils  # type: ignore
            return notebookutils.runtime.context.get("currentNotebookName")
        except Exception:
            return None

    def notebook_exit(self, value: str) -> None:
        """Call notebookutils.notebook.exit with the given value."""
        import notebookutils  # type: ignore
        notebookutils.notebook.exit(value)

    def get_secret(self, scope: str, key: str) -> str:
        """Read secret *key* from the Key Vault at URL *scope* (F221)."""
        import notebookutils
        return str(notebookutils.credentials.getSecret(scope, key))

    def read_warehouse_view(
        self,
        spark: Any,
        identifier: str,
        *,
        workspace_id: str | None = None,
        lakehouse_id: str | None = None,
    ) -> Any:
        """Read a Fabric Warehouse or SQL-endpoint view with Fabric's Warehouse connector (F140).

        The same call the removed DQF engine made for its ``view`` kind, behind the adapter: the
        ``workspaceId`` and ``lakehouseId`` reader options when given, then ``synapsesql``.
        ``lakehouse_id`` is the old DQF spec's ``defaultLakehouseId``, a lakehouse SQL endpoint; whether a
        Warehouse item needs another option is not known here (F140). Not provable outside Fabric.

        Raises:
            RuntimeError: when the reader has no ``synapsesql``: the Warehouse connector is not
                loaded in this session.
        """
        try:
            # Registers DataFrameReader.synapsesql where the runtime has not already; absent
            # outside Fabric, so guarded (rule: platform-boundary §2).
            import com.microsoft.spark.fabric  # type: ignore  # noqa: F401
        except ImportError:
            pass
        reader = spark.read
        if not hasattr(reader, "synapsesql"):
            raise RuntimeError(
                "FabricAdapter.read_warehouse_view: the Spark reader has no synapsesql; the Fabric "
                "Warehouse connector is not loaded in this session (it comes with the Fabric Spark "
                "runtime, as com.microsoft.spark.fabric)"
            )
        if workspace_id:
            reader = reader.option("workspaceId", workspace_id)
        if lakehouse_id:
            reader = reader.option("lakehouseId", lakehouse_id)
        return reader.synapsesql(identifier)

    def get_log_persistence_adapter(self) -> Any:
        """Return a ``FabricPersistenceAdapter`` for OneLake log file writes.

        The adapter persists log JSON to the path supplied in
        ``logging_context.log_file_dir``, writing through
        ``notebookutils.mssparkutils.fs``. This method itself calls no SDK.
        """
        from spark_quick_start.spark_logging import FabricPersistenceAdapter
        return FabricPersistenceAdapter()
