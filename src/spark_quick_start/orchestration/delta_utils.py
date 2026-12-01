"""
delta_utils.py — Delta Lake write helpers with retry logic.

Contains: run_with_delta_retry, write_staging_data.
Does NOT contain: platform-specific code, SCD logic, merge operations,
    or any import from spark_load_orchestration.
"""
from __future__ import annotations

import random
import time
from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame

from spark_quick_start.adapters.platform_adapter import PlatformAdapter
from spark_quick_start.orchestration.load_pipeline import capture_write_statistics


def run_with_delta_retry(op: Callable, max_attempts: int = 6, base_sleep: float = 1.5) -> Any:
    """Execute ``op()`` with exponential-backoff retry on Delta concurrent-append conflicts.

    Non-conflict exceptions are re-raised immediately.  On conflict, waits
    ``base_sleep * 2^(attempt-1) + jitter`` seconds before retrying.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            return op()
        except Exception as exc:
            msg = str(exc)
            is_conflict = "DELTA_CONCURRENT_APPEND" in msg or "ConcurrentAppendException" in msg
            if not is_conflict or attempt == max_attempts:
                raise
            sleep_s = base_sleep * (2 ** (attempt - 1)) + random.random()
            time.sleep(sleep_s)


def write_staging_data(
    df: DataFrame,
    path: str,
    adapter: PlatformAdapter,
    logger: Any,
) -> int:
    """Write a staging DataFrame to a Delta location in overwrite mode.

    Delegates UC-vs-path routing to ``adapter.write_delta_overwrite()``.

    On Spark Connect (Databricks serverless), ``.save()`` only accepts absolute
    filesystem paths. The adapter's ``write_delta_overwrite`` default impl routes
    UC names to ``.saveAsTable()`` which works correctly on Serverless.

    The row count is read from the write's own Delta commit metadata
    (``operationMetrics['numOutputRows']``, via ``capture_write_statistics`` —
    the same mechanism ``NativeSCDAppendOnlyTransformer``'s raw-append WRITE
    path already uses) rather than a separate ``df.count()`` call. This used
    to cache-then-count after the write — a second full pass over the data
    on top of the write itself, and on Databricks Serverless (no PERSIST
    TABLE support) that meant a full *re-execution* of the DataFrame's
    lineage. Reading it from Delta's own commit metadata instead costs
    nothing beyond the write that was happening anyway, and needs no
    serverless/non-serverless branching.

    The overwrite replaces the schema as well as the rows (F237). The table is
    a per-notebook intermediate, and the ``drop_delta`` before it swallows a
    failed drop (F238), so a staging notebook whose columns changed must not
    depend on that drop; the merge's check against ``staging_table_schema`` is
    what refuses an undeclared shape.

    Args:
        df: DataFrame to write.
        path: Absolute Delta path or Unity Catalog three-part name.
        adapter: Platform adapter that handles UC/path routing.
        logger: Logger instance.

    Returns:
        Number of rows written.
    """
    spark = df.sparkSession
    pre_version = -1
    if adapter.delta_table_exists(spark, path):
        dt = adapter.resolve_delta_table(spark, path)
        pre_version = int(dt.history(1).selectExpr("max(version)").collect()[0][0] or -1)

    adapter.write_delta_overwrite(df, path, overwrite_schema=True)

    row_count = capture_write_statistics(spark, path, pre_version, adapter, logger)
    logger.info(f"Written {row_count} rows to: {path}")
    return row_count
