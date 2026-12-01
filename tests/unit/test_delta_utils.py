"""
Tests for run_with_delta_retry and write_staging_data.

No Spark required for retry and delete tests.
write_staging_data tests use a fully mocked DataFrame — delta-spark is NOT required.
"""
from __future__ import annotations

import logging
from unittest.mock import MagicMock, patch

import pytest

from spark_quick_start.adapters.platform_adapter import (
    MockPlatformAdapter,
)
from spark_quick_start.orchestration.delta_utils import (
    run_with_delta_retry,
    write_staging_data,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _null_logger(name: str = "test_delta") -> logging.Logger:
    logger = logging.getLogger(name)
    logger.addHandler(logging.NullHandler())
    return logger


# ---------------------------------------------------------------------------
# TestRunWithDeltaRetry
# ---------------------------------------------------------------------------

class TestRunWithDeltaRetry:
    def test_succeeds_on_first_attempt(self):
        """op() returns 'ok' immediately; result=='ok', called once."""
        calls = []

        def op():
            calls.append(1)
            return "ok"

        result = run_with_delta_retry(op, max_attempts=3)
        assert result == "ok"
        assert len(calls) == 1

    def test_retries_on_concurrent_append(self):
        """op() raises DELTA_CONCURRENT_APPEND twice then returns 'ok'; result=='ok', called 3 times."""
        calls = []

        def op():
            calls.append(1)
            if len(calls) < 3:
                raise Exception("DELTA_CONCURRENT_APPEND error")
            return "ok"

        with patch("spark_quick_start.orchestration.delta_utils.time.sleep"):
            result = run_with_delta_retry(op, max_attempts=5, base_sleep=0.0)

        assert result == "ok"
        assert len(calls) == 3

    def test_raises_immediately_on_non_conflict(self):
        """op() raises ValueError('other'); re-raised without retry."""
        def op():
            raise ValueError("other")

        with pytest.raises(ValueError, match="other"):
            run_with_delta_retry(op, max_attempts=5)

    def test_raises_after_max_attempts(self):
        """op() always raises DELTA_CONCURRENT_APPEND; raises after max_attempts=3."""
        def op():
            raise Exception("DELTA_CONCURRENT_APPEND")

        with patch("spark_quick_start.orchestration.delta_utils.time.sleep"):
            with pytest.raises(Exception, match="DELTA_CONCURRENT_APPEND"):
                run_with_delta_retry(op, max_attempts=3, base_sleep=0.0)

    def test_max_attempts_respected(self):
        """Call count equals max_attempts when all attempts raise a conflict error."""
        calls = []

        def op():
            calls.append(1)
            raise Exception("DELTA_CONCURRENT_APPEND")

        with patch("spark_quick_start.orchestration.delta_utils.time.sleep"):
            with pytest.raises(Exception):
                run_with_delta_retry(op, max_attempts=3, base_sleep=0.0)

        assert len(calls) == 3


# ---------------------------------------------------------------------------
# TestWriteStagingData
# ---------------------------------------------------------------------------

class TestWriteStagingData:
    """write_staging_data reads its row count from Delta's own write-commit
    metadata (capture_write_statistics) instead of calling df.count() — no
    cache/unpersist dance needed any more, so these mock capture_write_statistics
    directly rather than df.count()/df.cache()."""

    def test_returns_row_count(self):
        """Row count comes from capture_write_statistics's return value."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        with patch(
            "spark_quick_start.orchestration.delta_utils.capture_write_statistics",
            return_value=5,
        ):
            result = write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())
        assert result == 5
        assert not df.method_calls

    def test_write_failure_propagates(self):
        """adapter.write_delta_overwrite raising is not swallowed."""
        adapter = MockPlatformAdapter()
        adapter.write_delta_overwrite = MagicMock(side_effect=RuntimeError("write failed"))
        df = MagicMock()

        with pytest.raises(RuntimeError, match="write failed"):
            write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())
        assert not df.method_calls

    def test_no_cache_or_count_called(self):
        """Regression: no df.cache()/df.count() — the whole point of reading
        row count from Delta commit metadata is to avoid the extra pass(es)
        over the data those calls used to force."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        with patch(
            "spark_quick_start.orchestration.delta_utils.capture_write_statistics",
            return_value=5,
        ):
            write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())

        assert not df.method_calls


# ---------------------------------------------------------------------------
# TestWriteStagingDataWithAdapter
# ---------------------------------------------------------------------------

class TestWriteStagingDataWithAdapter:
    """write_staging_data now requires an adapter for UC/path routing."""

    def test_calls_adapter_write_delta_overwrite(self):
        """adapter.write_delta_overwrite is called with the staging path."""
        adapter = MockPlatformAdapter()
        df = MagicMock()

        with patch(
            "spark_quick_start.orchestration.delta_utils.capture_write_statistics",
            return_value=7,
        ):
            result = write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())

        assert adapter.write_delta_overwrite_calls == [("/tmp/delta/entity", True)]
        assert result == 7
        assert not df.method_calls

    def test_skips_pre_version_lookup_when_table_does_not_exist(self):
        """First-ever write to a fresh path: delta_table_exists()==False (the
        MockPlatformAdapter default), so resolve_delta_table()/history() must
        not be called — capture_write_statistics gets pre_version=-1 directly."""
        adapter = MockPlatformAdapter()
        df = MagicMock()

        with patch(
            "spark_quick_start.orchestration.delta_utils.capture_write_statistics",
            return_value=3,
        ) as mock_capture:
            write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())

        assert adapter.resolve_delta_table_calls == []
        mock_capture.assert_called_once()
        assert mock_capture.call_args.args[2] == -1  # pre_version
        assert not df.method_calls

    def test_uc_name_routed_via_adapter(self):
        """UC name is passed directly to adapter.write_delta_overwrite — no path check in delta_utils."""
        adapter = MockPlatformAdapter()
        df = MagicMock()

        with patch(
            "spark_quick_start.orchestration.delta_utils.capture_write_statistics",
            return_value=2,
        ):
            write_staging_data(
                df,
                "catalog.schema.Silver_Orders__NB_Stage",
                adapter,
                _null_logger(),
            )

        assert adapter.write_delta_overwrite_calls == [
            ("catalog.schema.Silver_Orders__NB_Stage", True)
        ]
        assert not df.method_calls
