"""retry 단위 테스트 — mock cursor 기반 재시도 시나리오 (HANDOFF 5.1)."""

import logging

import pytest

from oracle_parquet_exporter import retry as retry_mod
from oracle_parquet_exporter.retry import fetch_with_retry, is_network_error

logger = logging.getLogger("test_retry")


class FlakyCursor:
    """지정 횟수만큼 실패 후 성공하는 커서 스텁."""

    def __init__(self, failures, exception_factory):
        self.failures = failures
        self.exception_factory = exception_factory
        self.calls = 0

    def fetchmany(self, batch_size):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exception_factory()
        return [("row1",), ("row2",)]


def _os_error(errno_val):
    e = OSError(errno_val, "test error")
    return e


class TestIsNetworkError:
    def test_network_exceptions(self):
        assert is_network_error(ConnectionResetError())
        assert is_network_error(BrokenPipeError())
        assert is_network_error(ConnectionRefusedError())

    @pytest.mark.parametrize("errno_val", [110, 111, 113, 104, 32])
    def test_network_errnos(self, errno_val):
        assert is_network_error(_os_error(errno_val))

    def test_non_network_oserror(self):
        assert not is_network_error(_os_error(13))  # EACCES

    def test_non_network_exception(self):
        assert not is_network_error(ValueError("x"))


class TestFetchWithRetry:
    def test_two_failures_then_success(self):
        """2회 실패 후 성공 — 재시도로 복구."""
        cursor = FlakyCursor(2, ConnectionResetError)
        rows = fetch_with_retry(cursor, 100, logger, max_retries=3, retry_delay=0)
        assert rows == [("row1",), ("row2",)]
        assert cursor.calls == 3

    def test_max_retries_exceeded_raises(self):
        """최대 재시도 초과 시 예외 전파."""
        cursor = FlakyCursor(10, ConnectionResetError)
        with pytest.raises(ConnectionResetError):
            fetch_with_retry(cursor, 100, logger, max_retries=3, retry_delay=0)
        assert cursor.calls == 3

    def test_non_network_oserror_raises_immediately(self):
        """비네트워크 OSError는 즉시 전파 (재시도하지 않음)."""
        cursor = FlakyCursor(10, lambda: _os_error(13))
        with pytest.raises(OSError):
            fetch_with_retry(cursor, 100, logger, max_retries=3, retry_delay=0)
        assert cursor.calls == 1

    def test_network_errno_oserror_retried(self):
        """네트워크 errno의 OSError는 재시도 대상."""
        cursor = FlakyCursor(1, lambda: _os_error(113))  # no route to host
        rows = fetch_with_retry(cursor, 100, logger, max_retries=3, retry_delay=0)
        assert rows == [("row1",), ("row2",)]
        assert cursor.calls == 2

    def test_shutdown_flag_returns_none(self, monkeypatch):
        """종료 플래그 설정 시 fetch하지 않고 None 반환."""
        monkeypatch.setattr(retry_mod, "_shutdown_requested", True)
        cursor = FlakyCursor(0, ConnectionResetError)
        rows = fetch_with_retry(cursor, 100, logger, max_retries=3, retry_delay=0)
        assert rows is None
        assert cursor.calls == 0
