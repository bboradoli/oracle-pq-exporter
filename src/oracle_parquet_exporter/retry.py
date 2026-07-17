"""네트워크 재시도 로직 및 시그널 핸들링.

핵심 로직 (변경 금지 — HANDOFF.md 4.2/4.3):
    - 재시도 대상은 Python 예외 레벨 (Oracle 에러코드 ORA-xxxxx 기반이 아님 — 의도된 설계)
    - SIGINT/SIGTERM → _shutdown_requested 플래그 → 현재 배치 완료 후 정리 종료
    - 시그널 등록은 cli.py의 main에서 수행
"""

import logging
import signal
import time
from typing import Any, Optional

from oracle_parquet_exporter.constants import MAX_RETRIES, NETWORK_EXCEPTIONS, RETRY_DELAY

# 종료 플래그 (시그널 핸들링용)
_shutdown_requested = False


def signal_handler(signum: int, frame: Any) -> None:
    """시그널 핸들러 - 종료 요청 플래그 설정."""
    global _shutdown_requested
    _shutdown_requested = True
    sig_name = signal.Signals(signum).name
    print(f"\n[{sig_name}] Shutdown requested. Exiting after the current batch completes...")


def shutdown_requested() -> bool:
    """종료 요청 플래그 조회."""
    return _shutdown_requested


def is_network_error(exception: BaseException) -> bool:
    """네트워크 관련 오류인지 확인."""
    # 순수 네트워크 예외
    if isinstance(exception, NETWORK_EXCEPTIONS):
        return True
    # OSError 중 네트워크 관련 errno
    if isinstance(exception, OSError):
        network_errnos = [110, 111, 113, 104, 32]  # timeout, refused, no route, reset, broken pipe
        return exception.errno in network_errnos
    return False


def fetch_with_retry(
    cursor: Any,
    batch_size: int,
    logger: logging.Logger,
    max_retries: Optional[int] = None,
    retry_delay: Optional[int] = None,
) -> Optional[list]:
    """재시도 로직이 포함된 fetch 함수.

    네트워크 끊김 시 max_retries 횟수만큼 재시도.

    Args:
        cursor: 실행 중인 oracledb 커서.
        batch_size: fetchmany 배치 크기.
        logger: 로거 인스턴스.
        max_retries: 최대 재시도 횟수. None이면 MAX_RETRIES 사용.
        retry_delay: 재시도 간격(초). None이면 RETRY_DELAY 사용.

    Returns:
        fetch된 row 목록. 종료 요청 시 None.
    """
    if max_retries is None:
        max_retries = MAX_RETRIES
    if retry_delay is None:
        retry_delay = RETRY_DELAY

    last_exception = None

    for attempt in range(max_retries):
        if _shutdown_requested:
            logger.warning("Fetch aborted due to shutdown request")
            return None

        try:
            return cursor.fetchmany(batch_size)
        except NETWORK_EXCEPTIONS as e:
            last_exception = e
            if attempt < max_retries - 1:
                logger.warning(f"Network error ({type(e).__name__}), retrying in {retry_delay}s ({attempt + 1}/{max_retries})")  # noqa: E501
                time.sleep(retry_delay)
            else:
                logger.error(f"Network error, retries exhausted: {e}")
                raise
        except OSError as e:
            if is_network_error(e) and attempt < max_retries - 1:
                last_exception = e
                logger.warning(f"Network error (errno {e.errno}), retrying in {retry_delay}s ({attempt + 1}/{max_retries})")  # noqa: E501
                time.sleep(retry_delay)
            else:
                raise

    raise last_exception
