"""로거 설정 유틸리티."""

import logging
import os
from typing import Optional

from oracle_parquet_exporter.constants import LOG_DIR


def setup_logger(
    log_name_base: str,
    date_suffix: str,
    worker_id: Optional[int] = None,
    total_workers: Optional[int] = None,
    log_dir: str = LOG_DIR,
) -> logging.Logger:
    """로거 설정.

    - 메인 로거: 콘솔 + 파일
    - 워커 로거: 파일에 상세 로그, 콘솔에는 프리픽스 붙여서 출력

    Args:
        log_name_base: 로그 파일명 베이스 (예: OWNER_TABLE).
        date_suffix: 파일명에 붙는 날짜 접미사 (yyyymmdd).
        worker_id: 워커 번호 (0-based). None이면 메인 로거.
        total_workers: 전체 워커 수. 워커 프리픽스 표시에 사용.
        log_dir: 로그 파일 디렉토리. 빈 문자열이면 파일 로그 생략.

    Returns:
        구성된 Logger 인스턴스.
    """
    logger_name = f"OracleExporter_{worker_id}" if worker_id is not None else "OracleExporter"
    logger = logging.getLogger(logger_name)
    logger.setLevel(logging.INFO)
    logger.handlers = []

    # 워커 프리픽스 (1-based 표시)
    if worker_id is not None and total_workers is not None:
        prefix = f"[ Worker - {worker_id + 1}/{total_workers} ]"
        formatter = logging.Formatter(f'[%(asctime)s] {prefix} %(message)s', datefmt='%H:%M:%S')
    else:
        formatter = logging.Formatter('[%(asctime)s] %(message)s', datefmt='%H:%M:%S')

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    if log_dir:
        try:
            os.makedirs(log_dir, exist_ok=True)

            if worker_id is not None:
                log_filename = f"{log_name_base}_{date_suffix}_worker{worker_id + 1:02d}.log"
            else:
                log_filename = f"{log_name_base}_{date_suffix}.log"

            log_filepath = os.path.join(log_dir, log_filename)
            file_handler = logging.FileHandler(log_filepath, encoding='utf-8')
            file_handler.setFormatter(logging.Formatter('[%(asctime)s] %(message)s', datefmt='%H:%M:%S'))
            logger.addHandler(file_handler)
        except Exception as e:
            print(f"[Warning] Failed to create log file: {e}")
    return logger
