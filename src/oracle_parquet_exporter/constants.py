"""기본 설정값 및 네트워크 예외 정의 (원본 스크립트의 [사용자 설정 영역] 기본값)."""

import socket

BATCH_SIZE: int = 50000
NUM_WORKERS: int = 2  # 병렬 워커 수
MERGE_YN: str = "Y"   # 병렬 추출 후 파일 병합 여부 (Y: 병합, N: 개별 파일 유지)

# 재시도 설정
MAX_RETRIES: int = 3        # 최대 재시도 횟수
RETRY_DELAY: int = 5        # 재시도 간격 (초)

# 네트워크 관련 예외 (순간 끊김 시 발생)
NETWORK_EXCEPTIONS: tuple[type[BaseException], ...] = (
    socket.timeout,           # 소켓 타임아웃
    ConnectionResetError,     # 연결 리셋 (errno 104)
    BrokenPipeError,          # 파이프 끊김 (errno 32)
    ConnectionRefusedError,   # 연결 거부 (errno 111)
    ConnectionAbortedError,   # 연결 중단
)

LOG_DIR: str = "./logs"
OUTPUT_DIR: str = "./output"
