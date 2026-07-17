"""접속 설정 및 추출 설정 로딩 (자격증명 외부화).

로딩 우선순위 (HANDOFF.md 섹션 3):
    1. CLI 인자: --user, --dsn (password는 CLI 인자로 받지 않음 — 셸 히스토리 노출 방지)
    2. 환경변수: OPQ_USER, OPQ_PASSWORD, OPQ_DSN
    3. 설정 파일: --config path/to/config.toml 또는 기본 경로 ~/.config/opq-export/config.toml
    4. password가 어디에도 없으면 getpass로 프롬프트 입력
"""

import getpass
import os
import sys
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any, Optional

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

from oracle_parquet_exporter.constants import (
    BATCH_SIZE,
    LOG_DIR,
    MAX_RETRIES,
    MERGE_YN,
    NUM_WORKERS,
    OUTPUT_DIR,
    RETRY_DELAY,
)

DEFAULT_CONFIG_PATH = Path.home() / ".config" / "opq-export" / "config.toml"


class ConfigError(Exception):
    """설정 로딩 실패 예외."""


@dataclass
class DbConfig:
    """Oracle 접속 정보."""

    user: str
    password: str
    dsn: str

    def as_dict(self) -> dict[str, str]:
        """oracledb.connect(**kwargs)용 딕셔너리 반환."""
        return {"user": self.user, "password": self.password, "dsn": self.dsn}


@dataclass
class ExportSettings:
    """추출 동작 설정 (기본값은 원본 스크립트 값 유지)."""

    batch_size: int = BATCH_SIZE
    num_workers: int = NUM_WORKERS
    merge: str = MERGE_YN
    output_dir: str = OUTPUT_DIR
    log_dir: str = LOG_DIR
    max_retries: int = MAX_RETRIES
    retry_delay: int = RETRY_DELAY


def load_config_file(config_path: Optional[str] = None) -> dict[str, Any]:
    """TOML 설정 파일 로드.

    Args:
        config_path: 명시적 설정 파일 경로. None이면 기본 경로 사용 (없으면 빈 설정).

    Returns:
        파싱된 설정 딕셔너리. 파일이 없으면 빈 딕셔너리 (명시적 경로 제외).

    Raises:
        ConfigError: 명시적으로 지정한 파일이 없거나 파싱 실패 시.
    """
    if config_path is not None:
        path = Path(config_path)
        if not path.is_file():
            raise ConfigError(f"Config file not found: {path}")
    else:
        path = DEFAULT_CONFIG_PATH
        if not path.is_file():
            return {}

    try:
        with open(path, "rb") as f:
            return tomllib.load(f)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"Failed to parse config file ({path}): {e}") from e


def load_db_config(
    cli_user: Optional[str] = None,
    cli_dsn: Optional[str] = None,
    file_config: Optional[dict[str, Any]] = None,
    prompt_password: bool = True,
) -> DbConfig:
    """우선순위에 따라 Oracle 접속 정보를 로드.

    Args:
        cli_user: CLI로 받은 user (최우선).
        cli_dsn: CLI로 받은 dsn (최우선).
        file_config: load_config_file() 결과. None이면 빈 설정으로 처리.
        prompt_password: password 미설정 시 getpass 프롬프트 사용 여부.

    Returns:
        완성된 DbConfig.

    Raises:
        ConfigError: user/dsn을 어디에서도 찾지 못한 경우,
            또는 password가 없고 prompt_password=False인 경우.
    """
    oracle_cfg = (file_config or {}).get("oracle", {})

    user = cli_user or os.environ.get("OPQ_USER") or oracle_cfg.get("user")
    dsn = cli_dsn or os.environ.get("OPQ_DSN") or oracle_cfg.get("dsn")
    password = os.environ.get("OPQ_PASSWORD") or oracle_cfg.get("password")

    if not user:
        raise ConfigError("user is not configured. Use --user, the OPQ_USER environment variable, or a config file.")
    if not dsn:
        raise ConfigError("dsn is not configured. Use --dsn, the OPQ_DSN environment variable, or a config file.")

    if not password:
        if not prompt_password:
            raise ConfigError("password is not configured. Use the OPQ_PASSWORD environment variable or a config file.")
        password = getpass.getpass(f"Oracle password for {user}: ")

    return DbConfig(user=user, password=password, dsn=dsn)


def load_export_settings(
    file_config: Optional[dict[str, Any]] = None,
    **cli_overrides: Any,
) -> ExportSettings:
    """추출 설정 로드 (기본값 ← 설정 파일 [export] ← CLI 순으로 오버라이드).

    Args:
        file_config: load_config_file() 결과. None이면 빈 설정으로 처리.
        **cli_overrides: CLI로 받은 오버라이드 값 (None은 미지정으로 간주).

    Returns:
        완성된 ExportSettings.
    """
    export_cfg = (file_config or {}).get("export", {})

    values: dict[str, Any] = {}
    for f in fields(ExportSettings):
        if cli_overrides.get(f.name) is not None:
            values[f.name] = cli_overrides[f.name]
        elif f.name in export_cfg:
            values[f.name] = export_cfg[f.name]

    return ExportSettings(**values)
