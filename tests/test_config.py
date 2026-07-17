"""config 단위 테스트 — 로딩 우선순위 및 오류 처리."""

import pytest

from oracle_parquet_exporter.config import (
    ConfigError,
    ExportSettings,
    load_config_file,
    load_db_config,
    load_export_settings,
)


@pytest.fixture
def clean_env(monkeypatch):
    for k in ("OPQ_USER", "OPQ_PASSWORD", "OPQ_DSN"):
        monkeypatch.delenv(k, raising=False)


@pytest.fixture
def config_file(tmp_path):
    p = tmp_path / "config.toml"
    p.write_text(
        """
[oracle]
user = "file_user"
dsn = "filehost:1521/FILESVC"
password = "file_pass"

[export]
batch_size = 1234
num_workers = 7
merge = "N"
""",
        encoding="utf-8",
    )
    return str(p)


class TestLoadConfigFile:
    def test_explicit_missing_path_raises(self):
        with pytest.raises(ConfigError):
            load_config_file("/nonexistent/config.toml")

    def test_loads_toml(self, config_file):
        cfg = load_config_file(config_file)
        assert cfg["oracle"]["user"] == "file_user"
        assert cfg["export"]["batch_size"] == 1234


class TestLoadDbConfig:
    def test_cli_has_top_priority(self, clean_env, monkeypatch, config_file):
        monkeypatch.setenv("OPQ_USER", "env_user")
        monkeypatch.setenv("OPQ_PASSWORD", "env_pass")
        cfg = load_db_config(cli_user="cli_user", cli_dsn="clihost/SVC",
                             file_config=load_config_file(config_file))
        assert cfg.user == "cli_user"
        assert cfg.dsn == "clihost/SVC"
        assert cfg.password == "env_pass"  # password는 env > file

    def test_env_over_file(self, clean_env, monkeypatch, config_file):
        monkeypatch.setenv("OPQ_USER", "env_user")
        monkeypatch.setenv("OPQ_DSN", "envhost/SVC")
        cfg = load_db_config(file_config=load_config_file(config_file))
        assert cfg.user == "env_user"
        assert cfg.dsn == "envhost/SVC"
        assert cfg.password == "file_pass"

    def test_file_fallback(self, clean_env, config_file):
        cfg = load_db_config(file_config=load_config_file(config_file))
        assert (cfg.user, cfg.dsn, cfg.password) == ("file_user", "filehost:1521/FILESVC", "file_pass")

    def test_missing_user_raises(self, clean_env):
        with pytest.raises(ConfigError, match="user"):
            load_db_config(file_config={}, prompt_password=False)

    def test_missing_password_no_prompt_raises(self, clean_env):
        with pytest.raises(ConfigError, match="password"):
            load_db_config(cli_user="u", cli_dsn="d", file_config={}, prompt_password=False)


class TestLoadExportSettings:
    def test_defaults(self):
        s = load_export_settings({})
        assert s == ExportSettings()
        assert s.batch_size == 50000
        assert s.num_workers == 2
        assert s.merge == "Y"

    def test_file_overrides_defaults(self, config_file):
        s = load_export_settings(load_config_file(config_file))
        assert s.batch_size == 1234
        assert s.num_workers == 7
        assert s.merge == "N"
        assert s.max_retries == 3  # 파일에 없으면 기본값

    def test_cli_overrides_file(self, config_file):
        s = load_export_settings(load_config_file(config_file), num_workers=16, merge=None)
        assert s.num_workers == 16   # CLI 우선
        assert s.batch_size == 1234  # 파일값 유지
        assert s.merge == "N"        # None은 미지정 → 파일값
