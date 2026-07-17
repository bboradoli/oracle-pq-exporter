"""NUMBER 정밀도 회귀 테스트 (HANDOFF 5.2 필수).

실제 운영에서 손실이 발생했던 NUMBER(19,4) 값으로 회귀 검증:
    - float 경로를 타면 손실됨을 확인 (문제 재현)
    - String 경로 → Polars String → Parquet 왕복 후 원본과 정확히 일치함을 검증
"""

import oracledb
import polars as pl
import pytest

from oracle_parquet_exporter.schema_mapper import map_oracle_to_polars, output_type_handler

# NUMBER(19,4) 시뮬레이션 — String 경로를 타야 하며 값이 정확히 보존되어야 함
REGRESSION_VALUES = ["813224649805.2459", "916901520805.3305"]
LOSSY_VALUES = ["813224649805.2458", "916901520805.3304"]  # float 경로 통과 시 손실된 값


def _desc(name, ora_type, precision, scale):
    return (name, ora_type, None, None, precision, scale, True)


class TestProblemReproduction:
    """float 경로를 타면 손실됨을 확인 (문제 재현)."""

    @pytest.mark.parametrize("original,lossy", list(zip(REGRESSION_VALUES, LOSSY_VALUES)))
    def test_float_path_loses_precision(self, original, lossy):
        # Float64로 fetch된 값을 Decimal(19,4)로 변환하는 (수정 전) 경로 시뮬레이션
        via_float = pl.Series([float(original)]).cast(pl.Decimal(precision=19, scale=4))
        assert str(via_float[0]) == lossy      # 실제 손실 재현
        assert str(via_float[0]) != original   # 원본과 불일치


class TestStringPathPreservation:
    """String 경로 → Parquet 왕복 후 원본 문자열과 정확히 일치."""

    def test_number_19_4_takes_string_path(self):
        """NUMBER(19,4)는 fetch/매핑 모두 String 경로를 타야 함."""
        cursor_stub = type("C", (), {"arraysize": 100, "var": lambda self, t, arraysize: "str_var"})()
        assert output_type_handler(cursor_stub, "AMT", oracledb.DB_TYPE_NUMBER, None, 19, 4) == "str_var"
        assert map_oracle_to_polars([_desc("AMT", oracledb.DB_TYPE_NUMBER, 19, 4)])["AMT"] == pl.String

    def test_parquet_roundtrip_preserves_values(self, tmp_path):
        """String → Parquet 저장 → 재로드 왕복에서 값이 정확히 보존."""
        path = tmp_path / "regression.parquet"
        df = pl.DataFrame(
            [(v,) for v in REGRESSION_VALUES],
            schema=["AMT"],
            orient="row",
            schema_overrides={"AMT": pl.String},
        )
        # 원본 추출 로직과 동일하게 Arrow 경유 snappy 압축 저장
        import pyarrow.parquet as pq
        table = df.to_arrow()
        writer = pq.ParquetWriter(str(path), table.schema, compression="snappy")
        writer.write_table(table)
        writer.close()

        loaded = pl.read_parquet(path)
        assert loaded["AMT"].to_list() == REGRESSION_VALUES
