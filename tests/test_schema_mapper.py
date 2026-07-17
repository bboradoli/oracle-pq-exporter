"""schema_mapper 단위 테스트 — precision/scale 조합별 매핑 검증 (HANDOFF 5.1)."""

import oracledb
import polars as pl
import pytest

from oracle_parquet_exporter.schema_mapper import map_oracle_to_polars, output_type_handler


def _desc(name, ora_type, precision, scale):
    """cursor.description 형식의 7-튜플 생성 (col[0], col[1], col[4], col[5] 사용)."""
    return (name, ora_type, None, None, precision, scale, True)


class FakeCursor:
    """output_type_handler 테스트용 커서 스텁."""

    arraysize = 1000

    def __init__(self):
        self.var_calls = []

    def var(self, typ, arraysize=None):
        self.var_calls.append((typ, arraysize))
        return f"var({typ.__name__})"


class TestMapOracleToPolars:
    """NUMBER precision/scale 조합별 Polars dtype 매핑."""

    @pytest.mark.parametrize("precision,scale,expected", [
        (19, 4, pl.String),                          # precision > 15 → String (정밀도 보존)
        (15, 4, pl.Decimal(precision=15, scale=4)),  # 경계값: 15자리는 Decimal
        (38, 10, pl.String),                         # scale > 9 → String
        (None, None, pl.Decimal(precision=38, scale=0)),  # precision 없음 → 기본 NUMBER
        (10, -2, pl.String),                         # scale < 0 → String
        (16, 0, pl.String),                          # precision 16 → String
        (9, 9, pl.Decimal(precision=9, scale=9)),    # 양쪽 경계 이내 → Decimal
        (0, None, pl.Decimal(precision=38, scale=0)),  # precision 0 → 기본 NUMBER
    ])
    def test_number_mapping(self, precision, scale, expected):
        desc = [_desc("COL", oracledb.DB_TYPE_NUMBER, precision, scale)]
        assert map_oracle_to_polars(desc)["COL"] == expected

    def test_varchar_maps_to_string(self):
        desc = [_desc("NM", oracledb.DB_TYPE_VARCHAR, None, None)]
        assert map_oracle_to_polars(desc)["NM"] == pl.String

    def test_date_maps_to_datetime_seoul(self):
        desc = [_desc("DT", oracledb.DB_TYPE_DATE, None, None)]
        assert map_oracle_to_polars(desc)["DT"] == pl.Datetime(time_unit="us", time_zone="Asia/Seoul")


class TestOutputTypeHandler:
    """String fetch 조건이 map_oracle_to_polars의 String 매핑과 일치하는지 검증."""

    @pytest.mark.parametrize("precision,scale,should_be_string", [
        (19, 4, True),    # precision > 15
        (15, 4, False),
        (38, 10, True),   # scale > 9
        (None, None, False),
        (16, 0, True),
        (9, 9, False),
    ])
    def test_string_fetch_condition(self, precision, scale, should_be_string):
        cursor = FakeCursor()
        result = output_type_handler(cursor, "COL", oracledb.DB_TYPE_NUMBER,
                                     None, precision, scale)
        if should_be_string:
            assert result == "var(str)"
            assert cursor.var_calls == [(str, cursor.arraysize)]
        else:
            assert result is None

    def test_non_number_type_ignored(self):
        cursor = FakeCursor()
        assert output_type_handler(cursor, "NM", oracledb.DB_TYPE_VARCHAR, None, None, None) is None

    @pytest.mark.parametrize("precision,scale", [
        (19, 4), (15, 4), (38, 10), (16, 0), (9, 9), (20, 10),
    ])
    def test_handler_and_mapper_conditions_match(self, precision, scale):
        """핵심 불변식: String fetch ↔ String 매핑 조건 일치 (HANDOFF 4.1)."""
        cursor = FakeCursor()
        fetched_as_string = output_type_handler(
            cursor, "COL", oracledb.DB_TYPE_NUMBER, None, precision, scale) is not None
        mapped = map_oracle_to_polars([_desc("COL", oracledb.DB_TYPE_NUMBER, precision, scale)])["COL"]
        assert fetched_as_string == (mapped == pl.String)
