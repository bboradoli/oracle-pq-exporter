"""Oracle 타입 → Polars 스키마 매핑 및 NUMBER 정밀도 손실 방지 처리.

핵심 로직 (변경 금지 — HANDOFF.md 4.1):
    output_type_handler의 String fetch 조건 `(scale > 9) or (precision > 15)`은
    map_oracle_to_polars의 String 매핑 조건과 반드시 일치해야 한다.
    정밀도 손실은 fetch 단계에서 발생하므로 outputtypehandler 레벨에서 처리해야 함
    (Polars/Arrow 단계에서는 복구 불가).
"""

from typing import Any

import oracledb
import polars as pl


def output_type_handler(cursor, name, default_type, size, precision, scale):  # noqa: ANN001
    """NUMBER 컬럼의 정밀도 손실 방지를 위해 String으로 fetch.

    - scale > 9: 소수점 자릿수가 많은 경우
    - precision > 15: Float64 유효숫자(15.95자리) 초과 시
    """
    if default_type == oracledb.DB_TYPE_NUMBER:
        if (scale and scale > 9) or (precision and precision > 15):
            return cursor.var(str, arraysize=cursor.arraysize)
    return None


def map_oracle_to_polars(cursor_desc: list) -> dict[str, Any]:
    """Oracle 커서 description을 Polars 스키마 맵으로 변환.

    Args:
        cursor_desc: cursor.description (컬럼 메타데이터 목록).

    Returns:
        컬럼명 → Polars dtype 매핑 딕셔너리.
    """
    schema_map: dict[str, Any] = {}
    for col in cursor_desc:
        name, ora_type, precision, scale = col[0], col[1], col[4], col[5]

        if ora_type == oracledb.DB_TYPE_NUMBER:
            # String으로 fetch되는 경우: output_type_handler와 조건 일치시킴
            # - scale > 9: 소수점 자릿수가 많은 경우
            # - precision > 15: Float64 유효숫자 초과
            # - scale < 0: 음수 스케일
            if (scale is not None and (scale < 0 or scale > 9)) or \
               (precision is not None and precision > 15):
                schema_map[name] = pl.String
            elif precision is None or precision == 0:
                # precision 없으면 기본 NUMBER로 처리
                if scale is None or scale == 0:
                    schema_map[name] = pl.Decimal(precision=38, scale=0)
                else:
                    schema_map[name] = pl.Decimal(precision=38, scale=scale)
            else:
                p = min(precision, 38)
                s = scale if scale else 0
                schema_map[name] = pl.Decimal(precision=p, scale=s)

        elif ora_type in (oracledb.DB_TYPE_BINARY_FLOAT,):
            schema_map[name] = pl.Float32
        elif ora_type in (oracledb.DB_TYPE_BINARY_DOUBLE,):
            schema_map[name] = pl.Float64
        elif ora_type in (oracledb.DB_TYPE_VARCHAR, oracledb.DB_TYPE_CHAR,
                          oracledb.DB_TYPE_NVARCHAR, oracledb.DB_TYPE_NCHAR,
                          oracledb.DB_TYPE_CLOB, oracledb.DB_TYPE_NCLOB,
                          oracledb.DB_TYPE_LONG):
            schema_map[name] = pl.String
        elif ora_type in (oracledb.DB_TYPE_DATE, oracledb.DB_TYPE_TIMESTAMP):
            schema_map[name] = pl.Datetime(time_unit="us", time_zone="Asia/Seoul")
        elif ora_type in (oracledb.DB_TYPE_TIMESTAMP_TZ, oracledb.DB_TYPE_TIMESTAMP_LTZ):
            schema_map[name] = pl.Datetime(time_unit="us", time_zone="Asia/Seoul")
        elif ora_type in (oracledb.DB_TYPE_RAW, oracledb.DB_TYPE_LONG_RAW, oracledb.DB_TYPE_BLOB):
            schema_map[name] = pl.Binary
        elif ora_type == oracledb.DB_TYPE_BOOLEAN:
            schema_map[name] = pl.Boolean
        elif ora_type == oracledb.DB_TYPE_INTERVAL_DS:
            schema_map[name] = pl.Duration(time_unit="us")
        else:
            schema_map[name] = pl.String

    return schema_map
