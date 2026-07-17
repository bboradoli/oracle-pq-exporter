"""추출 쿼리 생성 (날짜 조건 / 파티션 두 방식)."""

from typing import Optional


def build_date_query(
    owner: str,
    table_name: str,
    target_col: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    worker_id: Optional[int] = None,
    total_workers: Optional[int] = None,
) -> str:
    """쿼리 생성 (조건절 + 병렬 분할 지원).

    Args:
        owner: DB Owner (스키마명).
        table_name: 테이블명.
        target_col: 조회 조건 컬럼명.
        start_date: 시작 일자.
        end_date: 종료 일자.
        worker_id: 워커 번호 (0-based). ORA_HASH 분할 조건에 사용.
        total_workers: 전체 워커 수.

    Returns:
        생성된 SELECT 쿼리 문자열.
    """
    full_table_name = f"{owner}.{table_name}"

    conditions = []

    # 날짜 조건
    if target_col and start_date and end_date:
        if "일자" in target_col:
            # A 조건절 (일자)
            conditions.append(f"{target_col} BETWEEN {start_date} AND {end_date}")
        elif "일시" in target_col:
            # B 조건절 (일시)
            conditions.append(f"{target_col} BETWEEN {start_date} AND {end_date}")
        else:
            # 기존 조건절
            conditions.append(f"{target_col} BETWEEN {start_date} AND {end_date}")

    # 병렬 분할 조건 (ORA_HASH)
    if worker_id is not None and total_workers is not None:
        conditions.append(f"ORA_HASH(ROWID, {total_workers - 1}) = {worker_id}")

    if conditions:
        where_clause = " AND ".join(conditions)
        query = f"SELECT * FROM {full_table_name} WHERE {where_clause}"
    else:
        query = f"SELECT * FROM {full_table_name}"

    return query


def build_partition_query(
    owner: str,
    table_name: str,
    partition_nm: Optional[str] = None,
    worker_id: Optional[int] = None,
    total_workers: Optional[int] = None,
) -> str:
    """쿼리 생성 (파티션 조회 + 병렬 분할 지원).

    Args:
        owner: DB Owner (스키마명).
        table_name: 테이블명.
        partition_nm: 파티션명. None이면 전체 테이블 조회.
        worker_id: 워커 번호 (0-based). ORA_HASH 분할 조건에 사용.
        total_workers: 전체 워커 수.

    Returns:
        생성된 SELECT 쿼리 문자열.
    """
    full_table_name = f"{owner}.{table_name}"

    # 파티션 지정 여부에 따라 FROM 절 구성
    if partition_nm:
        from_clause = f"{full_table_name} PARTITION ({partition_nm})"
    else:
        from_clause = full_table_name

    # 병렬 분할 조건 (ORA_HASH)
    if worker_id is not None and total_workers is not None:
        query = f"SELECT * FROM {from_clause} WHERE ORA_HASH(ROWID, {total_workers - 1}) = {worker_id}"
    else:
        query = f"SELECT * FROM {from_clause}"

    return query
