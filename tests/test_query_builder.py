"""query_builder 단위 테스트 — 생성 SQL 문자열 검증 (HANDOFF 5.1)."""

from oracle_parquet_exporter.query_builder import build_date_query, build_partition_query


class TestBuildPartitionQuery:
    def test_full_table(self):
        assert build_partition_query("OWNER", "TAB") == "SELECT * FROM OWNER.TAB"

    def test_with_partition(self):
        assert build_partition_query("OWNER", "TAB", "P202401") == \
            "SELECT * FROM OWNER.TAB PARTITION (P202401)"

    def test_with_partition_and_workers(self):
        assert build_partition_query("OWNER", "TAB", "P202401", worker_id=1, total_workers=4) == \
            "SELECT * FROM OWNER.TAB PARTITION (P202401) WHERE ORA_HASH(ROWID, 3) = 1"

    def test_full_table_with_workers(self):
        assert build_partition_query("OWNER", "TAB", None, worker_id=0, total_workers=2) == \
            "SELECT * FROM OWNER.TAB WHERE ORA_HASH(ROWID, 1) = 0"


class TestBuildDateQuery:
    def test_no_condition(self):
        assert build_date_query("OWNER", "TAB") == "SELECT * FROM OWNER.TAB"

    def test_date_condition(self):
        assert build_date_query("OWNER", "TAB", "REG_DATE", "20240101", "20240131") == \
            "SELECT * FROM OWNER.TAB WHERE REG_DATE BETWEEN 20240101 AND 20240131"

    def test_ilja_branch(self):
        """A 조건절 (일자) 분기."""
        assert build_date_query("OWNER", "TAB", "매출일자", "20240101", "20240131") == \
            "SELECT * FROM OWNER.TAB WHERE 매출일자 BETWEEN 20240101 AND 20240131"

    def test_ilsi_branch(self):
        """B 조건절 (일시) 분기."""
        assert build_date_query("OWNER", "TAB", "등록일시", "20240101", "20240131") == \
            "SELECT * FROM OWNER.TAB WHERE 등록일시 BETWEEN 20240101 AND 20240131"

    def test_condition_with_workers(self):
        assert build_date_query("OWNER", "TAB", "REG_DATE", "20240101", "20240131",
                                worker_id=2, total_workers=4) == \
            ("SELECT * FROM OWNER.TAB WHERE REG_DATE BETWEEN 20240101 AND 20240131"
             " AND ORA_HASH(ROWID, 3) = 2")

    def test_no_condition_with_workers(self):
        assert build_date_query("OWNER", "TAB", worker_id=0, total_workers=2) == \
            "SELECT * FROM OWNER.TAB WHERE ORA_HASH(ROWID, 1) = 0"

    def test_partial_condition_ignored(self):
        """조건 3요소가 모두 있어야 조건절 생성 (일부만 있으면 무시)."""
        assert build_date_query("OWNER", "TAB", "REG_DATE", "20240101", None) == \
            "SELECT * FROM OWNER.TAB"
