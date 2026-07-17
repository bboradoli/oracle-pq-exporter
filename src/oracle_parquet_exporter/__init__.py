"""oracle-pq-exporter — Oracle 테이블을 병렬 추출하여 Parquet으로 저장하는 도구.

oracledb Thin 모드 기반 (Oracle Client 불필요).
"""

__version__ = "0.1.1"

from oracle_parquet_exporter.config import DbConfig, ExportSettings
from oracle_parquet_exporter.exporter import ExportJob, export_data

__all__ = ["DbConfig", "ExportJob", "ExportSettings", "export_data", "__version__"]
