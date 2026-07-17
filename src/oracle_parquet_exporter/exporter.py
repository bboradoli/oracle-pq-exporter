"""추출 워커 및 메인 추출 함수 (날짜 조건 / 파티션 두 방식 통합).

원본 스크립트 2개(날짜/파티션 버전)의 검증된 추출 루프를 통합.
재시도·시그널 처리·0건 빈 parquet 생성·타이밍 측정은 파티션 버전 동작을 따른다.
"""

import os
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

import oracledb
import polars as pl
import pyarrow.parquet as pq

from oracle_parquet_exporter import retry as retry_mod
from oracle_parquet_exporter.config import DbConfig, ExportSettings
from oracle_parquet_exporter.logging_utils import setup_logger
from oracle_parquet_exporter.merger import merge_parquet_files
from oracle_parquet_exporter.query_builder import build_date_query, build_partition_query
from oracle_parquet_exporter.retry import fetch_with_retry
from oracle_parquet_exporter.schema_mapper import map_oracle_to_polars, output_type_handler


@dataclass(frozen=True)
class ExportJob:
    """추출 대상 정의 (모드 + 조건).

    Attributes:
        mode: "date"(날짜 조건) 또는 "partition"(파티션).
        owner: DB Owner (스키마명).
        table_name: 테이블명.
        partition_nm: 파티션명 (partition 모드).
        target_col: 조회 조건 컬럼명 (date 모드).
        start_date: 시작 일자 (date 모드).
        end_date: 종료 일자 (date 모드).
    """

    mode: str
    owner: str
    table_name: str
    partition_nm: Optional[str] = None
    target_col: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None

    def __post_init__(self) -> None:
        if self.mode not in ("date", "partition"):
            raise ValueError(f"Unsupported mode: {self.mode}")

    @property
    def file_name_base(self) -> str:
        """출력/로그 파일명 베이스 (파티션 모드는 파티션명 포함)."""
        if self.mode == "partition" and self.partition_nm:
            return f"{self.owner}_{self.table_name}_{self.partition_nm}"
        return f"{self.owner}_{self.table_name}"

    def build_query(self, worker_id: Optional[int] = None, total_workers: Optional[int] = None) -> str:
        """모드에 맞는 추출 쿼리 생성."""
        if self.mode == "partition":
            return build_partition_query(self.owner, self.table_name, self.partition_nm,
                                         worker_id, total_workers)
        return build_date_query(self.owner, self.table_name,
                                self.target_col, self.start_date, self.end_date,
                                worker_id, total_workers)

    def date_suffix(self) -> str:
        """파일명 날짜 접미사 결정 (date 모드는 start_date 기준, 그 외 오늘 날짜)."""
        if self.mode == "date" and self.start_date:
            return self.start_date.replace('-', '')
        return datetime.now().strftime("%Y%m%d")


def extract_worker(
    job: ExportJob,
    db_config: dict[str, str],
    settings: ExportSettings,
    worker_id: int,
    total_workers: int,
    output_dir: str,
    date_suffix: str,
) -> dict[str, Any]:
    """단일 워커의 추출 작업.

    ProcessPoolExecutor에서 호출되는 함수.

    Args:
        job: 추출 대상 정의.
        db_config: oracledb.connect()용 접속 정보 딕셔너리.
        settings: 추출 동작 설정.
        worker_id: 워커 번호 (0-based).
        total_workers: 전체 워커 수.
        output_dir: 출력 디렉토리.
        date_suffix: 파일명 날짜 접미사.

    Returns:
        worker_id, rows, file, elapsed, error 키를 가진 결과 딕셔너리.
    """
    file_name_base = job.file_name_base

    # 워커별 출력 파일
    if total_workers > 1:
        filename = f"{file_name_base}_{date_suffix}_part{worker_id + 1:02d}.parquet"
    else:
        filename = f"{file_name_base}_{date_suffix}.parquet"

    output_file = os.path.join(output_dir, filename)

    # 워커별 로거 (total_workers 전달)
    logger = setup_logger(
        file_name_base, date_suffix,
        worker_id if total_workers > 1 else None,
        total_workers if total_workers > 1 else None,
        log_dir=settings.log_dir,
    )

    # 쿼리 생성
    query = job.build_query(worker_id if total_workers > 1 else None,
                            total_workers if total_workers > 1 else None)

    oracledb.defaults.fetch_lobs = False

    # 시작 로그 (간결하게)
    if job.mode == "partition" and job.partition_nm:
        logger.info(f"Start (partition: {job.partition_nm})")
    elif job.mode == "date" and job.target_col and job.start_date and job.end_date:
        logger.info(f"Start (condition: {job.target_col} {job.start_date}~{job.end_date})")
    else:
        logger.info("Start")

    start_time = time.time()
    writer = None
    total_rows = 0

    # 타이밍 측정용
    time_fetch = 0
    time_convert = 0
    time_write = 0

    try:
        with oracledb.connect(**db_config) as conn:
            with conn.cursor() as cursor:
                cursor.prefetchrows = settings.batch_size
                cursor.arraysize = settings.batch_size
                cursor.outputtypehandler = output_type_handler

                logger.info("Query Running...")
                cursor.execute(query)

                polars_type_map = map_oracle_to_polars(cursor.description)
                columns = [col[0] for col in cursor.description]

                # 첫 번째 fetch로 데이터 존재 여부 확인 (재시도 로직 포함)
                t0 = time.time()
                rows = fetch_with_retry(cursor, settings.batch_size, logger,
                                        settings.max_retries, settings.retry_delay)
                time_fetch += time.time() - t0

                # 종료 요청 확인
                if rows is None or retry_mod.shutdown_requested():
                    logger.warning("Job aborted due to shutdown request")
                    return {'worker_id': worker_id, 'rows': total_rows, 'file': output_file, 'error': 'shutdown_requested'}  # noqa: E501

                if not rows:
                    # 0건인 경우: 스키마만으로 빈 parquet 파일 생성
                    logger.info("0 rows fetched - creating empty parquet file")
                    empty_df = pl.DataFrame(schema=polars_type_map)
                    empty_table = empty_df.to_arrow()
                    writer = pq.ParquetWriter(output_file, empty_table.schema, compression='snappy')
                    writer.write_table(empty_table)
                else:
                    # 데이터가 있는 경우: 기존 로직 수행
                    while True:
                        # Convert
                        t0 = time.time()
                        df = pl.DataFrame(
                            rows,
                            schema=columns,
                            orient="row",
                            schema_overrides=polars_type_map
                        )

                        table = df.to_arrow()
                        time_convert += time.time() - t0

                        # Write
                        t0 = time.time()
                        if writer is None:
                            writer = pq.ParquetWriter(output_file, table.schema, compression='snappy')

                        writer.write_table(table)
                        time_write += time.time() - t0

                        total_rows += len(rows)
                        elapsed = time.time() - start_time

                        logger.info(f"{total_rows:,}rows ({elapsed:.0f} sec)")

                        del rows, df, table

                        # 종료 요청 확인
                        if retry_mod.shutdown_requested():
                            logger.warning("Job aborted due to shutdown request")
                            break

                        # Fetch (재시도 로직 포함)
                        t0 = time.time()
                        rows = fetch_with_retry(cursor, settings.batch_size, logger,
                                                settings.max_retries, settings.retry_delay)
                        time_fetch += time.time() - t0

                        if not rows:
                            break

    except oracledb.DatabaseError as e:
        error, = e.args
        logger.error(f"Oracle Error: {error.message}")
        return {'worker_id': worker_id, 'rows': 0, 'file': None, 'error': str(error.message)}
    except Exception as e:
        logger.error(f"Error: {e}")
        return {'worker_id': worker_id, 'rows': 0, 'file': None, 'error': str(e)}
    finally:
        if writer:
            writer.close()

    elapsed = time.time() - start_time

    if total_rows > 0:
        logger.info(f"Success {total_rows:,} rows ({elapsed:.1f} sec)")
        logger.info(f"  Fetch: {time_fetch:.1f}s | Convert: {time_convert:.1f}s | Write: {time_write:.1f}s")
    else:
        logger.info(f"Success 0 rows - empty file created ({elapsed:.1f} sec)")

    return {
        'worker_id': worker_id,
        'rows': total_rows,
        'file': output_file,
        'elapsed': elapsed,
        'error': None
    }


def export_data(
    job: ExportJob,
    db_config: DbConfig,
    settings: Optional[ExportSettings] = None,
) -> list[dict[str, Any]]:
    """메인 추출 함수.

    num_workers=1이면 단일 스레드, >1이면 병렬 처리.
    merge="Y"이면 병합, "N"이면 개별 파일 유지.

    Args:
        job: 추출 대상 정의 (모드 + 조건).
        db_config: Oracle 접속 정보.
        settings: 추출 동작 설정. None이면 기본값 사용.

    Returns:
        워커별 결과 딕셔너리 목록.
    """
    if settings is None:
        settings = ExportSettings()

    num_workers = settings.num_workers
    merge_yn = settings.merge

    # 날짜 접미사 결정
    date_suffix = job.date_suffix()

    file_name_base = job.file_name_base
    final_filename = f"{file_name_base}_{date_suffix}.parquet"

    # 출력 디렉토리 설정
    os.makedirs(settings.output_dir, exist_ok=True)

    # merge_yn 값 정규화 (대소문자 무관하게 처리)
    do_merge = merge_yn.upper() == "Y"

    if num_workers > 1 and do_merge:
        # 병렬 처리 + 병합: 임시 서브디렉토리에 분할 파일 저장
        temp_dir = os.path.join(settings.output_dir, f".tmp_{file_name_base}_{date_suffix}")
        os.makedirs(temp_dir, exist_ok=True)
        output_dir = temp_dir
    else:
        # 단일 워커 또는 병합하지 않음: 최종 디렉토리에 바로 저장
        output_dir = settings.output_dir

    final_output_file = os.path.join(settings.output_dir, final_filename)

    # 메인 로거
    logger = setup_logger(file_name_base, date_suffix, log_dir=settings.log_dir)

    logger.info("=" * 60)
    if job.mode == "partition":
        logger.info(f"Table     : {job.owner}.{job.table_name}")
        if job.partition_nm:
            logger.info(f"Partition : {job.partition_nm}")
        logger.info(f"Worker    : {num_workers} workers")
        logger.info(f"Merge     : {merge_yn.upper()}")
        if num_workers > 1 and do_merge:
            logger.info(f"File      : {final_output_file}")
        else:
            logger.info(f"Output    : {output_dir}")
    else:
        logger.info(f"Table : {job.owner}.{job.table_name}")
        if job.target_col:
            logger.info(f"Where : {job.target_col} BETWEEN '{job.start_date}' AND '{job.end_date}'")
        logger.info(f"Worker : {num_workers} workers")
        logger.info(f"Merge  : {merge_yn.upper()}")
        if num_workers > 1 and do_merge:
            logger.info(f"File : {final_output_file}")
        else:
            logger.info(f"Output : {output_dir}")
    logger.info("=" * 60)

    start_total = time.time()

    db_dict = db_config.as_dict()

    if num_workers == 1:
        # 단일 스레드 실행
        result = extract_worker(
            job, db_dict, settings,
            worker_id=0, total_workers=1,
            output_dir=output_dir, date_suffix=date_suffix
        )
        results = [result]
    else:
        # 병렬 실행
        results = []
        with ProcessPoolExecutor(max_workers=num_workers) as executor:
            futures = {
                executor.submit(
                    extract_worker,
                    job, db_dict, settings,
                    worker_id=i, total_workers=num_workers,
                    output_dir=output_dir, date_suffix=date_suffix
                ): i for i in range(num_workers)
            }

            for future in as_completed(futures):
                result = future.result()
                results.append(result)

                if result['error']:
                    logger.error(f"[W{result['worker_id'] + 1}] Error: {result['error']}")

        # 병렬 추출 완료 후 파일 병합 (merge_yn이 Y인 경우에만)
        if do_merge:
            part_files = [r['file'] for r in results if r['error'] is None and r['file']]
            if part_files:
                merge_parquet_files(part_files, final_output_file, logger,
                                    batch_size=settings.batch_size)

                # 임시 디렉토리 삭제
                try:
                    os.rmdir(temp_dir)
                except OSError:
                    pass  # 디렉토리가 비어있지 않으면 무시
        else:
            # 병합하지 않는 경우: 개별 파일 목록 출력
            logger.info("-" * 60)
            logger.info("Generated part files (merge skipped):")
            for r in sorted(results, key=lambda x: x['worker_id']):
                if r['error'] is None and r['file']:
                    logger.info(f"  - {os.path.basename(r['file'])} ({r['rows']:,} rows)")

    # 최종 집계
    total_rows = sum(r['rows'] for r in results if r['error'] is None)
    total_time = time.time() - start_total
    throughput = total_rows / total_time if total_time > 0 else 0

    logger.info("=" * 60)
    logger.info(f"Total {total_rows:,} rows | {total_time:.1f} sec | {throughput:,.0f} rows/sec")
    if num_workers == 1 or do_merge:
        logger.info(f"Final file: {final_output_file}")
    else:
        logger.info(f"Output dir: {output_dir} ({num_workers} part files)")

    return results
