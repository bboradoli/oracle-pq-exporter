"""분할 parquet 파일 병합 (스트리밍 방식)."""

import logging
import os
import time

import pyarrow as pa
import pyarrow.parquet as pq

from oracle_parquet_exporter.constants import BATCH_SIZE


def merge_parquet_files(
    part_files: list[str],
    output_file: str,
    logger: logging.Logger,
    batch_size: int = BATCH_SIZE,
) -> int:
    """분할된 parquet 파일들을 하나로 병합.

    메모리 효율을 위해 스트리밍 방식으로 병합.

    Args:
        part_files: 병합할 파트 파일 경로 목록.
        output_file: 최종 출력 파일 경로.
        logger: 로거 인스턴스.
        batch_size: 병합 시 배치 크기.

    Returns:
        병합된 총 row 수.
    """
    logger.info(f"Merging files ({len(part_files)} files)")

    writer = None
    total_rows = 0
    start_time = time.time()

    try:
        for part_file in sorted(part_files):
            if not os.path.exists(part_file):
                continue

            # 파일별로 읽어서 쓰기 (메모리 효율)
            parquet_file = pq.ParquetFile(part_file)

            for batch in parquet_file.iter_batches(batch_size=batch_size):
                table = pa.Table.from_batches([batch])

                if writer is None:
                    writer = pq.ParquetWriter(output_file, table.schema, compression='snappy')

                writer.write_table(table)
                total_rows += table.num_rows

            # 원본 파트 파일 삭제
            os.remove(part_file)
            logger.info(f"  Merged: {os.path.basename(part_file)}")

    finally:
        if writer:
            writer.close()

    elapsed = time.time() - start_time
    logger.info(f"Merging completed: {total_rows:,} rows ({elapsed:.1f} sec)")

    return total_rows
