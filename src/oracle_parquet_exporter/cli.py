"""CLI 엔트리포인트 — opq-export 단일 명령 + 서브커맨드(partition/date)."""

import argparse
import signal
import sys
from typing import Optional

from oracle_parquet_exporter import __version__
from oracle_parquet_exporter.config import (
    ConfigError,
    load_config_file,
    load_db_config,
    load_export_settings,
)
from oracle_parquet_exporter.constants import MERGE_YN, NUM_WORKERS
from oracle_parquet_exporter.exporter import ExportJob, export_data
from oracle_parquet_exporter.retry import signal_handler


def _add_common_options(sp: argparse.ArgumentParser) -> None:
    """서브커맨드 공통 옵션 추가."""
    sp.add_argument("-w", "--workers", type=int, default=None, dest="num_workers",
                    help=f"Number of parallel workers (default: {NUM_WORKERS}, recommended: 8~16)")
    sp.add_argument("-m", "--merge", type=str, default=None, choices=['Y', 'N', 'y', 'n'],
                    help=f"Merge part files after parallel extraction (default: {MERGE_YN})")

    conn = sp.add_argument_group("connection options")
    conn.add_argument("--user", default=None, help="Oracle user (password is never accepted via CLI)")
    conn.add_argument("--dsn", default=None, help="Oracle DSN (host:port/service)")
    conn.add_argument("--config", default=None, metavar="PATH",
                      help="Config file path (default: ~/.config/opq-export/config.toml)")

    ex = sp.add_argument_group("export options")
    ex.add_argument("--batch-size", type=int, default=None, dest="batch_size")
    ex.add_argument("--output-dir", default=None, dest="output_dir")
    ex.add_argument("--log-dir", default=None, dest="log_dir")
    ex.add_argument("--max-retries", type=int, default=None, dest="max_retries")
    ex.add_argument("--retry-delay", type=int, default=None, dest="retry_delay")


def build_parser() -> argparse.ArgumentParser:
    """opq-export 아규먼트 파서 구성."""
    parser = argparse.ArgumentParser(
        prog="opq-export",
        description="Oracle Parallel Exporter — export Oracle tables to Parquet in parallel",
        formatter_class=argparse.RawTextHelpFormatter,
        epilog="""
Examples:
  # Partition-based extraction
  opq-export partition OWNER TABLE_NAME PARTITION_NAME -w 8 -m Y

  # Whole-table extraction (no partition)
  opq-export partition OWNER TABLE_NAME

  # Date-range extraction
  opq-export date OWNER TABLE_NAME REG_DATE 20240101 20241231 -w 4 -m N

  # Credentials: environment variables (OPQ_USER/OPQ_PASSWORD/OPQ_DSN),
  # a config file (~/.config/opq-export/config.toml), or --user/--dsn
        """,
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")

    sub = parser.add_subparsers(dest="command", required=True)

    # partition 서브커맨드
    sp_part = sub.add_parser(
        "partition", help="Partition-based extraction (PARTITION clause)",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    sp_part.add_argument("owner", help="DB owner (schema name)")
    sp_part.add_argument("table_name", help="Table name")
    sp_part.add_argument("partition_nm", nargs='?', default=None, help="Partition name (optional)")
    _add_common_options(sp_part)

    # date 서브커맨드
    sp_date = sub.add_parser(
        "date", help="Date-range extraction (target_col BETWEEN)",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    sp_date.add_argument("owner", help="DB owner (schema name)")
    sp_date.add_argument("table_name", help="Table name")
    sp_date.add_argument("target_col", nargs='?', help="Filter column name")
    sp_date.add_argument("start_date", nargs='?', help="Start date")
    sp_date.add_argument("end_date", nargs='?', help="End date")
    _add_common_options(sp_date)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    """CLI 메인 엔트리포인트."""
    # 시그널 핸들러 등록 (Ctrl+C, kill 명령 처리)
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "date":
        # 조건절 유효성 검사
        conditions = [args.target_col, args.start_date, args.end_date]
        if any(conditions) and not all(conditions):
            print("[Error] To use a filter condition, provide all three: {column} {start_date} {end_date}.")
            return 1
        job = ExportJob(
            mode="date",
            owner=args.owner,
            table_name=args.table_name,
            target_col=args.target_col,
            start_date=args.start_date,
            end_date=args.end_date,
        )
    else:
        job = ExportJob(
            mode="partition",
            owner=args.owner,
            table_name=args.table_name,
            partition_nm=args.partition_nm,
        )

    try:
        file_config = load_config_file(args.config)
        settings = load_export_settings(
            file_config,
            num_workers=args.num_workers,
            merge=args.merge,
            batch_size=args.batch_size,
            output_dir=args.output_dir,
            log_dir=args.log_dir,
            max_retries=args.max_retries,
            retry_delay=args.retry_delay,
        )
        db_config = load_db_config(cli_user=args.user, cli_dsn=args.dsn, file_config=file_config)
    except ConfigError as e:
        print(f"[Error] {e}")
        return 1

    results = export_data(job, db_config, settings)

    if any(r['error'] for r in results):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
