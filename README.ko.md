# oracle-pq-exporter (한국어)

Oracle 테이블을 **병렬로 추출**하여 **Parquet 파일**로 저장하는 CLI 도구입니다.
SQL\*Plus `spool`을 대체하기 위해 개발되었으며, Oracle → BigQuery 마이그레이션 운영 환경에서 검증되었습니다.

영문 문서(및 PyPI 페이지)는 [README.md](README.md)를 참고하세요.

## 특징

- **Oracle Client 불필요** — `oracledb` Thin 모드 사용 (UTF-8 자동, 한글 처리 보장)
- **병렬 추출** — `ORA_HASH(ROWID, N)` 기반으로 워커별 분할, 추출 후 스트리밍 병합
- **NUMBER 정밀도 보존** — Float64 유효숫자(약 15.95자리) 한계를 넘는 컬럼은 String으로 fetch (아래 설명 참조)
- **네트워크 순단 재시도** — 순간 끊김 시 자동 재시도 (기본 3회, 5초 간격)
- **안전한 종료** — SIGINT/SIGTERM 수신 시 현재 배치 완료 후 정리 종료
- **두 가지 추출 방식** — 파티션(PARTITION 절) / 날짜 조건(BETWEEN)
- 0건 조회 시 스키마만으로 빈 parquet 생성, 워커별 로그, Fetch/Convert/Write 타이밍 측정

## 설치

```bash
pip install oracle-pq-exporter
```

Python 3.10 이상. Oracle Client 등 추가 설치는 필요 없습니다.

## 접속 설정

자격증명은 아래 우선순위로 로딩됩니다 (**명령행에 password를 넣지 않아도 됩니다**):

1. CLI 인자: `--user`, `--dsn` (password는 CLI로 받지 않음 — 셸 히스토리 노출 방지)
2. 환경변수: `OPQ_USER`, `OPQ_PASSWORD`, `OPQ_DSN`
3. 설정 파일: `--config path/to/config.toml` 또는 기본 경로 `~/.config/opq-export/config.toml`
4. password가 어디에도 없으면 프롬프트로 입력 (getpass)

설정 파일 예시 (`~/.config/opq-export/config.toml`):

```toml
[oracle]
user = "myuser"
dsn = "host:1521/SERVICE"
# password는 파일에 넣지 않는 것을 권장 (환경변수 또는 프롬프트 사용)

[export]
batch_size = 50000
num_workers = 2
merge = "Y"
output_dir = "./output"
log_dir = "./logs"
max_retries = 3
retry_delay = 5
```

## 사용법

```bash
# 파티션 기반 추출
opq-export partition OWNER TABLE_NAME PARTITION_NAME -w 8 -m Y

# 전체 테이블 추출 (파티션 미지정)
opq-export partition OWNER TABLE_NAME

# 날짜 조건 기반 추출
opq-export date OWNER TABLE_NAME TARGET_COL START_DATE END_DATE -w 4 -m N

# 예: 환경변수로 접속 정보 지정
export OPQ_USER=myuser OPQ_PASSWORD=secret OPQ_DSN=host:1521/SERVICE
opq-export date SALES T_ORDER ORDER_DATE 20240101 20241231 -w 8
```

주요 옵션:

| 옵션 | 설명 | 기본값 |
|------|------|--------|
| `-w`, `--workers` | 병렬 워커 수 (권장 8~16) | 2 |
| `-m`, `--merge` | 추출 후 파트 파일 병합 여부 (Y/N) | Y |
| `--batch-size` | fetch 배치 크기 | 50000 |
| `--output-dir` | parquet 출력 디렉토리 | ./output |
| `--log-dir` | 로그 디렉토리 | ./logs |
| `--max-retries` / `--retry-delay` | 네트워크 재시도 횟수 / 간격(초) | 3 / 5 |

출력 파일명: `{OWNER}_{TABLE}[_{PARTITION}]_{yyyymmdd}.parquet`
(병합하지 않으면 `..._partNN.parquet` 파트 파일 유지)

## NUMBER 정밀도 처리 (중요)

Oracle `NUMBER`를 기본 방식(Float64)으로 fetch하면 **유효숫자 약 15.95자리를 넘는 값에서
정밀도 손실**이 발생합니다. 예를 들어 `NUMBER(19,4)`의 `813224649805.2459`는 float 경로에서
`813224649805.2458`로 바뀝니다. 이 손실은 fetch 단계에서 발생하므로 이후 단계(Polars/Arrow)에서는
복구할 수 없습니다.

이 도구는 아래 조건의 NUMBER 컬럼을 **String으로 fetch하고 Parquet에도 String으로 저장**하여
값을 정확히 보존합니다 (운영 데이터로 검증된 로직):

- `scale > 9` (소수점 자릿수가 많은 경우)
- `precision > 15` (Float64 유효숫자 초과)
- `scale < 0` (음수 스케일)

그 외 NUMBER는 `Decimal`, DATE/TIMESTAMP는 `Datetime(us, Asia/Seoul)`로 매핑됩니다.

## Python API

```python
from oracle_parquet_exporter import DbConfig, ExportJob, ExportSettings, export_data

db = DbConfig(user="myuser", password="secret", dsn="host:1521/SERVICE")
job = ExportJob(mode="partition", owner="SALES", table_name="T_ORDER", partition_nm="P202401")
export_data(job, db, ExportSettings(num_workers=8, merge="Y"))
```

## License

MIT
