# Changelog

## [0.1.1] - 2026-07-18

### Changed
- 모든 사용자 대상 출력(--help, CLI 에러 메시지, 런타임 로그, 시그널 메시지)을 영어로 변경
  (All user-facing output — help text, CLI error messages, runtime logs, signal messages — is now in English)
- 소스 코드의 한국어 주석/독스트링은 유지 (Korean source comments/docstrings are unchanged)

## [0.1.0] - 2026-07-17

### Added
- 최초 릴리스: 운영 검증된 Oracle→Parquet 추출 스크립트의 패키지화
- `opq-export partition` — 파티션(PARTITION 절) 기반 추출
- `opq-export date` — 날짜 조건(BETWEEN) 기반 추출
- ORA_HASH(ROWID) 기반 병렬 분할 및 스트리밍 병합
- NUMBER 정밀도 보존: `(scale > 9) or (precision > 15) or (scale < 0)` 조건 시 String fetch
- 네트워크 순단 자동 재시도 (Python 예외 레벨, 기본 3회/5초)
- SIGINT/SIGTERM 안전 종료 (현재 배치 완료 후 정리)
- 자격증명 외부화: CLI → 환경변수(OPQ_*) → 설정 파일 → getpass 프롬프트
- 0건 조회 시 스키마만으로 빈 parquet 생성
- oracledb Thin 모드 (Oracle Client 불필요)
