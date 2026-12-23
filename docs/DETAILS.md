> 짧은 소개는 [README](../README.md)에 있습니다. 이 문서는 설계와 검증 상세입니다.

# sql-tuning-lab (`v2.4.0`)

[![CI](https://github.com/duduri97/sql-tuning-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/duduri97/sql-tuning-lab/actions/workflows/ci.yml)
[![JUnit 16/16 H2 + PG16](https://img.shields.io/badge/Tests-16%2F16_JUnit_(H2_%2B_PostgreSQL_16)-10b981)](https://github.com/duduri97/sql-tuning-lab/actions)
[![Open in GitHub Codespaces](https://img.shields.io/badge/Codespaces-1--Click_Run-0ea5e9?logo=github)](https://codespaces.new/duduri97/sql-tuning-lab)

**대용량 발송 이력 조회 병목과 동시성 문제를 PostgreSQL 16 · Spring Boot로 재현하고, 실행 계획으로 전후를 비교하는 실험실입니다.** 실무에서 Oracle 조회를 18.6초에서 0.02초로 줄인 방식을 합성 데이터로 다시 확인합니다.

- **결과:** `Seq Scan → Index Scan` (버퍼 `281 → 23`) · `BRIN` 인덱스가 B-Tree보다 `90%` 넘게 작음 (PostgreSQL 16, 1만 2천 행) · 분산 락 `1 Winner / 7 Skip` · JUnit `16/16` (H2 + PostgreSQL 16)
- **바로 보기:** [실행 계획 비교 재현 SQL](compare-billing-query-plans.sql) · [Codespaces로 바로 실행](https://codespaces.new/duduri97/sql-tuning-lab) · [EXPLAIN ANALYZE 시각화 도구](https://duduri97.github.io/tools/explain-analyzer/?from=github)

> **English TL;DR**: PostgreSQL 16 & Spring Boot 4 performance/concurrency lab — `Seq Scan → Index Scan` (`281 → 23` buffers), `PARTITION BY RANGE` + `DETACH`, `BRIN` (over `90%` smaller than B-Tree at 12,000 rows), Zero-Redis Partial Unique Index distributed lock (`1 Winner / 7 Skip`), **`TMP → SERVICE` Staging Quality Gate (Dry-Run trial + Fail-Closed block + atomic snapshot rollback)**, adaptive `10m→5s` burst log bisection archiver, single Writable-CTE immutable block ledger, and `HikariCP x PgBouncer` pool saturation diagnostics (`16/16` JUnit in PG16 CI).

## 발송 이력 조회의 실행 계획 비교

계정 1개의 발송 이력에서 가장 최근 20건을 가져오는 예제입니다. PostgreSQL 16.16에서 합성 데이터 3만 건을 만들어 두 쿼리를 실행했습니다. 두 쿼리 모두 같은 ID 20개를 같은 순서로 반환했습니다.

| 조회 방식 | 실행 계획 | 실행 중 로컬 버퍼 히트 |
| --- | --- | ---: |
| 상태와 청구월 컬럼에 함수를 적용하고 기본 키만 사용 | `Seq Scan → Sort → Limit` | 281 |
| 상태는 동등 조건, 날짜는 범위 조건으로 조회하고 복합 인덱스 사용 | `Index Scan → Limit` | 23 |

복합 인덱스는 `(account_no, status, sent_at DESC, id DESC)` 순서입니다. 계정과 상태로 범위를 좁히고, 인덱스 순서로 최신 결과를 읽어 별도 정렬 없이 20건에서 멈췄습니다. 두 방식은 조건과 인덱스를 함께 바꾼 비교입니다. 버퍼 수치는 해당 실행의 관측값입니다.

PostgreSQL 16에서 SQL 파일을 실행하면 데이터 생성부터 결과 대조와 `EXPLAIN (ANALYZE, BUFFERS)` 출력까지 확인할 수 있습니다. 임시 테이블을 사용하고 종료 시 롤백합니다. [재현 SQL](compare-billing-query-plans.sql)

```sh
psql -d "$DATABASE_URL" -v ON_ERROR_STOP=1 -f docs/compare-billing-query-plans.sql
```

![75% 로그 프루닝 및 SQL 벤치마크 연동 콘솔 프리뷰](preview-v140-sqllab.png)

## 만든 배경

- **실무 경험:** 상수도 요금관리시스템에서 333만 건 규모 전자고지 발송 이력 조회를 Oracle 실행 계획 분석과 인덱스 조정으로 18.6초에서 0.02초로 줄였습니다. 수용가 정보 변경 화면에는 낙관적 동시성 제어를 적용했습니다.
- **이 저장소에서 한 것:** 함수 가공 조건 제거·복합 인덱스·Keyset 페이징·락 제어를 PostgreSQL 16 컨테이너에서 재현하고 실행 계획으로 전후를 비교했습니다.
- **실무와의 연결:** 회사 데이터 없이 합성 데이터로 같은 유형의 병목을 만들고, 개선 효과를 테스트와 CI로 다시 확인할 수 있게 했습니다.

## 4-Repo 생태계 내 역할

단독 벤치마크 실행은 물론, [realtime-3d-twin](https://github.com/duduri97/realtime-3d-twin) · [spatial-openapi-sdk](https://github.com/duduri97/spatial-openapi-sdk)와 함께 실행하면 **3D 관제 화면에서 클릭한 알람 설비의 대용량 이력 조회 속도(Full Scan vs Composite Index) 비교, 75% 로그 프루닝 시뮬레이션 및 동시 알람 조치(ACK) 락 제어 백엔드**로 동작합니다.

```mermaid
flowchart LR
    A["BEFORE\n비-Sargable Full Scan · Deep OFFSET\n· 세션 SQL 격리수준 오염"] -->|"복합/공간 인덱스 · Keyset 커서 · 트랜잭션 범위 격리"| B["AFTER\nIndex Range Scan · O(log N) Seek\n· 풀 오염 0건 보장"]
```

## 핵심 설계 포인트

1. **SQL 튜닝 & Keyset 커서 & 공간 인덱스**: 조건 컬럼 함수 가공(`LOWER`, `SUBSTRING`) 제거 및 복합 인덱스 전환, `Deep OFFSET` 대비 `(sent_at, id) < (?, ?)` 커서 페이징, 2단계 BBox 공간 인덱스(`idx_spatial_lon_lat`)를 `EXPLAIN` 실행 계획으로 검증합니다.
2. **커넥션 풀러 격리수준 오염 방지**: 네이티브 세션 SQL(`SET SESSION CHARACTERISTICS ...`)이 `HikariProxyConnection`의 `DIRTY_BIT_ISOLATION` 추적을 우회해 후속 요청을 오염시키는 현상을 격리 재현하고, 트랜잭션 범위 격리(`TransactionTemplate`)로 롤백 포함 오염 **0건** 및 `REPEATABLE_READ` 스냅샷 일관성을 검증합니다.
3. **동시 수정 제어 (Lost Update 방지)**: 비관적 락(`SELECT ... FOR UPDATE`)과 낙관적 락(`@Version` + `TransactionTemplate` 재시도)으로 멀티스레드 알람 ACK 갱신 손실 0건을 보장합니다.
4. **Hot+Cold 무누락 `Watermark Combiner` & PostgreSQL Advisory Lock**: 세대(`generation`) 불변 버퍼 스왑과 워터마크 단일 트랜잭션 갱신으로 멀티스레드 적재·플러시 경합 중에도 **이중 합산 `0건`·누락 `0건`**을 보장하고, `pg_try_advisory_xact_lock` 트랜잭션 범위 락으로 동시에 온 배치의 중복 실행(한 프로그램 안의 작업 8개로 시험, `1 Winner / 7 Skipped`)과 커넥션 풀 락 누수를 동시에 차단합니다.
5. **75% 상세 로그 프루닝 & 폭주 대응 `10m→5s` 재귀 이분할 아카이버 (`v2.3`)**: 단일 트랜잭션 다차원 롤업 선집계 + 75% 프루닝에 더해, 분당 6,000건 폭주 시 조회 상한(`2,000건`) 선제 감지로 `10m → 1m → 5s` 재귀 이분할 무타임아웃 수집 및 Zero-DDL 누락 지표 자동 백필을 구현했습니다.
6. **Zero-Redis Partial Unique Index 분산 락 & 단일 Writable-CTE 불변 차단 원장 (`v1.8~v2.3`)**: `WHERE status = 'RUNNING'` / `WHERE status = 'OPEN'` Partial Unique Index로 `1 Winner / 7 Skip` 상호배제와 로그인 실패 증가·잠금 전환·불변 감사 원장 기록을 단일 PostgreSQL Writable CTE로 원자 처리합니다.
7. **시계열 `BRIN` vs `B-Tree` (1만 2천 행에서 `90%` 초과 절감) · HikariCP×PgBouncer 풀 진단 · 5단계 무중단 마이그레이션 (`v1.7~v2.3`)**: Little's Law 기반 다중 서비스 풀 포화 임계 계산과 `precheck→backup→migrate→verify→rollback` SQL 계약 테스트를 포함합니다.
8. **스테이징 품질 게이트 (`TMP → SERVICE` 원자 승격, `v2.4.0`)**: 외부 배치를 `stg_spatial_load_tmp`에 적재한 뒤 부수효과 없는 Dry-Run 규칙 평가(결측·중복·한국 WGS84 이탈·`CWE-1236` 수식 주입)를 거쳐 임계치 미달 시 `BLOCKED_BY_QUALITY_GATE`로 승격을 원천 차단하고, 통과 시 사전 스냅샷 백업 + 단일 트랜잭션 원자 스왑 및 롤백을 수행합니다 (`16/16` JUnit + PostgreSQL 16 CI).

## 🔬 SQL & 아키텍처 Deep-Dive 스니펫

### A. 단일 PostgreSQL Writable-CTE 원자적 계정 잠금 & 불변 차단 원장 (`AtomicLockLedgerService`)
별도 애플리케이션 락이나 2번의 왕복 쿼리 없이, **실패 횟수 증가 → 임계치 도달 시 `LOCKED` 전환 → `Partial Unique Index (WHERE status = 'OPEN')` 기반 중복 없는 감사 원장 적재**를 단일 SQL 문으로 원자 처리합니다.

```sql
WITH bumped AS (
    UPDATE sec_account_state
    SET failed_attempts = failed_attempts + 1,
        status = CASE WHEN failed_attempts + 1 >= 5 THEN 'LOCKED' ELSE status END
    WHERE account_id = :accountId
    RETURNING account_id, failed_attempts, status
)
INSERT INTO sec_block_ledger (account_id, block_type, status)
SELECT account_id, 'BRUTE_FORCE', 'OPEN'
FROM bumped
WHERE status = 'LOCKED'
ON CONFLICT (account_id, block_type) WHERE status = 'OPEN' DO NOTHING;
```

### B. `TMP → SERVICE` 스테이징 품질 게이트 흐름 (`StagingQualityGateService`)

```mermaid
flowchart LR
    TMP["stg_spatial_load_tmp (Candidate Batch)"] --> Trial["Dry-Run Quality Trial (100-pt Score & CWE-1236)"]
    Trial -->|"Score < 90 or Duplicate"| Block["BLOCKED_BY_QUALITY_GATE (Production Untouched)"]
    Trial -->|"Score >= 90"| Snap["Snapshot Current srv_spatial_catalog"]
    Snap --> Swap["Single-Tx Atomic TMP -> SERVICE Swap & Rollback Ready"]
```

## 빠른 실행

```bash
# 합성 데이터 시딩 + EXPLAIN 비교 + 멀티스레드 락 + 풀러 격리수준 테스트
./mvnw test

# 로컬 실행 (:8081, 기동 시 30,000건 자동 시딩)
./mvnw spring-boot:run
```

## 주요 API

| Method | Path | 설명 |
|---|---|---|
| `GET` | `/api/v1/benchmark/health` | 서비스 상태 및 현재 시딩 행 수 확인 (`realtime-3d-twin` 자동 감지용) |
| `GET` | `/api/v1/benchmark/run?accountNo=ACC-00001&limit=20` | Full Scan vs 복합 인덱스 실행 계획(`EXPLAIN`) 벤치마크 |
| `GET` | `/api/v1/benchmark/pagination?deepOffset=12000&limit=20` | **Deep `OFFSET` vs Keyset Cursor `(sent_at, id) < (?, ?)`** 비교 |
| `GET` | `/api/v1/benchmark/spatial?lon=126.9780&lat=37.5665&radiusMeters=3000` | **전체 좌표 Haversine 스캔 vs 2단계 BBox 공간 인덱스(`idx_spatial_lon_lat`)** 비교 |
| `GET` | `/api/v1/benchmark/isolation?rounds=16` | **커넥션 풀 세션 격리수준 오염 재현 vs 트랜잭션 범위 안전 복원·스냅샷 검증** |
| `POST` | `/api/v1/benchmark/hybrid-combiner?events=12000` | **Hot(인메모리 세대 버퍼) + Cold(DB 롤업) 무중복·무누락 선형화 결합 검증** |
| `POST` | `/api/v1/benchmark/advisory-lock?workers=8` | **PostgreSQL `pg_try_advisory_xact_lock`으로 동시 작업 중 하나만 실행(`1 Winner`) 검증** |
| `POST` | `/api/v1/benchmark/partitioning?rowsPerMonth=1000` | **PostgreSQL 16 월별 `PARTITION BY RANGE` 파티션 프루닝 및 `DELETE`(Dead Tuple 팽창) vs `DETACH/DROP PARTITION`(즉시 용량 회수) 비교** |
| `GET` | `/api/v1/benchmark/equip-history?equipId=EQ-01-0001` | 설비별 대용량 이력 조회 속도 및 누적 ACK 상태 조회 |
| `POST` | `/api/v1/benchmark/ack?equipId=EQ-01-0001&mode=PESSIMISTIC` | 비관적/낙관적 락 기반 알람 조치(ACK) 카운트 증가 |
| `POST` | `/api/v1/log-archive/simulate?rows=20000` | 단일 트랜잭션 **다차원 롤업 선집계 + 75% 상세 행 프루닝** 시뮬레이션 |
| `Service` | `StagingQualityGateService` (`v2.4.0`, `16/16` JUnit) | **스테이징 품질 게이트(`TMP → SERVICE` 원자 승격)**: Dry-Run 규칙 평가(결측·중복·한국 좌표 이탈·`CWE-1236`), 임계치 미달 시 `BLOCKED_BY_QUALITY_GATE` Fail-Closed 차단, 사전 스냅샷 기반 원클릭 롤백 |

## 관련 저장소·도구

> **Ecosystem Navigation**: [🌐 Tool Hub (`duduri97.github.io`)](https://duduri97.github.io/?from=github) · [🧊 `realtime-3d-twin`](https://github.com/duduri97/realtime-3d-twin) · [🛡️ `spatial-openapi-sdk`](https://github.com/duduri97/spatial-openapi-sdk) · [**⚡ `sql-tuning-lab`**](https://github.com/duduri97/sql-tuning-lab) · [🗺️ `spatial-data-qa`](https://github.com/duduri97/spatial-data-qa) · [👤 Profile](https://github.com/duduri97)
>
> **Try Companion Zero-Upload Browser Tools**: [📈 PostgreSQL `EXPLAIN ANALYZE` Visualizer (`ko`/`en`)](https://duduri97.github.io/tools/explain-analyzer/?from=github) · [⚙️ HikariCP × PgBouncer Pool Calculator (`ko`/`en`)](https://duduri97.github.io/tools/hikaricp-calculator/?from=github)
