# sql-tuning-lab

[![CI](https://github.com/duduri97/sql-tuning-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/duduri97/sql-tuning-lab/actions/workflows/ci.yml)

대용량 이력 조회 **SQL 튜닝(`EXPLAIN` 실행 계획 비교)**과 **동시 수정 제어(낙관적 락 / 비관적 락)**를 합성 데이터로 재현·검증하는 Spring Boot 벤치마크 랩입니다.

## 3-Repo 생태계 내 역할

단독 벤치마크 실행은 물론, [realtime-3d-twin](https://github.com/duduri97/realtime-3d-twin) · [spatial-openapi-sdk](https://github.com/duduri97/spatial-openapi-sdk)와 함께 실행하면 **3D 관제 화면에서 클릭한 알람 설비의 대용량 이력 조회 속도(Full Scan vs Composite Index) 비교 및 동시 알람 조치(ACK) 락 제어 백엔드**로 동작합니다.

```mermaid
flowchart LR
    A["BEFORE\n인덱스 없음 + LOWER(status)\n+ SUBSTRING(billing_month)\n→ Full Table Scan"] -->|"복합 인덱스 + Sargable 범위 조건"| B["AFTER\n(account_no, status, sent_at DESC, id DESC)\n→ Index Range Scan"]
```

## 핵심 설계 포인트

1. **SQL 튜닝 Before vs After**: 조건 컬럼 함수 가공(`LOWER`, `SUBSTRING`)을 제거하고 복합 인덱스 + Sargable 범위 조건으로 전환해 실행 계획 수준에서 인덱스 스캔을 검증합니다.
2. **동시 수정 제어 (Lost Update 방지)**:
   - **비관적 락 (`SELECT ... FOR UPDATE`)**: 다중 관제사의 동시 알람 ACK 요청 시 갱신 손실 0건 보장
   - **낙관적 락 (`@Version` + `TransactionTemplate` 재시도)**: 독립 트랜잭션 재시도로 버전 충돌을 안전하게 흡수
3. **서버 기동 시 자동 시딩**: 기동 즉시 기본 30,000건 합성 이력을 자동 적재해 프론트엔드 연동 테스트가 바로 가능합니다.

## 빠른 실행

```bash
# 합성 데이터 시딩 + EXPLAIN 비교 + 멀티스레드 동시성 테스트
./mvnw test

# 로컬 실행 (:8081, 기동 시 30,000건 자동 시딩)
./mvnw spring-boot:run
```

## 주요 API

| Method | Path | 설명 |
|---|---|---|
| `GET` | `/api/v1/benchmark/health` | 서비스 상태 및 현재 시딩 행 수 확인 (`realtime-3d-twin` 자동 감지용) |
| `GET` | `/api/v1/benchmark/equip-history?equipId=EQ-01-0001` | 설비별 대용량 이력 Full Scan vs Composite Index 비교 |
| `POST` | `/api/v1/benchmark/ack?equipId=EQ-01-0001&mode=PESSIMISTIC` | 비관적/낙관적 락 기반 알람 조치(ACK) 카운트 증가 |
| `GET` | `/api/v1/benchmark/run?accountNo=ACC-00001&limit=20` | 상세 실행 계획(`EXPLAIN`) 포함 벤치마크 리포트 |
| `POST` | `/api/v1/log-archive/simulate?rows=20000` | 단일 트랜잭션 **원본 적재 → 다차원 롤업 선집계 → 75% 노이즈 상세 행 프루닝** 시뮬레이션 |
| `GET` | `/api/v1/benchmark/pagination?deepOffset=12000&limit=20` | **Deep `OFFSET` vs Keyset Cursor `(sent_at, id) < (?, ?)`** 실행 계획 및 응답시간 비교 |
| `GET` | `/api/v1/benchmark/spatial?lon=126.9780&lat=37.5665&radiusMeters=3000` | **전체 좌표 Haversine 스캔 vs 2단계 BBox 공간 인덱스(`idx_spatial_lon_lat`)** 비교 |
