# sql-tuning-lab

대용량 전자고지·발송이력 조회 SQL 튜닝과 **동시 수정 제어(낙관적 락 / 비관적 락)**를 합성 데이터로 재현·검증하는 Spring Boot 벤치마크 랩입니다.

## 문제 재현 & 튜닝 전략

```mermaid
flowchart LR
    A["BEFORE\n인덱스 없음 + LOWER(status)\n+ SUBSTRING(billing_month)\n→ Full Table Scan"] -->|"복합 인덱스 + Sargable 범위 조건"| B["AFTER\n(account_no, status, sent_at DESC, id DESC)\n→ Index Range Scan"]
```

### 1. SQL 튜닝 Before vs After

- **BEFORE (안티패턴)**
  - 조건 컬럼에 함수 적용(`LOWER(status)`, `SUBSTRING(billing_month, 1, 4)`)으로 인덱스 사용 불가 → 전체 테이블 스캔(Full Table Scan) + 정렬 부하 발생
- **AFTER (튜닝)**
  - 복합 인덱스 `idx_tuned_acct_status_sent (account_no, status, sent_at DESC, id DESC)` 설계
  - 날짜 조건을 `sent_at >= '2025-01-01' AND sent_at < '2026-01-01'` 형태의 **Sargable 범위 조건**으로 변경해 정렬 비용 제거 + 인덱스 스캔 유도

### 2. 동시 수정 제어 (Lost Update 방지)

- **비관적 락 (`SELECT ... FOR UPDATE`)**: 경합이 높은 계좌/청구 금액 수정 시 16개 동시 스레드에서도 갱신 손실(Lost Update) 0건 보장
- **낙관적 락 (`@Version` + Retry)**: 충돌 빈도가 낮은 도메인에서 락 대기 없이 버전 충돌을 감지하고 안전하게 재시도

## 빠른 실행

```bash
# 합성 데이터 50,000건 시딩 + Before/After 실행 계획 비교 + 동시성 테스트 실행
./mvnw test

# 로컬 API 서버 실행 (포트 8081)
./mvnw spring-boot:run
```

### PostgreSQL(Docker) 환경으로 실행

```bash
docker compose up -d
./mvnw spring-boot:run -Dspring-boot.run.profiles=postgres
```

## API 엔드포인트

| Method | Path | 설명 |
|---|---|---|
| `POST` | `/api/v1/benchmark/seed?rows=50000` | 합성 데이터 시딩 (Raw / Tuned 테이블 동시 적재) |
| `GET` | `/api/v1/benchmark/run?accountNo=ACC-00001&limit=20` | Before/After 응답시간, `EXPLAIN` 실행 계획, 배속 비교 리포트 |
