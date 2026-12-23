# 🐘 SQL 튜닝 실험실

[![CI](https://github.com/duduri97/sql-tuning-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/duduri97/sql-tuning-lab/actions/workflows/ci.yml)

느린 조회를 실행계획으로 찾아 인덱스와 쿼리로 줄여 보는 PostgreSQL 실험 모음입니다.

**[▶ Codespaces로 바로 실행](https://codespaces.new/duduri97/sql-tuning-lab)** · [실행계획 비교 SQL](docs/compare-billing-query-plans.sql) · [EXPLAIN 진단 도구](https://duduri97.github.io/tools/explain-analyzer/?from=github)

## 한눈에 보기

최근 발송 이력 20건을 가져오는 같은 조회를 두 가지로 실행했습니다.

| 방법 | 실행계획 | 읽은 버퍼 |
| --- | --- | ---: |
| 컬럼에 함수를 씌워 조회 | `Seq Scan → Sort` | 281 |
| 조건을 고치고 복합 인덱스 사용 | `Index Scan` | **23** |

PostgreSQL 16, 합성 데이터 3만 건 기준입니다. 두 방법이 같은 20건을 같은 순서로 돌려주는지도 확인합니다.

```mermaid
flowchart LR
    A[계정 · 상태로<br/>범위 좁히기] --> B[인덱스가 이미<br/>최신순] --> C[20건에서 멈춤]
```

## 할 수 있는 것

- 📈 실행계획 전후 비교 재현
- 🗂️ 시간순으로 쌓이는 데이터에 BRIN 인덱스 (1만 2천 행에서 B-Tree보다 90% 넘게 작음)
- 🔒 동시에 온 8개 작업 중 하나만 실행하는 DB 락
- ⚙️ 커넥션 풀 크기와 DB 한도 계산

## 이렇게 만든 이유

- **인덱스 순서는 `계정 → 상태 → 최신순`:** 같은 값으로 거르는 컬럼을 앞에, 정렬 컬럼을 뒤에 두면 따로 정렬하지 않고 20건에서 멈춥니다.
- **시간 대신 읽은 버퍼로 비교:** 시간은 PC와 캐시에 따라 흔들리지만, 읽은 양은 다시 실행해도 비슷합니다.
- **락은 Redis 대신 PostgreSQL:** 이미 쓰는 DB로 충분하고, 트랜잭션이 끝나면 저절로 풀려 락이 남지 않습니다.

## 한계

- 버퍼 수는 조건과 인덱스를 함께 바꾼 결과라, 각각의 효과를 나눠 보여 주지는 않습니다.
- 락 시험은 서버 여러 대가 아니라 한 프로그램 안의 작업 8개로 했습니다.
- 그냥 실행하면 메모리 DB(H2)라 BRIN 크기가 계산값입니다. 실제 크기는 아래처럼 PostgreSQL로 실행해야 나옵니다.

## 실행

```bash
./mvnw test
./mvnw spring-boot:run   # http://localhost:8081 (메모리 DB)

# PostgreSQL 16으로
docker compose up -d
DB_PORT=5433 ./mvnw spring-boot:run -Dspring-boot.run.profiles=postgres
```

설계와 SQL 상세는 [docs/DETAILS.md](docs/DETAILS.md)에 있습니다.

`PostgreSQL 16` · `Spring Boot` · `JUnit` · MIT License
