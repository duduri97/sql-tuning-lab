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

## 할 수 있는 것

- 📈 실행계획 전후 비교 재현
- 🗂️ 시계열 데이터에 BRIN 인덱스 (B-Tree보다 90~99% 작게)
- 🔒 여러 서버 중 하나만 작업하게 하는 DB 락
- ⚙️ 커넥션 풀 크기와 DB 한도 계산

## 실행

```bash
./mvnw test
./mvnw spring-boot:run   # http://localhost:8081
```

설계와 SQL 상세는 [docs/DETAILS.md](docs/DETAILS.md)에 있습니다.

`PostgreSQL 16` · `Spring Boot` · `JUnit` · MIT License
