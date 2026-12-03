# Changelog

All notable changes to `sql-tuning-lab` will be documented in this file.

## [1.8.0] - 2026-12-03

### Added
- **Partial Unique Index Distributed Lock + Stale-Lock Reaper + Writable CTE Lab** (`PartialIndexLockAndCteLabService`, `POST /api/v1/benchmark/partial-lock-cte`): enforces `1 Winner / (N-1) Skipped` multi-node batch exclusivity without Redis/Quartz using PostgreSQL partial unique indexes (`WHERE row_type='RUN' AND status='RUNNING'`) + `ON CONFLICT DO NOTHING`, reaps crashed `RUNNING` rows beyond TTL (`GREATEST(CURRENT_TIMESTAMP, started_at)`), and verifies single-round-trip Writable CTE atomic grant revocation + audit logging (`60/60` exact match).

## [1.7.0] - 2026-12-02

### Added
- **PostgreSQL 16 `BRIN` vs `B-Tree` Time-Series Index Footprint & Scan Lab** (`BrinVsBtreeIndexLabService`, `POST /api/v1/benchmark/brin-vs-btree`): benchmarks native `USING brin (recorded_at) WITH (pages_per_range = 32)` vs B-Tree (`pg_relation_size` showing `>90-99%` index footprint reduction on correlated append-only telemetry) with deterministic H2 block-range summary fallback, and hardens equipment account hashing with `Math.floorMod`.

## [1.6.0] - 2026-12-02

### Added
- **PostgreSQL 16 Declarative Monthly `PARTITION BY RANGE` Pruning & Zero-Bloat Retention Lab** (`PartitionPruningLabService`, `POST /api/v1/benchmark/partitioning`): verifies plan-time partition pruning (`1/12` monthly partition scanned) and demonstrates `0%` immediate physical byte reclamation after bulk `DELETE` versus `~25%` immediate `O(1)` reclamation via `ALTER TABLE ... DETACH PARTITION` + `DROP TABLE`.

## [1.5.0] - 2026-12-01

### Added
- **Linearizable Hot + Cold Watermark Query Combiner** (`HotColdHybridCombinerService`, `POST /api/v1/benchmark/hybrid-combiner`): seals immutable generation buckets and atomically advances `hybrid_flush_watermark` inside the Cold DB rollup transaction, guaranteeing zero double-counting and zero boundary gaps under concurrent ingestion + flushes.
- **Pooler-Safe Distributed Batch Lock Lab** (`DistributedBatchLockService`, `POST /api/v1/benchmark/advisory-lock`): enforces `1 Winner / (N-1) Skipped` batch execution across contending nodes via PostgreSQL transaction-scoped `pg_try_advisory_xact_lock(bigint)` (with atomic H2 claim fallback and rollback recovery verification).
- **CI Modernization**: upgraded GitHub Actions (`actions/checkout@v6`, `actions/setup-java@v5`) and switched to runner `mvn -B` to eliminate wrapper download flakiness.

## [1.4.0] - 2026-12-01

### Added
- **Dual-Engine CI Verification (H2 + PostgreSQL 16 Container)**: verifies `Seq Scan` vs `Index Scan` (`EXPLAIN` + `ANALYZE`), pessimistic/optimistic concurrency locks, 75% pruning, and pooler isolation safety (`SHOW transaction_isolation`) against a real PostgreSQL 16 service container in GitHub Actions.
- **JaCoCo Test Coverage Reporting**, multi-stage `Dockerfile`, and `1.4.0` Maven artifact versioning.

## [1.3.0] - 2026-12-01

### Added
- **Connection-Pooler-Safe Transaction Isolation Lab** (`PoolerIsolationLabService` & `GET /api/v1/benchmark/isolation`): reproduces raw SQL session isolation leakage bypassing `HikariProxyConnection` dirty-bit tracking (`SET SESSION CHARACTERISTICS ...`) in an isolated sandbox pool, and verifies zero connection contamination across concurrent workers, rollback restoration, and MVCC repeatable-read snapshot consistency using scoped `TransactionTemplate`.

## [1.2.0] - 2026-12-01

### Added
- **Keyset Cursor Pagination Benchmark** (`/api/v1/benchmark/pagination`): compares deep `OFFSET` scan against `O(log N)` `(sent_at, id) < (?, ?)` keyset seek with `ReadWriteLock` concurrency safety.
- **Spatial Index Benchmark** (`SpatialIndexBenchmarkService` & `/api/v1/benchmark/spatial`): compares full-table trigonometric Haversine scan against two-stage composite bounding-box index (`idx_spatial_lon_lat`) + exact Haversine refinement.

## [1.1.0] - 2026-11-30

### Added
- `LogArchivePruningService` & `POST /api/v1/log-archive/simulate`: single-transaction **Insert → Multi-Dimensional Daily Rollup (`TOTAL·HOUR·ENDPOINT·LAYER`) → 75% Noisy Detail Prune** storage optimization lab with `ReentrantLock` concurrency serialization and JUnit idempotency verification.

## [1.0.0] - 2026-11-26

### Added
- Synthetic high-volume history seeder (`LabDataInitializer` & `/api/v1/benchmark/seed`) populating unindexed raw vs composite-indexed tuned tables.
- Automated `EXPLAIN` execution plan & latency comparison (`Full Table Scan` + non-sargable functions vs `Composite Index` + sargable range predicates).
- Multi-threaded concurrency control verification (`PESSIMISTIC_WRITE` `SELECT ... FOR UPDATE` and `@Version` optimistic lock with `TransactionTemplate` retry).
- Cross-service equipment history benchmark (`/equip-history`) and concurrent alarm ACK (`/ack`) REST endpoints integrated with `realtime-3d-twin`.
