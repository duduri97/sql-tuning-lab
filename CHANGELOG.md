# Changelog

All notable changes to `sql-tuning-lab` will be documented in this file.

## [1.0.0] - 2026-11-26

### Added
- Synthetic high-volume history seeder (`LabDataInitializer` & `/api/v1/benchmark/seed`) populating unindexed raw vs composite-indexed tuned tables.
- Automated `EXPLAIN` execution plan & latency comparison (`Full Table Scan` + non-sargable functions vs `Composite Index` + sargable range predicates).
- Multi-threaded concurrency control verification (`PESSIMISTIC_WRITE` `SELECT ... FOR UPDATE` and `@Version` optimistic lock with `TransactionTemplate` retry).
- Cross-service equipment history benchmark (`/equip-history`) and concurrent alarm ACK (`/ack`) REST endpoints integrated with `realtime-3d-twin`.
