package io.github.duduri97.sqltuning.archive;

import jakarta.annotation.PostConstruct;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Benchmarks DB-Backed Distributed Batch Locking (Partial Unique Index + Stale-Lock Reaper)
 * and PostgreSQL Writable CTE Atomic Cascade (soft-revoke + audit insert in 1 SQL round-trip):
 * - PostgreSQL 16: `CREATE UNIQUE INDEX ... WHERE row_type = 'RUN' AND status = 'RUNNING'`
 *   with `INSERT ... ON CONFLICT DO NOTHING`, stale TTL reaper (`GREATEST(CURRENT_TIMESTAMP, started_at)`),
 *   and `WITH revoked AS (UPDATE ... RETURNING ...) INSERT INTO audit ...`.
 * - H2 (local dev): equivalent atomic lock-table claim + stale reaper + transactional revoke/audit verification.
 */
@Service
public class PartialIndexLockAndCteLabService {

    private final DataSource dataSource;
    private final JdbcTemplate jdbcTemplate;
    private final ReentrantLock labMutex = new ReentrantLock();
    private volatile boolean postgresEngine;

    public PartialIndexLockAndCteLabService(DataSource dataSource, JdbcTemplate jdbcTemplate) {
        this.dataSource = dataSource;
        this.jdbcTemplate = jdbcTemplate;
    }

    public record PartialLockAndCteReport(
            String databaseEngine,
            int contendingNodes,
            int reapedStaleLocks,
            int lockWinners,
            int lockSkipped,
            int seededActiveGrants,
            int revokedGrants,
            int auditRowsInserted,
            double writableCteMs,
            String lockStrategySummary,
            String cteStrategySummary
    ) {
    }

    @PostConstruct
    void detectEngine() {
        try (Connection conn = dataSource.getConnection()) {
            String product = conn.getMetaData().getDatabaseProductName();
            this.postgresEngine = product != null && product.toLowerCase(Locale.ROOT).contains("postgresql");
        } catch (Exception ex) {
            this.postgresEngine = false;
        }
    }

    public PartialLockAndCteReport runBenchmark(int requestedNodes) {
        int nodes = Math.max(2, Math.min(16, requestedNodes));
        labMutex.lock();
        try {
            return postgresEngine ? runPostgresNativeLab(nodes) : runH2SimulationLab(nodes);
        } finally {
            labMutex.unlock();
        }
    }

    private PartialLockAndCteReport runPostgresNativeLab(int nodes) {
        dropLabTables();
        try {
            jdbcTemplate.execute("""
                    CREATE TABLE reconcile_audit_log (
                        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        execution_sn BIGINT NOT NULL,
                        target_type VARCHAR(32) NOT NULL,
                        row_type VARCHAR(16) NOT NULL,
                        status VARCHAR(16) NOT NULL,
                        started_at TIMESTAMP NOT NULL,
                        ended_at TIMESTAMP,
                        detail VARCHAR(400)
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE UNIQUE INDEX uq_reconcile_running_lock
                    ON reconcile_audit_log (target_type)
                    WHERE row_type = 'RUN' AND status = 'RUNNING'
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE equip_role_grants (
                        grant_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        equip_id VARCHAR(24) NOT NULL,
                        target_group VARCHAR(32) NOT NULL,
                        role_code VARCHAR(32) NOT NULL,
                        active BOOLEAN NOT NULL,
                        revoked_at TIMESTAMP
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE equip_role_audit (
                        audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        grant_id BIGINT NOT NULL,
                        equip_id VARCHAR(24) NOT NULL,
                        action VARCHAR(40) NOT NULL,
                        recorded_at TIMESTAMP NOT NULL
                    )
                    """);

            // 1. Seed a stale crashed RUNNING row (90 min old) & run Stale-Lock Reaper (TTL=60 min)
            jdbcTemplate.update("""
                    INSERT INTO reconcile_audit_log (execution_sn, target_type, row_type, status, started_at, detail)
                    VALUES (9001, 'FACILITY_MASTER', 'RUN', 'RUNNING', CURRENT_TIMESTAMP - INTERVAL '90 minutes', 'simulated crash')
                    """);
            int reaped = jdbcTemplate.update("""
                    UPDATE reconcile_audit_log
                    SET status = 'FAILED',
                        ended_at = GREATEST(CURRENT_TIMESTAMP, started_at),
                        detail = 'reaped stale lock (>60m)'
                    WHERE row_type = 'RUN'
                      AND status = 'RUNNING'
                      AND started_at < CURRENT_TIMESTAMP - INTERVAL '60 minutes'
                    """);

            // 2. Contend with N parallel threads using Partial Unique Index + ON CONFLICT DO NOTHING
            int[] lockResults = runConcurrentLockContention(nodes, true);

            // 3. Seed 100 active grants (60 in STOPPED_ZONE, 40 in ACTIVE_ZONE) and run single-SQL Writable CTE
            jdbcTemplate.execute("""
                    INSERT INTO equip_role_grants (equip_id, target_group, role_code, active)
                    SELECT 'EQ-' || LPAD(g::TEXT, 4, '0'),
                           CASE WHEN g <= 60 THEN 'STOPPED_ZONE' ELSE 'ACTIVE_ZONE' END,
                           'OPERATOR_ACCESS',
                           TRUE
                    FROM generate_series(1, 100) AS g
                    """);

            long t0 = System.nanoTime();
            int auditInserted = jdbcTemplate.update("""
                    WITH revoked AS (
                        UPDATE equip_role_grants
                        SET active = FALSE, revoked_at = CURRENT_TIMESTAMP
                        WHERE target_group = 'STOPPED_ZONE' AND active = TRUE
                        RETURNING grant_id, equip_id
                    )
                    INSERT INTO equip_role_audit (grant_id, equip_id, action, recorded_at)
                    SELECT grant_id, equip_id, 'AUTO_REVOKE_ON_STOP', CURRENT_TIMESTAMP
                    FROM revoked
                    """);
            double cteMs = round2((System.nanoTime() - t0) / 1_000_000.0);
            int revokedCount = queryCount("SELECT COUNT(*) FROM equip_role_grants WHERE active = FALSE");

            return new PartialLockAndCteReport(
                    "PostgreSQL 16 (Partial Unique Index + Writable CTE)",
                    nodes,
                    reaped,
                    lockResults[0],
                    lockResults[1],
                    100,
                    revokedCount,
                    auditInserted,
                    cteMs,
                    "CREATE UNIQUE INDEX ... WHERE row_type='RUN' AND status='RUNNING' + ON CONFLICT DO NOTHING (zero Redis/Quartz)",
                    "Single-round-trip Writable CTE (WITH revoked AS (UPDATE ... RETURNING ...) INSERT INTO audit ...)"
            );
        } finally {
            dropLabTables();
        }
    }

    private PartialLockAndCteReport runH2SimulationLab(int nodes) {
        dropLabTables();
        try {
            jdbcTemplate.execute("""
                    CREATE TABLE reconcile_audit_log (
                        id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        execution_sn BIGINT NOT NULL,
                        target_type VARCHAR(32) NOT NULL,
                        row_type VARCHAR(16) NOT NULL,
                        status VARCHAR(16) NOT NULL,
                        started_at TIMESTAMP NOT NULL,
                        ended_at TIMESTAMP,
                        detail VARCHAR(400)
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE reconcile_active_lock (
                        target_type VARCHAR(32) PRIMARY KEY,
                        execution_sn BIGINT NOT NULL,
                        started_at TIMESTAMP NOT NULL
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE equip_role_grants (
                        grant_id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        equip_id VARCHAR(24) NOT NULL,
                        target_group VARCHAR(32) NOT NULL,
                        role_code VARCHAR(32) NOT NULL,
                        active BOOLEAN NOT NULL,
                        revoked_at TIMESTAMP
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE equip_role_audit (
                        audit_id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        grant_id BIGINT NOT NULL,
                        equip_id VARCHAR(24) NOT NULL,
                        action VARCHAR(40) NOT NULL,
                        recorded_at TIMESTAMP NOT NULL
                    )
                    """);

            Timestamp staleTime = Timestamp.valueOf(LocalDateTime.now().minusMinutes(90));
            Timestamp cutoff = Timestamp.valueOf(LocalDateTime.now().minusMinutes(60));
            jdbcTemplate.update("""
                    INSERT INTO reconcile_audit_log (execution_sn, target_type, row_type, status, started_at, detail)
                    VALUES (9001, 'FACILITY_MASTER', 'RUN', 'RUNNING', ?, 'simulated crash')
                    """, staleTime);
            jdbcTemplate.update(
                    "INSERT INTO reconcile_active_lock (target_type, execution_sn, started_at) VALUES ('FACILITY_MASTER', 9001, ?)",
                    staleTime);

            int reaped = jdbcTemplate.update("""
                    UPDATE reconcile_audit_log
                    SET status = 'FAILED', ended_at = CURRENT_TIMESTAMP, detail = 'reaped stale lock (>60m)'
                    WHERE row_type = 'RUN' AND status = 'RUNNING' AND started_at < ?
                    """, cutoff);
            jdbcTemplate.update("DELETE FROM reconcile_active_lock WHERE started_at < ?", cutoff);

            int[] lockResults = runConcurrentLockContention(nodes, false);

            List<Object[]> grantBatch = new ArrayList<>(100);
            for (int g = 1; g <= 100; g++) {
                grantBatch.add(new Object[]{
                        String.format(Locale.ROOT, "EQ-%04d", g),
                        g <= 60 ? "STOPPED_ZONE" : "ACTIVE_ZONE",
                        "OPERATOR_ACCESS",
                        true
                });
            }
            jdbcTemplate.batchUpdate(
                    "INSERT INTO equip_role_grants (equip_id, target_group, role_code, active) VALUES (?, ?, ?, ?)",
                    grantBatch);

            long t0 = System.nanoTime();
            int revokedCount = jdbcTemplate.update("""
                    UPDATE equip_role_grants
                    SET active = FALSE, revoked_at = CURRENT_TIMESTAMP
                    WHERE target_group = 'STOPPED_ZONE' AND active = TRUE
                    """);
            int auditInserted = jdbcTemplate.update("""
                    INSERT INTO equip_role_audit (grant_id, equip_id, action, recorded_at)
                    SELECT grant_id, equip_id, 'AUTO_REVOKE_ON_STOP', CURRENT_TIMESTAMP
                    FROM equip_role_grants
                    WHERE target_group = 'STOPPED_ZONE' AND active = FALSE
                    """);
            double cteMs = round2((System.nanoTime() - t0) / 1_000_000.0);

            return new PartialLockAndCteReport(
                    "H2 (Atomic Lock-Table + Revoke/Audit Simulation)",
                    nodes,
                    reaped,
                    lockResults[0],
                    lockResults[1],
                    100,
                    revokedCount,
                    auditInserted,
                    cteMs,
                    "Atomic PK lock-table claim + stale TTL reaper (PostgreSQL profile uses native Partial Unique Index)",
                    "Transactional revoke + audit insert (PostgreSQL profile uses single-SQL Writable CTE RETURNING)"
            );
        } finally {
            dropLabTables();
        }
    }

    private int[] runConcurrentLockContention(int nodes, boolean pgNative) {
        ExecutorService pool = Executors.newFixedThreadPool(nodes);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();
        AtomicInteger skipped = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>(nodes);

        try {
            for (int i = 0; i < nodes; i++) {
                final long execSn = 10_000L + i;
                futures.add(pool.submit(() -> {
                    try {
                        startGate.await(5, TimeUnit.SECONDS);
                        if (pgNative) {
                            int inserted = jdbcTemplate.update("""
                                    INSERT INTO reconcile_audit_log (execution_sn, target_type, row_type, status, started_at, detail)
                                    VALUES (?, 'FACILITY_MASTER', 'RUN', 'RUNNING', CURRENT_TIMESTAMP, 'node claim')
                                    ON CONFLICT (target_type) WHERE row_type = 'RUN' AND status = 'RUNNING' DO NOTHING
                                    """, execSn);
                            if (inserted == 1) winners.incrementAndGet();
                            else skipped.incrementAndGet();
                        } else {
                            try {
                                jdbcTemplate.update(
                                        "INSERT INTO reconcile_active_lock (target_type, execution_sn, started_at) VALUES ('FACILITY_MASTER', ?, CURRENT_TIMESTAMP)",
                                        execSn);
                                winners.incrementAndGet();
                            } catch (DataIntegrityViolationException conflict) {
                                skipped.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            startGate.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } catch (Exception ex) {
            throw new IllegalStateException("Concurrent partial-lock contention failed", ex);
        } finally {
            pool.shutdownNow();
        }
        return new int[]{winners.get(), skipped.get()};
    }

    private void dropLabTables() {
        jdbcTemplate.execute("DROP TABLE IF EXISTS equip_role_audit");
        jdbcTemplate.execute("DROP TABLE IF EXISTS equip_role_grants");
        jdbcTemplate.execute("DROP TABLE IF EXISTS reconcile_active_lock");
        jdbcTemplate.execute("DROP TABLE IF EXISTS reconcile_audit_log");
    }

    private int queryCount(String sql) {
        Integer v = jdbcTemplate.queryForObject(sql, Integer.class);
        return v == null ? 0 : v;
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
