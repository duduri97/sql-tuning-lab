package io.github.duduri97.sqltuning.isolation;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Reproduces JDBC / Pooler session isolation leakage (raw SQL bypassing HikariProxyConnection dirty-bit tracking)
 * and proves zero connection contamination + repeatable snapshot consistency using scoped TransactionTemplate.
 */
@Service
public class PoolerIsolationLabService {

    public record IsolationLabReport(
            int borrowerRounds,
            int unscopedLeakedBorrowers,
            int scopedLeakedBorrowers,
            boolean rollbackStillRestoresDefault,
            boolean repeatableSnapshotVerified,
            long readCommittedObservedAfterUpdate,
            long repeatableReadObservedAfterUpdate,
            String baselineIsolation,
            long elapsedMs
    ) {}

    private final DataSource mainDataSource;
    private final JdbcTemplate jdbcTemplate;
    private final String configuredDbUrl;
    private final String configuredDbUser;
    private final String configuredDbPass;
    private final TransactionTemplate readCommittedTx;
    private final TransactionTemplate repeatableReadTx;
    private final TransactionTemplate requiresNewWriteTx;
    private final ReentrantLock benchmarkLock = new ReentrantLock();
    private final ExecutorService workerPool = Executors.newFixedThreadPool(4);

    public PoolerIsolationLabService(
            DataSource mainDataSource,
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager txManager,
            @org.springframework.beans.factory.annotation.Value("${spring.datasource.url:}") String configuredDbUrl,
            @org.springframework.beans.factory.annotation.Value("${spring.datasource.username:sa}") String configuredDbUser,
            @org.springframework.beans.factory.annotation.Value("${spring.datasource.password:}") String configuredDbPass) {
        this.mainDataSource = mainDataSource;
        this.jdbcTemplate = jdbcTemplate;
        this.configuredDbUrl = configuredDbUrl;
        this.configuredDbUser = configuredDbUser;
        this.configuredDbPass = configuredDbPass;

        this.readCommittedTx = new TransactionTemplate(txManager);
        this.readCommittedTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);

        this.repeatableReadTx = new TransactionTemplate(txManager);
        this.repeatableReadTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);

        this.requiresNewWriteTx = new TransactionTemplate(txManager);
        this.requiresNewWriteTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewWriteTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @PostConstruct
    public void initSchema() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS isolation_lab_ledger (
                    ledger_key VARCHAR(64) PRIMARY KEY,
                    amount BIGINT NOT NULL
                )
                """);
    }

    @PreDestroy
    public void shutdownWorkers() {
        workerPool.shutdownNow();
    }

    public IsolationLabReport runIsolationPoolSafetyBenchmark(int rounds) {
        int safeRounds = Math.max(4, Math.min(rounds, 64));
        benchmarkLock.lock();
        try {
            long startNs = System.nanoTime();

            // 1. Anti-pattern simulation inside a disposable 1-connection Hikari pool (explicitly shut down, zero heap leak)
            int unscopedLeaks = measureUnscopedPoolLeakage(safeRounds);

            // 2. Scoped Spring TransactionTemplate isolation + intentional rollback safety check on main pool
            int scopedLeaks = measureScopedPoolSafety(safeRounds);
            boolean rollbackRestored = verifyRollbackRestoresIsolation();

            // 3. Verify non-repeatable read under READ_COMMITTED vs consistent snapshot under REPEATABLE_READ
            long rcSecondRead = observeConcurrentCommitUnder(readCommittedTx, "RC-" + UUID.randomUUID(), 1_000L, 500L);
            long rrSecondRead = observeConcurrentCommitUnder(repeatableReadTx, "RR-" + UUID.randomUUID(), 1_000L, 500L);
            boolean snapshotVerified = (rcSecondRead == 1_500L) && (rrSecondRead == 1_000L);

            long elapsedMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
            return new IsolationLabReport(
                    safeRounds,
                    unscopedLeaks,
                    scopedLeaks,
                    rollbackRestored,
                    snapshotVerified,
                    rcSecondRead,
                    rrSecondRead,
                    isolationName(Connection.TRANSACTION_READ_COMMITTED),
                    elapsedMs
            );
        } finally {
            benchmarkLock.unlock();
        }
    }

    private int measureUnscopedPoolLeakage(int rounds) {
        boolean postgres = configuredDbUrl != null && configuredDbUrl.startsWith("jdbc:postgresql:");
        HikariConfig cfg = new HikariConfig();
        if (postgres) {
            cfg.setJdbcUrl(configuredDbUrl);
            cfg.setUsername(configuredDbUser);
            cfg.setPassword(configuredDbPass);
        } else {
            cfg.setJdbcUrl("jdbc:h2:mem:leak_sandbox_" + UUID.randomUUID().toString().replace("-", "") + ";MODE=PostgreSQL");
            cfg.setUsername("sa");
            cfg.setPassword("");
        }
        cfg.setMaximumPoolSize(1);
        cfg.setMinimumIdle(1);

        String inspectSql = postgres
                ? "SHOW transaction_isolation"
                : "SELECT ISOLATION_LEVEL FROM INFORMATION_SCHEMA.SESSIONS WHERE SESSION_ID = SESSION_ID()";

        int leakedCount = 0;
        try (HikariDataSource sandboxPool = new HikariDataSource(cfg)) {
            // Anti-pattern: raw SQL session mutation bypasses HikariProxyConnection's DIRTY_BIT_ISOLATION tracking
            try (Connection dirtyConn = sandboxPool.getConnection();
                 var stmt = dirtyConn.createStatement()) {
                stmt.execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE");
            }

            // Subsequent unrelated borrowers silently inherit SERIALIZABLE session state!
            for (int i = 0; i < rounds; i++) {
                try (Connection nextConn = sandboxPool.getConnection();
                     var stmt = nextConn.createStatement();
                     var rs = stmt.executeQuery(inspectSql)) {
                    if (rs.next() && "SERIALIZABLE".equalsIgnoreCase(rs.getString(1))) {
                        leakedCount++;
                    }
                }
            }

            if (!postgres) {
                try (Connection cleanupConn = sandboxPool.getConnection();
                     var stmt = cleanupConn.createStatement()) {
                    stmt.execute("SHUTDOWN");
                } catch (Exception ignored) {
                    // Expected as SHUTDOWN closes the underlying H2 session
                }
            }
        } catch (Exception ex) {
            throw new IllegalStateException("Sandbox pool leak simulation failed", ex);
        }
        return leakedCount;
    }

    private int measureScopedPoolSafety(int rounds) {
        TransactionTemplate serializableScoped = new TransactionTemplate(repeatableReadTx.getTransactionManager());
        serializableScoped.setIsolationLevel(TransactionDefinition.ISOLATION_SERIALIZABLE);

        for (int i = 0; i < 4; i++) {
            serializableScoped.executeWithoutResult(status ->
                    jdbcTemplate.queryForObject("SELECT 1", Integer.class));
        }

        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < rounds; i++) {
                futures.add(workerPool.submit(() -> {
                    try (Connection conn = mainDataSource.getConnection()) {
                        return conn.getTransactionIsolation();
                    }
                }));
            }
            int leaked = 0;
            for (Future<Integer> f : futures) {
                int level = f.get(5, TimeUnit.SECONDS);
                if (level != Connection.TRANSACTION_READ_COMMITTED) {
                    leaked++;
                }
            }
            return leaked;
        } catch (Exception ex) {
            throw new IllegalStateException("Scoped pool verification failed", ex);
        }
    }

    private boolean verifyRollbackRestoresIsolation() {
        TransactionTemplate serializableScoped = new TransactionTemplate(repeatableReadTx.getTransactionManager());
        serializableScoped.setIsolationLevel(TransactionDefinition.ISOLATION_SERIALIZABLE);

        try {
            serializableScoped.executeWithoutResult(status -> {
                jdbcTemplate.queryForObject("SELECT 1", Integer.class);
                throw new IllegalStateException("Simulated mid-transaction failure");
            });
        } catch (IllegalStateException ignored) {
            // Expected rollback
        }

        try (Connection conn = mainDataSource.getConnection()) {
            return conn.getTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to inspect post-rollback isolation", ex);
        }
    }

    private long observeConcurrentCommitUnder(
            TransactionTemplate readerTemplate,
            String key,
            long initialAmount,
            long delta) {
        requiresNewWriteTx.executeWithoutResult(status ->
                jdbcTemplate.update("INSERT INTO isolation_lab_ledger (ledger_key, amount) VALUES (?, ?)", key, initialAmount));
        try {
            Long secondRead = readerTemplate.execute(status -> {
                Long first = jdbcTemplate.queryForObject(
                        "SELECT amount FROM isolation_lab_ledger WHERE ledger_key = ?", Long.class, key);
                if (first == null) {
                    throw new IllegalStateException("Missing seeded ledger key: " + key);
                }
                CompletableFuture.runAsync(() ->
                        requiresNewWriteTx.executeWithoutResult(wStatus ->
                                jdbcTemplate.update(
                                        "UPDATE isolation_lab_ledger SET amount = amount + ? WHERE ledger_key = ?",
                                        delta, key)),
                        workerPool
                ).orTimeout(5, TimeUnit.SECONDS).join();

                return jdbcTemplate.queryForObject(
                        "SELECT amount FROM isolation_lab_ledger WHERE ledger_key = ?", Long.class, key);
            });
            return secondRead == null ? 0L : secondRead;
        } finally {
            requiresNewWriteTx.executeWithoutResult(status ->
                    jdbcTemplate.update("DELETE FROM isolation_lab_ledger WHERE ledger_key = ?", key));
        }
    }

    private String isolationName(int level) {
        return switch (level) {
            case Connection.TRANSACTION_READ_UNCOMMITTED -> "READ_UNCOMMITTED";
            case Connection.TRANSACTION_READ_COMMITTED -> "READ_COMMITTED";
            case Connection.TRANSACTION_REPEATABLE_READ -> "REPEATABLE_READ";
            case Connection.TRANSACTION_SERIALIZABLE -> "SERIALIZABLE";
            default -> "UNKNOWN(" + level + ")";
        };
    }
}
