package io.github.duduri97.sqltuning.archive;

import jakarta.annotation.PostConstruct;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * Prevents duplicate multi-instance batch backfill/rollup execution without external Redis/ZooKeeper:
 * - On PostgreSQL: uses transaction-scoped pg_try_advisory_xact_lock(bigint) inside PROPAGATION_REQUIRES_NEW
 *   so locks auto-release on commit/rollback and never leak across HikariCP / PgBouncer pooled connections.
 * - On H2 (local/dev): uses isolated short-transaction claim acquisition + cleanup-on-failure so business
 *   exceptions inside batchWork are never swallowed or blocked by lock-wait timeouts.
 */
@Service
public class DistributedBatchLockService {

    private static final Pattern SAFE_JOB_KEY_PATTERN = Pattern.compile("^[A-Za-z0-9._:-]{1,96}$");

    private final DataSource dataSource;
    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate requiresNewTx;
    private final ReentrantLock simulationMutex = new ReentrantLock();
    private volatile boolean postgresEngine;

    public DistributedBatchLockService(
            DataSource dataSource,
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager txManager) {
        this.dataSource = dataSource;
        this.jdbcTemplate = jdbcTemplate;
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public record WorkerAttemptResult(
            String workerId,
            String outcome,
            long advisoryLockKey
    ) {}

    public record DistributedLockReport(
            String databaseEngine,
            String lockMechanism,
            String jobKey,
            long advisoryLockKey,
            int contendingWorkers,
            int executedWinners,
            int skippedContenders,
            int actualSideEffectCount,
            List<WorkerAttemptResult> workerOutcomes
    ) {}

    @PostConstruct
    public void ensureSchema() {
        try (Connection conn = dataSource.getConnection()) {
            String product = conn.getMetaData().getDatabaseProductName();
            this.postgresEngine = product != null && product.toLowerCase(Locale.ROOT).contains("postgres");
        } catch (Exception ex) {
            this.postgresEngine = false;
        }

        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS distributed_batch_runs (
                    job_key VARCHAR(120) PRIMARY KEY,
                    winner_worker VARCHAR(64) NOT NULL,
                    completed_at TIMESTAMP NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS distributed_batch_h2_claims (
                    job_key VARCHAR(120) PRIMARY KEY,
                    claimed_by VARCHAR(64) NOT NULL,
                    claimed_at TIMESTAMP NOT NULL
                )
                """);
    }

    public WorkerAttemptResult tryExecuteOnce(String jobKey, String workerId, Runnable batchWork) {
        validateJobKey(jobKey);
        long lockKey = compute64BitLockKey(jobKey);

        if (postgresEngine) {
            return executeWithPostgresAdvisoryXactLock(jobKey, workerId, lockKey, batchWork);
        }
        return executeWithAtomicH2Claim(jobKey, workerId, lockKey, batchWork);
    }

    private WorkerAttemptResult executeWithPostgresAdvisoryXactLock(
            String jobKey, String workerId, long lockKey, Runnable batchWork) {
        String outcome = requiresNewTx.execute(status -> {
            Boolean acquired = jdbcTemplate.execute((ConnectionCallback<Boolean>) con -> {
                try (PreparedStatement ps = con.prepareStatement("SELECT pg_try_advisory_xact_lock(?)")) {
                    ps.setLong(1, lockKey);
                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() && rs.getBoolean(1);
                    }
                }
            });

            if (!Boolean.TRUE.equals(acquired)) {
                return "SKIPPED_LOCK_HELD";
            }

            Integer done = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM distributed_batch_runs WHERE job_key = ?", Integer.class, jobKey);
            if (done != null && done > 0) {
                return "SKIPPED_ALREADY_COMPLETED";
            }

            batchWork.run();
            jdbcTemplate.update(
                    "INSERT INTO distributed_batch_runs (job_key, winner_worker, completed_at) VALUES (?, ?, ?)",
                    jobKey, workerId, Timestamp.from(Instant.now()));
            return "EXECUTED_WINNER";
        });
        return new WorkerAttemptResult(workerId, outcome == null ? "SKIPPED" : outcome, lockKey);
    }

    private WorkerAttemptResult executeWithAtomicH2Claim(
            String jobKey, String workerId, long lockKey, Runnable batchWork) {
        // Step 1: Fast isolated claim transaction (only catches duplicate claim PK collision, never batchWork errors)
        String claimStatus;
        try {
            claimStatus = requiresNewTx.execute(status -> {
                Integer done = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM distributed_batch_runs WHERE job_key = ?", Integer.class, jobKey);
                if (done != null && done > 0) {
                    return "SKIPPED_ALREADY_COMPLETED";
                }
                jdbcTemplate.update(
                        "INSERT INTO distributed_batch_h2_claims (job_key, claimed_by, claimed_at) VALUES (?, ?, ?)",
                        jobKey, workerId, Timestamp.from(Instant.now()));
                return "CLAIMED";
            });
        } catch (DataIntegrityViolationException duplicateClaim) {
            return new WorkerAttemptResult(workerId, "SKIPPED_LOCK_HELD", lockKey);
        }

        if (!"CLAIMED".equals(claimStatus)) {
            return new WorkerAttemptResult(workerId, claimStatus == null ? "SKIPPED" : claimStatus, lockKey);
        }

        // Step 2: Execute batchWork in its own transaction; release H2 claim row if batchWork fails so retries succeed
        try {
            requiresNewTx.executeWithoutResult(status -> {
                batchWork.run();
                jdbcTemplate.update(
                        "INSERT INTO distributed_batch_runs (job_key, winner_worker, completed_at) VALUES (?, ?, ?)",
                        jobKey, workerId, Timestamp.from(Instant.now()));
            });
            return new WorkerAttemptResult(workerId, "EXECUTED_WINNER", lockKey);
        } catch (RuntimeException ex) {
            requiresNewTx.executeWithoutResult(status ->
                    jdbcTemplate.update("DELETE FROM distributed_batch_h2_claims WHERE job_key = ?", jobKey));
            throw ex;
        }
    }

    public DistributedLockReport simulateMultiInstanceContention(String jobName, int workerCount) {
        String cleanName = sanitizeJobName(jobName);
        int safeWorkers = Math.max(2, Math.min(workerCount, 8));

        simulationMutex.lock();
        try {
            String jobKey = cleanName + ":" + System.nanoTime();
            long lockKey = compute64BitLockKey(jobKey);

            AtomicInteger sideEffects = new AtomicInteger();
            CountDownLatch startGate = new CountDownLatch(1);
            ExecutorService pool = Executors.newFixedThreadPool(safeWorkers);

            try {
                List<Callable<WorkerAttemptResult>> tasks = new ArrayList<>(safeWorkers);
                for (int i = 1; i <= safeWorkers; i++) {
                    final String workerId = "was-node-" + i;
                    tasks.add(() -> {
                        startGate.await(5, TimeUnit.SECONDS);
                        return tryExecuteOnce(jobKey, workerId, () -> {
                            sideEffects.incrementAndGet();
                            try {
                                Thread.sleep(25L);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });
                    });
                }

                List<Future<WorkerAttemptResult>> futures = new ArrayList<>(safeWorkers);
                for (Callable<WorkerAttemptResult> task : tasks) {
                    futures.add(pool.submit(task));
                }
                startGate.countDown();

                List<WorkerAttemptResult> outcomes = new ArrayList<>(safeWorkers);
                for (Future<WorkerAttemptResult> f : futures) {
                    outcomes.add(f.get(10, TimeUnit.SECONDS));
                }

                int winners = (int) outcomes.stream()
                        .filter(o -> "EXECUTED_WINNER".equals(o.outcome()))
                        .count();
                int skipped = outcomes.size() - winners;

                return new DistributedLockReport(
                        postgresEngine ? "PostgreSQL" : "H2",
                        postgresEngine ? "pg_try_advisory_xact_lock(bigint)" : "ATOMIC_PK_CLAIM_FALLBACK",
                        jobKey,
                        lockKey,
                        safeWorkers,
                        winners,
                        skipped,
                        sideEffects.get(),
                        outcomes
                );
            } catch (Exception ex) {
                throw new IllegalStateException("Distributed batch lock simulation failed", ex);
            } finally {
                pool.shutdownNow();
            }
        } finally {
            simulationMutex.unlock();
        }
    }

    private static String sanitizeJobName(String jobName) {
        if (jobName == null || jobName.isBlank()) {
            return "DAILY_ROLLUP_BACKFILL";
        }
        String trimmed = jobName.trim();
        if (trimmed.length() > 64 || !trimmed.matches("^[A-Za-z0-9._-]+$")) {
            throw new IllegalArgumentException("Invalid jobName (must be 1..64 alphanumeric/._- chars)");
        }
        return trimmed;
    }

    private static void validateJobKey(String jobKey) {
        if (jobKey == null || !SAFE_JOB_KEY_PATTERN.matcher(jobKey).matches()) {
            throw new IllegalArgumentException("Invalid jobKey format");
        }
    }

    static long compute64BitLockKey(String jobKey) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(jobKey.getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
