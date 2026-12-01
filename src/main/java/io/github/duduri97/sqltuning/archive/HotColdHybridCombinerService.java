package io.github.duduri97.sqltuning.archive;

import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Linearizable Hot (in-memory generation-staged buffer) + Cold (RDBMS rollup table) query combiner.
 *
 * Prevents Double-Counting, Flush-Boundary Gaps, and Stranded Generations on DB Rollback by:
 * 1) Sealing immutable generation buckets (gen = G) under a brief read/write swap lock (zero DB I/O inside lock)
 * 2) Atomically updating Cold rollup totals AND hybrid_flush_watermark.committed_gen = G in one DB transaction
 * 3) Retrying any pending sealed generations (> committed_gen) even when activeBucket is empty
 * 4) Detecting ring-eviction overruns via minRetainedGen and retrying snapshot reads if needed
 */
@Service
public class HotColdHybridCombinerService {

    private static final int MAX_RETAINED_GENERATIONS = 512;

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate txTemplate;

    private final ReentrantReadWriteLock swapLock = new ReentrantReadWriteLock();
    private final ReentrantLock flushMutex = new ReentrantLock();
    private final ReentrantLock benchmarkMutex = new ReentrantLock();
    private final ConcurrentSkipListMap<Long, ConcurrentHashMap<String, LongAdder>> sealedGenerations =
            new ConcurrentSkipListMap<>();

    private volatile long activeGen = 1L;
    private volatile long minRetainedGen = 1L;
    private volatile ConcurrentHashMap<String, LongAdder> activeBucket = new ConcurrentHashMap<>();

    public HotColdHybridCombinerService(JdbcTemplate jdbcTemplate, TransactionTemplate txTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.txTemplate = txTemplate;
    }

    public record CombinedMetricSnapshot(
            String metricKey,
            long committedColdGen,
            long activeHotGen,
            long coldTotal,
            long hotUnflushedTotal,
            long exactCombinedTotal
    ) {}

    public record HybridContentionBenchmarkReport(
            String metricKey,
            int ingestedEvents,
            int concurrentFlushCycles,
            int concurrentReadsChecked,
            int linearizabilityViolations,
            CombinedMetricSnapshot preFinalFlushSnapshot,
            CombinedMetricSnapshot postFinalFlushSnapshot
    ) {}

    @PostConstruct
    public void ensureSchema() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS hybrid_flush_watermark (
                    id INT PRIMARY KEY,
                    committed_gen BIGINT NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS hybrid_cold_rollup (
                    metric_key VARCHAR(80) PRIMARY KEY,
                    total_count BIGINT NOT NULL
                )
                """);
        try {
            jdbcTemplate.update("""
                    INSERT INTO hybrid_flush_watermark (id, committed_gen)
                    SELECT 1, 0
                    WHERE NOT EXISTS (SELECT 1 FROM hybrid_flush_watermark WHERE id = 1)
                    """);
        } catch (org.springframework.dao.DataIntegrityViolationException ignored) {
            // Concurrent multi-node startup race already inserted row id=1 in autocommit mode
        }
    }

    public void resetState() {
        flushMutex.lock();
        swapLock.writeLock().lock();
        try {
            sealedGenerations.clear();
            activeGen = 1L;
            minRetainedGen = 1L;
            activeBucket = new ConcurrentHashMap<>();
            jdbcTemplate.update("DELETE FROM hybrid_cold_rollup");
            jdbcTemplate.update("UPDATE hybrid_flush_watermark SET committed_gen = 0 WHERE id = 1");
        } finally {
            swapLock.writeLock().unlock();
            flushMutex.unlock();
        }
    }

    public void ingest(String metricKey, long delta) {
        if (delta <= 0) {
            return;
        }
        swapLock.readLock().lock();
        try {
            activeBucket.computeIfAbsent(metricKey, k -> new LongAdder()).add(delta);
        } finally {
            swapLock.readLock().unlock();
        }
    }

    /**
     * Rotates the active Hot generation (if non-empty) and flushes all sealed generations (> committed_gen)
     * into Cold DB inside a single atomic RDBMS transaction alongside the watermark bump.
     */
    public long flushHotToCold() {
        flushMutex.lock();
        try {
            Long currentCommittedObj = jdbcTemplate.queryForObject(
                    "SELECT committed_gen FROM hybrid_flush_watermark WHERE id = 1", Long.class);
            long committedBefore = currentCommittedObj == null ? 0L : currentCommittedObj;

            final long targetGenToCommit;
            swapLock.writeLock().lock();
            try {
                if (!activeBucket.isEmpty()) {
                    long sealed = activeGen;
                    sealedGenerations.put(sealed, activeBucket);
                    activeGen = sealed + 1L;
                    activeBucket = new ConcurrentHashMap<>();
                    targetGenToCommit = sealed;
                } else if (!sealedGenerations.tailMap(committedBefore, false).isEmpty()) {
                    // Recover any previously sealed generations stranded by a transient DB rollback
                    targetGenToCommit = sealedGenerations.lastKey();
                } else {
                    return committedBefore;
                }
            } finally {
                swapLock.writeLock().unlock();
            }

            Long newWatermark = txTemplate.execute(status -> {
                Long currentCommitted = jdbcTemplate.queryForObject(
                        "SELECT committed_gen FROM hybrid_flush_watermark WHERE id = 1", Long.class);
                long committed = currentCommitted == null ? 0L : currentCommitted;

                var pending = sealedGenerations.subMap(committed, false, targetGenToCommit, true);
                for (var genEntry : pending.entrySet()) {
                    for (var metricEntry : genEntry.getValue().entrySet()) {
                        long delta = metricEntry.getValue().sum();
                        if (delta <= 0) {
                            continue;
                        }
                        int updated = jdbcTemplate.update(
                                "UPDATE hybrid_cold_rollup SET total_count = total_count + ? WHERE metric_key = ?",
                                delta, metricEntry.getKey());
                        if (updated == 0) {
                            jdbcTemplate.update(
                                    "INSERT INTO hybrid_cold_rollup (metric_key, total_count) VALUES (?, ?)",
                                    metricEntry.getKey(), delta);
                        }
                    }
                }
                jdbcTemplate.update(
                        "UPDATE hybrid_flush_watermark SET committed_gen = ? WHERE id = 1", targetGenToCommit);
                return targetGenToCommit;
            });

            long wm = newWatermark == null ? committedBefore : newWatermark;
            long safeEvictBelow = wm - MAX_RETAINED_GENERATIONS;
            if (safeEvictBelow >= minRetainedGen) {
                swapLock.writeLock().lock();
                try {
                    while (!sealedGenerations.isEmpty() && sealedGenerations.firstKey() <= safeEvictBelow) {
                        sealedGenerations.pollFirstEntry();
                    }
                    minRetainedGen = sealedGenerations.isEmpty() ? activeGen : sealedGenerations.firstKey();
                } finally {
                    swapLock.writeLock().unlock();
                }
            }
            return wm;
        } finally {
            flushMutex.unlock();
        }
    }

    public CombinedMetricSnapshot queryCombined(String metricKey) {
        for (int attempt = 0; attempt < 3; attempt++) {
            Map<String, Object> row = jdbcTemplate.queryForMap("""
                    SELECT w.committed_gen AS committed_gen,
                           COALESCE(r.total_count, 0) AS cold_total
                    FROM hybrid_flush_watermark w
                    LEFT JOIN hybrid_cold_rollup r ON r.metric_key = ?
                    WHERE w.id = 1
                    """, metricKey);

            long committedGen = ((Number) (row.get("COMMITTED_GEN") != null
                    ? row.get("COMMITTED_GEN") : row.get("committed_gen"))).longValue();
            long coldTotal = ((Number) (row.get("COLD_TOTAL") != null
                    ? row.get("COLD_TOTAL") : row.get("cold_total"))).longValue();

            long hotUnflushed = 0L;
            long currentGenSnapshot;
            boolean overrun = false;
            swapLock.readLock().lock();
            try {
                if (committedGen + 1L < minRetainedGen) {
                    overrun = true;
                    currentGenSnapshot = activeGen;
                } else {
                    currentGenSnapshot = activeGen;
                    for (var entry : sealedGenerations.tailMap(committedGen, false).entrySet()) {
                        LongAdder adder = entry.getValue().get(metricKey);
                        if (adder != null) {
                            hotUnflushed += adder.sum();
                        }
                    }
                    if (currentGenSnapshot > committedGen) {
                        LongAdder activeAdder = activeBucket.get(metricKey);
                        if (activeAdder != null) {
                            hotUnflushed += activeAdder.sum();
                        }
                    }
                }
            } finally {
                swapLock.readLock().unlock();
            }

            if (!overrun || attempt == 2) {
                return new CombinedMetricSnapshot(
                        metricKey,
                        committedGen,
                        currentGenSnapshot,
                        coldTotal,
                        hotUnflushed,
                        coldTotal + hotUnflushed
                );
            }
        }
        throw new IllegalStateException("Unreachable queryCombined retry exhaustion");
    }

    public HybridContentionBenchmarkReport runContentionVerification(int totalEvents) {
        benchmarkMutex.lock();
        try {
            return runContentionVerificationInternal(totalEvents);
        } finally {
            benchmarkMutex.unlock();
        }
    }

    private HybridContentionBenchmarkReport runContentionVerificationInternal(int totalEvents) {
        int boundedEvents = Math.max(400, Math.min(totalEvents, 40_000));
        String metricKey = "OPENAPI_TILE_HITS";
        resetState();

        AtomicLong groundTruthIngested = new AtomicLong();
        AtomicLong flushCycles = new AtomicLong();
        AtomicLong readsChecked = new AtomicLong();
        AtomicLong violations = new AtomicLong();

        int writerCount = 4;
        int perWriter = boundedEvents / writerCount;
        int remainder = boundedEvents % writerCount;

        Thread[] writers = new Thread[writerCount];
        for (int w = 0; w < writerCount; w++) {
            final int quota = perWriter + (w == 0 ? remainder : 0);
            writers[w] = new Thread(() -> {
                for (int i = 0; i < quota; i++) {
                    ingest(metricKey, 1L);
                    groundTruthIngested.incrementAndGet();
                    if (i % 250 == 0) {
                        Thread.yield();
                    }
                }
            }, "hot-writer-" + w);
        }

        AtomicLong stopSignal = new AtomicLong(0L);
        Thread flusher = new Thread(() -> {
            while (stopSignal.get() == 0L) {
                flushHotToCold();
                flushCycles.incrementAndGet();
                Thread.yield();
            }
        }, "cold-flusher");

        Thread verifier = new Thread(() -> {
            long lastSeen = 0L;
            while (stopSignal.get() == 0L) {
                long completedBefore = groundTruthIngested.get();
                CombinedMetricSnapshot snap = queryCombined(metricKey);
                long completedAfter = groundTruthIngested.get() + writerCount;
                if (snap.exactCombinedTotal() < completedBefore
                        || snap.exactCombinedTotal() > completedAfter
                        || snap.exactCombinedTotal() < lastSeen) {
                    violations.incrementAndGet();
                }
                lastSeen = snap.exactCombinedTotal();
                readsChecked.incrementAndGet();
            }
        }, "hybrid-reader");

        try {
            flusher.start();
            verifier.start();
            for (Thread t : writers) {
                t.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            stopSignal.set(1L);
            flusher.join();
            verifier.join();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Hybrid contention benchmark interrupted", ex);
        }

        flushHotToCold();
        int tailHotEvents = 37;
        for (int i = 0; i < tailHotEvents; i++) {
            ingest(metricKey, 1L);
        }
        int expectedGrandTotal = boundedEvents + tailHotEvents;

        CombinedMetricSnapshot preFlush = queryCombined(metricKey);
        flushHotToCold();
        CombinedMetricSnapshot postFlush = queryCombined(metricKey);

        if (preFlush.exactCombinedTotal() != expectedGrandTotal || postFlush.exactCombinedTotal() != expectedGrandTotal) {
            violations.incrementAndGet();
        }

        return new HybridContentionBenchmarkReport(
                metricKey,
                expectedGrandTotal,
                (int) flushCycles.get(),
                (int) readsChecked.get(),
                (int) violations.get(),
                preFlush,
                postFlush
        );
    }
}
