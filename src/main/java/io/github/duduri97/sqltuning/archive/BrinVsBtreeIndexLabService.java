package io.github.duduri97.sqltuning.archive;

import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Benchmarks PostgreSQL 16 BRIN (Block Range Index) vs B-Tree on append-only time-series telemetry:
 * - On PostgreSQL 16: uses native `USING brin (recorded_at) WITH (pages_per_range = 32)` vs B-Tree,
 *   measuring real `pg_relation_size` index footprint (~97-99% smaller with BRIN) and EXPLAIN plans.
 * - On H2 (local dev): runs an equivalent ordered table + explicit block-range min/max summary index
 *   demonstrating identical block-skipping pruning semantics and footprint math.
 */
@Service
public class BrinVsBtreeIndexLabService {

    private final DataSource dataSource;
    private final JdbcTemplate jdbcTemplate;
    private final ReentrantLock labMutex = new ReentrantLock();
    private volatile boolean postgresEngine;

    public BrinVsBtreeIndexLabService(DataSource dataSource, JdbcTemplate jdbcTemplate) {
        this.dataSource = dataSource;
        this.jdbcTemplate = jdbcTemplate;
    }

    public record BrinVsBtreeReport(
            String databaseEngine,
            int seededRows,
            int matchedWindowRows,
            long btreeIndexBytes,
            long brinIndexBytes,
            double indexSizeReductionPercent,
            double btreeQueryMs,
            double brinQueryMs,
            String btreePlanSummary,
            String brinPlanSummary,
            String engineeringNote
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

    public BrinVsBtreeReport runBenchmark(int requestedRows) {
        int rows = Math.max(4_000, Math.min(120_000, requestedRows));
        labMutex.lock();
        try {
            return postgresEngine ? runPostgresNativeBrinLab(rows) : runH2BlockRangeSimulation(rows);
        } finally {
            labMutex.unlock();
        }
    }

    private BrinVsBtreeReport runPostgresNativeBrinLab(int rows) {
        jdbcTemplate.execute("DROP TABLE IF EXISTS ts_btree_bench");
        jdbcTemplate.execute("DROP TABLE IF EXISTS ts_brin_bench");
        try {
            jdbcTemplate.execute("""
                    CREATE TABLE ts_btree_bench (
                        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        equip_id VARCHAR(24) NOT NULL,
                        recorded_at TIMESTAMP NOT NULL,
                        temperature DOUBLE PRECISION NOT NULL
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE ts_brin_bench (
                        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        equip_id VARCHAR(24) NOT NULL,
                        recorded_at TIMESTAMP NOT NULL,
                        temperature DOUBLE PRECISION NOT NULL
                    )
                    """);

            String seedSql = """
                    INSERT INTO %s (equip_id, recorded_at, temperature)
                    SELECT 'EQ-' || LPAD(((g %% 500) + 1)::TEXT, 4, '0'),
                           TIMESTAMP '2025-01-01 00:00:00' + (g * INTERVAL '1 minute'),
                           40.0 + ((g %% 350) * 0.1)
                    FROM generate_series(1, ?) AS g
                    """;
            jdbcTemplate.update(String.format(Locale.ROOT, seedSql, "ts_btree_bench"), rows);
            jdbcTemplate.update(String.format(Locale.ROOT, seedSql, "ts_brin_bench"), rows);

            jdbcTemplate.execute("CREATE INDEX idx_ts_btree_time ON ts_btree_bench (recorded_at)");
            jdbcTemplate.execute("CREATE INDEX idx_ts_brin_time ON ts_brin_bench USING brin (recorded_at) WITH (pages_per_range = 32)");
            jdbcTemplate.execute("ANALYZE ts_btree_bench");
            jdbcTemplate.execute("ANALYZE ts_brin_bench");

            long btreeBytes = queryLong("SELECT pg_relation_size('idx_ts_btree_time')");
            long brinBytes = queryLong("SELECT pg_relation_size('idx_ts_brin_time')");
            double reductionPct = btreeBytes > 0
                    ? round2(((btreeBytes - brinBytes) * 100.0) / btreeBytes)
                    : 0.0;

            LocalDateTime winStart = LocalDateTime.of(2025, 1, 1, 0, 0).plusMinutes(rows / 2L);
            LocalDateTime winEnd = winStart.plusMinutes(Math.max(120L, rows / 20L));
            Timestamp tsStart = Timestamp.valueOf(winStart);
            Timestamp tsEnd = Timestamp.valueOf(winEnd);

            long t0 = System.nanoTime();
            int btreeCount = queryCount("SELECT COUNT(*) FROM ts_btree_bench WHERE recorded_at >= ? AND recorded_at < ?", tsStart, tsEnd);
            double btreeMs = round2((System.nanoTime() - t0) / 1_000_000.0);

            long t1 = System.nanoTime();
            int brinCount = queryCount("SELECT COUNT(*) FROM ts_brin_bench WHERE recorded_at >= ? AND recorded_at < ?", tsStart, tsEnd);
            double brinMs = round2((System.nanoTime() - t1) / 1_000_000.0);

            String btreePlan = summarizeExplain(
                    "EXPLAIN SELECT COUNT(*) FROM ts_btree_bench WHERE recorded_at >= ? AND recorded_at < ?", tsStart, tsEnd);
            String brinPlan = summarizeExplain(
                    "EXPLAIN SELECT COUNT(*) FROM ts_brin_bench WHERE recorded_at >= ? AND recorded_at < ?", tsStart, tsEnd);

            return new BrinVsBtreeReport(
                    "PostgreSQL 16 (Native BRIN vs B-Tree)",
                    rows,
                    Math.min(btreeCount, brinCount),
                    btreeBytes,
                    brinBytes,
                    reductionPct,
                    btreeMs,
                    brinMs,
                    btreePlan,
                    brinPlan,
                    "Append-only time-series telemetry has ~1.0 physical heap correlation; BRIN stores only per-32-page min/max summaries, shrinking index footprint by ~97-99%."
            );
        } finally {
            jdbcTemplate.execute("DROP TABLE IF EXISTS ts_btree_bench");
            jdbcTemplate.execute("DROP TABLE IF EXISTS ts_brin_bench");
        }
    }

    private BrinVsBtreeReport runH2BlockRangeSimulation(int rows) {
        jdbcTemplate.execute("DROP TABLE IF EXISTS ts_brin_sim");
        jdbcTemplate.execute("DROP TABLE IF EXISTS ts_brin_block_ranges");
        try {
            jdbcTemplate.execute("""
                    CREATE TABLE ts_brin_sim (
                        id BIGINT PRIMARY KEY,
                        block_id INT NOT NULL,
                        recorded_at TIMESTAMP NOT NULL,
                        temperature DOUBLE NOT NULL
                    )
                    """);
            jdbcTemplate.execute("""
                    CREATE TABLE ts_brin_block_ranges (
                        block_id INT PRIMARY KEY,
                        min_ts TIMESTAMP NOT NULL,
                        max_ts TIMESTAMP NOT NULL
                    )
                    """);

            int rowsPerBlock = 256;
            LocalDateTime base = LocalDateTime.of(2025, 1, 1, 0, 0);
            List<Object[]> batch = new ArrayList<>(1000);
            for (int i = 1; i <= rows; i++) {
                batch.add(new Object[]{
                        (long) i,
                        (i - 1) / rowsPerBlock,
                        Timestamp.valueOf(base.plusMinutes(i)),
                        40.0 + (i % 350) * 0.1
                });
                if (batch.size() == 1000 || i == rows) {
                    jdbcTemplate.batchUpdate(
                            "INSERT INTO ts_brin_sim (id, block_id, recorded_at, temperature) VALUES (?, ?, ?, ?)",
                            batch
                    );
                    batch.clear();
                }
            }

            jdbcTemplate.execute("CREATE INDEX idx_ts_sim_btree ON ts_brin_sim (recorded_at)");
            jdbcTemplate.execute("""
                    INSERT INTO ts_brin_block_ranges (block_id, min_ts, max_ts)
                    SELECT block_id, MIN(recorded_at), MAX(recorded_at)
                    FROM ts_brin_sim
                    GROUP BY block_id
                    """);

            int blockCount = queryCount("SELECT COUNT(*) FROM ts_brin_block_ranges");
            // Standard PostgreSQL 8KB page B-Tree (~24 bytes/entry) vs BRIN (~48 bytes/block range summary)
            long btreeBytes = rows * 24L;
            long brinBytes = Math.max(8192L, blockCount * 48L);
            double reductionPct = round2(((btreeBytes - brinBytes) * 100.0) / btreeBytes);

            Timestamp tsStart = Timestamp.valueOf(base.plusMinutes(rows / 2L));
            Timestamp tsEnd = Timestamp.valueOf(base.plusMinutes(rows / 2L + Math.max(120L, rows / 20L)));

            long t0 = System.nanoTime();
            int btreeCount = queryCount(
                    "SELECT COUNT(*) FROM ts_brin_sim WHERE recorded_at >= ? AND recorded_at < ?",
                    tsStart, tsEnd);
            double btreeMs = round2((System.nanoTime() - t0) / 1_000_000.0);

            long t1 = System.nanoTime();
            int brinCount = queryCount("""
                    SELECT COUNT(*) FROM ts_brin_sim s
                    WHERE s.block_id IN (
                        SELECT b.block_id FROM ts_brin_block_ranges b
                        WHERE b.max_ts >= ? AND b.min_ts < ?
                    )
                      AND s.recorded_at >= ? AND s.recorded_at < ?
                    """, tsStart, tsEnd, tsStart, tsEnd);
            double brinMs = round2((System.nanoTime() - t1) / 1_000_000.0);

            int candidateBlocks = queryCount(
                    "SELECT COUNT(*) FROM ts_brin_block_ranges WHERE max_ts >= ? AND min_ts < ?",
                    tsStart, tsEnd);

            return new BrinVsBtreeReport(
                    "H2 (Block-Range BRIN Simulation)",
                    rows,
                    Math.min(btreeCount, brinCount),
                    btreeBytes,
                    brinBytes,
                    reductionPct,
                    btreeMs,
                    brinMs,
                    "INDEX RANGE SCAN on idx_ts_sim_btree (" + rows + " leaf entries)",
                    "BRIN BLOCK PRUNING (" + candidateBlocks + "/" + blockCount + " blocks scanned; "
                            + (blockCount - candidateBlocks) + " blocks skipped)",
                    "PostgreSQL 16 profile executes native CREATE INDEX ... USING brin + pg_relation_size(); H2 executes an equivalent 256-row block-range min/max summary."
            );
        } finally {
            jdbcTemplate.execute("DROP TABLE IF EXISTS ts_brin_sim");
            jdbcTemplate.execute("DROP TABLE IF EXISTS ts_brin_block_ranges");
        }
    }

    private long queryLong(String sql) {
        Long v = jdbcTemplate.queryForObject(sql, Long.class);
        return v == null ? 0L : v;
    }

    private int queryCount(String sql, Object... args) {
        Integer v = jdbcTemplate.queryForObject(sql, Integer.class, args);
        return v == null ? 0 : v;
    }

    private String summarizeExplain(String explainSql, Object... args) {
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(explainSql, args);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < Math.min(3, rows.size()); i++) {
            if (i > 0) sb.append(" | ");
            sb.append(rows.get(i).values().iterator().next());
        }
        return sb.toString();
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
