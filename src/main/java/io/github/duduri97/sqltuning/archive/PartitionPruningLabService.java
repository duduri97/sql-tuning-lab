package io.github.duduri97.sqltuning.archive;

import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Benchmarks Time-Series Monthly Partition Pruning & Zero-Bloat Retention Lifecycle:
 * - On PostgreSQL 16: creates a native declarative `PARTITION BY RANGE (occurred_at)` parent table with 12 monthly
 *   partitions, verifies plan-time partition pruning via EXPLAIN (scanning only p2025_11), and compares bulk DELETE
 *   (MVCC dead-tuple bloat, 0% immediate disk reclamation) against O(1) `ALTER TABLE ... DETACH PARTITION` + `DROP TABLE`.
 * - On H2 (local dev): executes an equivalent 12-month shard table vs monolithic table comparison.
 */
@Service
public class PartitionPruningLabService {

    private final DataSource dataSource;
    private final JdbcTemplate jdbcTemplate;
    private final ReentrantLock benchmarkMutex = new ReentrantLock();
    private volatile boolean postgresEngine;

    public PartitionPruningLabService(DataSource dataSource, JdbcTemplate jdbcTemplate) {
        this.dataSource = dataSource;
        this.jdbcTemplate = jdbcTemplate;
    }

    public record PartitionPruningReport(
            String databaseEngine,
            int seededMonths,
            int totalSeededRows,
            int targetMonthRowCount,
            double monolithicQueryMs,
            double partitionedQueryMs,
            String monolithicPlanSummary,
            String partitionedPlanSummary,
            boolean singlePartitionPruned,
            double bulkDeleteMs,
            double detachDropPartitionMs,
            long monolithicBytesBeforeDelete,
            long monolithicBytesAfterDelete,
            long partitionedBytesBeforeDrop,
            long partitionedBytesAfterDrop,
            double partitionedSpaceReclaimedPercent
    ) {}

    @PostConstruct
    public void detectEngine() {
        try (Connection conn = dataSource.getConnection()) {
            String product = conn.getMetaData().getDatabaseProductName();
            this.postgresEngine = product != null && product.toLowerCase(Locale.ROOT).contains("postgres");
        } catch (Exception ex) {
            this.postgresEngine = false;
        }
    }

    public PartitionPruningReport runMonthlyPartitionBenchmark(int rowsPerMonth) {
        int safeRowsPerMonth = Math.max(200, Math.min(rowsPerMonth, 5_000));
        benchmarkMutex.lock();
        try {
            if (postgresEngine) {
                return runNativePostgresRangePartitionBenchmark(safeRowsPerMonth);
            }
            return runH2MonthlyShardSimulation(safeRowsPerMonth);
        } finally {
            benchmarkMutex.unlock();
        }
    }

    private PartitionPruningReport runNativePostgresRangePartitionBenchmark(int rowsPerMonth) {
        jdbcTemplate.execute("DROP TABLE IF EXISTS telemetry_history_mono CASCADE");
        jdbcTemplate.execute("DROP TABLE IF EXISTS telemetry_history_part CASCADE");
        for (int m = 1; m <= 12; m++) {
            jdbcTemplate.execute(String.format("DROP TABLE IF EXISTS telemetry_history_p2025_%02d CASCADE", m));
        }

        jdbcTemplate.execute("""
                CREATE TABLE telemetry_history_mono (
                    id BIGINT NOT NULL,
                    occurred_at TIMESTAMP NOT NULL,
                    sensor_code VARCHAR(32) NOT NULL,
                    payload_val INT NOT NULL,
                    padding VARCHAR(120) NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE TABLE telemetry_history_part (
                    id BIGINT NOT NULL,
                    occurred_at TIMESTAMP NOT NULL,
                    sensor_code VARCHAR(32) NOT NULL,
                    payload_val INT NOT NULL,
                    padding VARCHAR(120) NOT NULL
                ) PARTITION BY RANGE (occurred_at)
                """);

        for (int m = 1; m <= 12; m++) {
            LocalDate start = LocalDate.of(2025, m, 1);
            LocalDate end = start.plusMonths(1);
            String partName = String.format("telemetry_history_p2025_%02d", m);
            jdbcTemplate.execute(String.format("""
                    CREATE TABLE %s PARTITION OF telemetry_history_part
                    FOR VALUES FROM ('%s 00:00:00') TO ('%s 00:00:00')
                    """, partName, start, end));
        }

        int totalRows = seedTwelveMonths("telemetry_history_mono", "telemetry_history_part", rowsPerMonth);
        jdbcTemplate.execute("ANALYZE telemetry_history_mono");
        jdbcTemplate.execute("ANALYZE telemetry_history_part");

        String monoQuery = """
                SELECT COUNT(*) FROM telemetry_history_mono
                WHERE occurred_at >= TIMESTAMP '2025-11-01 00:00:00'
                  AND occurred_at <  TIMESTAMP '2025-12-01 00:00:00'
                  AND payload_val >= 0
                """;
        String partQuery = """
                SELECT COUNT(*) FROM telemetry_history_part
                WHERE occurred_at >= TIMESTAMP '2025-11-01 00:00:00'
                  AND occurred_at <  TIMESTAMP '2025-12-01 00:00:00'
                  AND payload_val >= 0
                """;

        String monoPlan = explainSimple(monoQuery);
        String partPlan = explainSimple(partQuery);
        boolean pruned = partPlan.toLowerCase(Locale.ROOT).contains("telemetry_history_p2025_11")
                && !partPlan.toLowerCase(Locale.ROOT).contains("telemetry_history_p2025_01");

        Integer monoCount = jdbcTemplate.queryForObject(monoQuery, Integer.class);
        Integer partCount = jdbcTemplate.queryForObject(partQuery, Integer.class);
        if (monoCount == null || !monoCount.equals(partCount)) {
            throw new IllegalStateException("Partitioned query count mismatch");
        }

        double monoMs = timeQueryMs(monoQuery, 5);
        double partMs = timeQueryMs(partQuery, 5);

        long monoBeforeBytes = queryPostgresTableSize("telemetry_history_mono");
        long partBeforeBytes = queryPostgresPartitionedTotalSize();

        // Purge Q1 (Jan-Mar 2025 = 25% of data): DELETE on monolithic vs DETACH + DROP on partitioned
        long tDel = System.nanoTime();
        jdbcTemplate.update("""
                DELETE FROM telemetry_history_mono
                WHERE occurred_at >= TIMESTAMP '2025-01-01 00:00:00'
                  AND occurred_at <  TIMESTAMP '2025-04-01 00:00:00'
                """);
        double deleteMs = round3((System.nanoTime() - tDel) / 1_000_000.0);

        long tDrop = System.nanoTime();
        for (int m = 1; m <= 3; m++) {
            String p = String.format("telemetry_history_p2025_%02d", m);
            jdbcTemplate.execute("ALTER TABLE telemetry_history_part DETACH PARTITION " + p);
            jdbcTemplate.execute("DROP TABLE " + p);
        }
        double dropMs = round3((System.nanoTime() - tDrop) / 1_000_000.0);

        long monoAfterBytes = queryPostgresTableSize("telemetry_history_mono");
        long partAfterBytes = queryPostgresPartitionedTotalSize();
        double reclaimedPct = partBeforeBytes > 0
                ? round2(((partBeforeBytes - partAfterBytes) * 100.0) / partBeforeBytes)
                : 0.0;

        return new PartitionPruningReport(
                "POSTGRESQL_DECLARATIVE_RANGE_PARTITION",
                12,
                totalRows,
                partCount,
                monoMs,
                partMs,
                monoPlan,
                partPlan,
                pruned,
                deleteMs,
                dropMs,
                monoBeforeBytes,
                monoAfterBytes,
                partBeforeBytes,
                partAfterBytes,
                reclaimedPct
        );
    }

    private PartitionPruningReport runH2MonthlyShardSimulation(int rowsPerMonth) {
        jdbcTemplate.execute("DROP TABLE IF EXISTS telemetry_history_mono");
        for (int m = 1; m <= 12; m++) {
            jdbcTemplate.execute(String.format("DROP TABLE IF EXISTS telemetry_shard_2025_%02d", m));
        }

        String ddl = """
                CREATE TABLE %s (
                    id BIGINT PRIMARY KEY,
                    occurred_at TIMESTAMP NOT NULL,
                    sensor_code VARCHAR(32) NOT NULL,
                    payload_val INT NOT NULL,
                    padding VARCHAR(120) NOT NULL
                )
                """;
        jdbcTemplate.execute(String.format(ddl, "telemetry_history_mono"));
        for (int m = 1; m <= 12; m++) {
            jdbcTemplate.execute(String.format(ddl, String.format("telemetry_shard_2025_%02d", m)));
        }

        int totalRows = 0;
        String pad = "SYNTHETIC-TELEMETRY-PAYLOAD-BLOCK-0123456789ABCDEF";
        long seqId = 1L;
        for (int m = 1; m <= 12; m++) {
            String shard = String.format("telemetry_shard_2025_%02d", m);
            String insertMono = "INSERT INTO telemetry_history_mono VALUES (?, ?, ?, ?, ?)";
            String insertShard = "INSERT INTO " + shard + " VALUES (?, ?, ?, ?, ?)";
            List<Object[]> batch = new ArrayList<>(rowsPerMonth);
            LocalDateTime base = LocalDateTime.of(2025, m, 1, 0, 0);
            for (int i = 0; i < rowsPerMonth; i++) {
                long id = seqId++;
                batch.add(new Object[]{
                        id,
                        Timestamp.valueOf(base.plusMinutes((i * 15L) % 40_000L)),
                        String.format("EQ-01-%04d", (i % 200) + 1),
                        i % 100,
                        pad
                });
            }
            jdbcTemplate.batchUpdate(insertMono, batch);
            jdbcTemplate.batchUpdate(insertShard, batch);
            totalRows += rowsPerMonth;
        }

        String monoQuery = """
                SELECT COUNT(*) FROM telemetry_history_mono
                WHERE occurred_at >= TIMESTAMP '2025-11-01 00:00:00'
                  AND occurred_at <  TIMESTAMP '2025-12-01 00:00:00'
                  AND payload_val >= 0
                """;
        String shardQuery = "SELECT COUNT(*) FROM telemetry_shard_2025_11 WHERE payload_val >= 0";

        String monoPlan = explainSimple(monoQuery);
        String shardPlan = explainSimple(shardQuery);
        Integer monoCount = jdbcTemplate.queryForObject(monoQuery, Integer.class);
        Integer shardCount = jdbcTemplate.queryForObject(shardQuery, Integer.class);
        if (monoCount == null || !monoCount.equals(shardCount)) {
            throw new IllegalStateException("Shard count mismatch");
        }

        double monoMs = timeQueryMs(monoQuery, 5);
        double partMs = timeQueryMs(shardQuery, 5);

        long estBytesPerRow = 180L;
        long beforeBytes = totalRows * estBytesPerRow;

        long tDel = System.nanoTime();
        jdbcTemplate.update("""
                DELETE FROM telemetry_history_mono
                WHERE occurred_at >= TIMESTAMP '2025-01-01 00:00:00'
                  AND occurred_at <  TIMESTAMP '2025-04-01 00:00:00'
                """);
        double deleteMs = round3((System.nanoTime() - tDel) / 1_000_000.0);

        long tDrop = System.nanoTime();
        for (int m = 1; m <= 3; m++) {
            jdbcTemplate.execute(String.format("DROP TABLE telemetry_shard_2025_%02d", m));
        }
        double dropMs = round3((System.nanoTime() - tDrop) / 1_000_000.0);

        long afterDropBytes = (totalRows - 3L * rowsPerMonth) * estBytesPerRow;

        return new PartitionPruningReport(
                "H2_MONTHLY_SHARD_SIMULATION",
                12,
                totalRows,
                shardCount,
                monoMs,
                partMs,
                monoPlan,
                shardPlan,
                true,
                deleteMs,
                dropMs,
                beforeBytes,
                beforeBytes,
                beforeBytes,
                afterDropBytes,
                25.0
        );
    }

    private int seedTwelveMonths(String monoTable, String partTable, int rowsPerMonth) {
        String insertMono = "INSERT INTO " + monoTable + " VALUES (?, ?, ?, ?, ?)";
        String insertPart = "INSERT INTO " + partTable + " VALUES (?, ?, ?, ?, ?)";
        String pad = "SYNTHETIC-TELEMETRY-PAYLOAD-BLOCK-0123456789ABCDEF";
        long seqId = 1L;
        int total = 0;
        for (int m = 1; m <= 12; m++) {
            List<Object[]> batch = new ArrayList<>(rowsPerMonth);
            LocalDateTime base = LocalDateTime.of(2025, m, 1, 0, 0);
            for (int i = 0; i < rowsPerMonth; i++) {
                batch.add(new Object[]{
                        seqId++,
                        Timestamp.valueOf(base.plusMinutes((i * 15L) % 40_000L)),
                        String.format("EQ-01-%04d", (i % 200) + 1),
                        i % 100,
                        pad
                });
            }
            jdbcTemplate.batchUpdate(insertMono, batch);
            jdbcTemplate.batchUpdate(insertPart, batch);
            total += rowsPerMonth;
        }
        return total;
    }

    private long queryPostgresTableSize(String tableName) {
        Long bytes = jdbcTemplate.queryForObject("SELECT pg_total_relation_size(?)", Long.class, tableName);
        return bytes == null ? 0L : bytes;
    }

    private long queryPostgresPartitionedTotalSize() {
        Long bytes = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(pg_total_relation_size(inhrelid)), 0)
                FROM pg_inherits
                WHERE inhparent = 'telemetry_history_part'::regclass
                """, Long.class);
        return bytes == null ? 0L : bytes;
    }

    private String explainSimple(String sql) {
        List<Map<String, Object>> rows = jdbcTemplate.queryForList("EXPLAIN " + sql);
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> r : rows) {
            r.values().forEach(v -> sb.append(v).append("\n"));
        }
        return sb.toString().trim();
    }

    private double timeQueryMs(String sql, int rounds) {
        jdbcTemplate.queryForObject(sql, Integer.class);
        long start = System.nanoTime();
        for (int i = 0; i < rounds; i++) {
            jdbcTemplate.queryForObject(sql, Integer.class);
        }
        return round3(((System.nanoTime() - start) / 1_000_000.0) / rounds);
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    private static double round3(double v) {
        return Math.round(v * 1000.0) / 1000.0;
    }
}
