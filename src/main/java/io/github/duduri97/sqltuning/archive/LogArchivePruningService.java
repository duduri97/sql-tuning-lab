package io.github.duduri97.sqltuning.archive;

import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Reproduces the atomic single-transaction "Insert -> Multi-Dimensional Daily Rollup -> ~75% Noisy Detail Prune"
 * operational log storage optimization pipeline:
 *  1) Bulk-loads 100% of daily raw activity events
 *  2) Pre-aggregates TOTAL, HOUR, ENDPOINT, and LAYER slices into activity_daily_summary
 *  3) Prunes routine UI polling & tile-read GET rows (~75% volume) while retaining forensic rows
 *     (PAGE_VIEW/DWELL, non-GET mutations, 4xx/5xx blocks, and explicit layer-targeted queries)
 */
@Service
public class LogArchivePruningService {

    private final JdbcTemplate jdbcTemplate;

    public LogArchivePruningService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public record PruningReport(
            String archiveDate,
            int rawInsertedRows,
            int summaryRollupSlices,
            long rolledUpTotalCount,
            int retainedForensicRows,
            int prunedNoiseRows,
            double detailReductionPercent,
            double elapsedMs,
            List<Map<String, Object>> summarySample
    ) {}

    @PostConstruct
    public void ensureSchema() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS activity_log_detail (
                    id BIGINT PRIMARY KEY,
                    archive_date DATE NOT NULL,
                    occurred_hour INT NOT NULL,
                    user_id VARCHAR(40) NOT NULL,
                    event_type VARCHAR(24) NOT NULL,
                    http_method VARCHAR(10) NOT NULL,
                    endpoint VARCHAR(120) NOT NULL,
                    target_layer VARCHAR(40),
                    http_status INT NOT NULL,
                    duration_ms INT NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS idx_act_detail_date_type
                ON activity_log_detail (archive_date, event_type, http_status)
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS activity_daily_summary (
                    archive_date DATE NOT NULL,
                    slice_type VARCHAR(20) NOT NULL,
                    slice_key VARCHAR(120) NOT NULL,
                    event_count BIGINT NOT NULL,
                    unique_users BIGINT NOT NULL,
                    avg_duration_ms DOUBLE PRECISION NOT NULL,
                    PRIMARY KEY (archive_date, slice_type, slice_key)
                )
                """);
    }

    @Transactional
    public PruningReport simulateDailyArchiveAndPrune(LocalDate date, int rawEventCount) {
        long start = System.nanoTime();

        // Idempotent re-run cleanup for target date
        jdbcTemplate.update("DELETE FROM activity_log_detail WHERE archive_date = ?", date);
        jdbcTemplate.update("DELETE FROM activity_daily_summary WHERE archive_date = ?", date);

        // Step 1: Bulk-insert synthetic daily raw traffic (~75% noisy tile/polling GETs, ~25% forensic events)
        String insertSql = """
                INSERT INTO activity_log_detail
                (id, archive_date, occurred_hour, user_id, event_type, http_method, endpoint, target_layer, http_status, duration_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        List<Object[]> batch = new ArrayList<>(1000);
        LocalDateTime base = date.atStartOfDay();

        for (int i = 1; i <= rawEventCount; i++) {
            int mod = i % 20;
            int hour = (i * 7) % 24;
            String user = String.format("usr-%03d", (i % 80) + 1);
            String eventType;
            String method;
            String endpoint;
            String targetLayer = null;
            int status = 200;
            int duration = 8 + (i % 40);

            if (mod < 15) {
                // 15/20 = 75.0% noisy routine polling / map tile GETs / internal health hops
                eventType = (mod % 2 == 0) ? "TILE_READ" : "INTERNAL_POLL";
                method = "GET";
                endpoint = (mod % 2 == 0) ? "/geoserver/spatial/wms" : "/api/v1/health";
            } else if (mod == 15 || mod == 16) {
                // 10% PAGE_VIEW & DWELL
                eventType = (mod == 15) ? "PAGE_VIEW" : "DWELL";
                method = "POST";
                endpoint = "/viewer/split-twin";
                duration = 18_000;
            } else if (mod == 17) {
                // 5% state mutation
                eventType = "ADMIN_MUTATION";
                method = "POST";
                endpoint = "/api/v1/keys/approve";
            } else if (mod == 18) {
                // 5% security denial / quota block
                eventType = "SECURITY_DENY";
                method = "GET";
                endpoint = "/openapi/v1/transform";
                status = (i % 2 == 0) ? 401 : 429;
            } else {
                // 5% explicit spatial layer feature query
                eventType = "LAYER_QUERY";
                method = "GET";
                endpoint = "/openapi/v1/features/geojson";
                targetLayer = (i % 2 == 0) ? "SENSOR" : "LANDMARK";
            }

            batch.add(new Object[]{
                    (long) i + date.toEpochDay() * 1_000_000L,
                    java.sql.Date.valueOf(date),
                    hour,
                    user,
                    eventType,
                    method,
                    endpoint,
                    targetLayer,
                    status,
                    duration
            });
            if (batch.size() == 1000 || i == rawEventCount) {
                jdbcTemplate.batchUpdate(insertSql, batch);
                batch.clear();
            }
        }

        // Step 2: Materialize multi-dimensional rollups across 100% of raw events BEFORE pruning
        java.sql.Date sqlDate = java.sql.Date.valueOf(date);
        jdbcTemplate.update("""
                INSERT INTO activity_daily_summary (archive_date, slice_type, slice_key, event_count, unique_users, avg_duration_ms)
                SELECT archive_date, 'TOTAL', 'ALL_EVENTS', COUNT(*), COUNT(DISTINCT user_id), AVG(CAST(duration_ms AS DOUBLE PRECISION))
                FROM activity_log_detail WHERE archive_date = ? GROUP BY archive_date
                """, sqlDate);

        jdbcTemplate.update("""
                INSERT INTO activity_daily_summary (archive_date, slice_type, slice_key, event_count, unique_users, avg_duration_ms)
                SELECT archive_date, 'HOUR', CAST(occurred_hour AS VARCHAR(20)), COUNT(*), COUNT(DISTINCT user_id), AVG(CAST(duration_ms AS DOUBLE PRECISION))
                FROM activity_log_detail WHERE archive_date = ? GROUP BY archive_date, occurred_hour
                """, sqlDate);

        jdbcTemplate.update("""
                INSERT INTO activity_daily_summary (archive_date, slice_type, slice_key, event_count, unique_users, avg_duration_ms)
                SELECT archive_date, 'ENDPOINT', endpoint, COUNT(*), COUNT(DISTINCT user_id), AVG(CAST(duration_ms AS DOUBLE PRECISION))
                FROM activity_log_detail WHERE archive_date = ? GROUP BY archive_date, endpoint
                """, sqlDate);

        jdbcTemplate.update("""
                INSERT INTO activity_daily_summary (archive_date, slice_type, slice_key, event_count, unique_users, avg_duration_ms)
                SELECT archive_date, 'LAYER', target_layer, COUNT(*), COUNT(DISTINCT user_id), AVG(CAST(duration_ms AS DOUBLE PRECISION))
                FROM activity_log_detail WHERE archive_date = ? AND target_layer IS NOT NULL GROUP BY archive_date, target_layer
                """, sqlDate);

        // Step 3: Prune low-forensic-value routine GETs (~75% detail reduction) inside the same transaction
        int pruned = jdbcTemplate.update("""
                DELETE FROM activity_log_detail
                WHERE archive_date = ?
                  AND http_method = 'GET'
                  AND http_status < 400
                  AND target_layer IS NULL
                  AND event_type NOT IN ('PAGE_VIEW', 'DWELL')
                """, sqlDate);

        Integer retainedObj = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM activity_log_detail WHERE archive_date = ?", Integer.class, sqlDate);
        Integer sliceCountObj = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM activity_daily_summary WHERE archive_date = ?", Integer.class, sqlDate);
        Long rolledUpTotalObj = jdbcTemplate.queryForObject(
                "SELECT event_count FROM activity_daily_summary WHERE archive_date = ? AND slice_type = 'TOTAL'",
                Long.class, sqlDate);

        int retained = retainedObj == null ? 0 : retainedObj;
        int sliceCount = sliceCountObj == null ? 0 : sliceCountObj;
        long rolledUpTotal = rolledUpTotalObj == null ? 0L : rolledUpTotalObj;
        double reductionPct = rawEventCount == 0
                ? 0.0
                : Math.round((pruned * 1000.0) / rawEventCount) / 10.0;
        double elapsedMs = Math.round(((System.nanoTime() - start) / 1_000_000.0) * 100.0) / 100.0;

        List<Map<String, Object>> sampleSlices = jdbcTemplate.queryForList("""
                SELECT slice_type, slice_key, event_count, unique_users
                FROM activity_daily_summary
                WHERE archive_date = ? AND slice_type IN ('TOTAL', 'ENDPOINT', 'LAYER')
                ORDER BY event_count DESC
                LIMIT 8
                """, sqlDate);

        return new PruningReport(
                date.toString(),
                rawEventCount,
                sliceCount,
                rolledUpTotal,
                retained,
                pruned,
                reductionPct,
                elapsedMs,
                sampleSlices
        );
    }
}
