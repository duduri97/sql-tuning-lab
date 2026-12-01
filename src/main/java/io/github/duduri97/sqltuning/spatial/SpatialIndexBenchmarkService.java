package io.github.duduri97.sqltuning.spatial;

import io.github.duduri97.sqltuning.billing.SqlBenchmarkService.BenchmarkReport;
import io.github.duduri97.sqltuning.billing.SqlBenchmarkService.QueryResult;
import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Spatial SQL Index Benchmark:
 *  - BEFORE: Full-table trigonometric Haversine scan across all coordinates (non-sargable math expression)
 *  - AFTER : Two-stage Bounding-Box composite index scan (idx_spatial_lon_lat) + exact Haversine refinement
 */
@Service
public class SpatialIndexBenchmarkService {

    private final JdbcTemplate jdbcTemplate;
    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();

    public SpatialIndexBenchmarkService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @PostConstruct
    public void ensureSchemaAndInitialSeed() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS spatial_sensors_raw (
                    id BIGINT PRIMARY KEY,
                    sensor_code VARCHAR(32) NOT NULL,
                    longitude DOUBLE PRECISION NOT NULL,
                    latitude DOUBLE PRECISION NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS spatial_sensors_indexed (
                    id BIGINT PRIMARY KEY,
                    sensor_code VARCHAR(32) NOT NULL,
                    longitude DOUBLE PRECISION NOT NULL,
                    latitude DOUBLE PRECISION NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS idx_spatial_lon_lat
                ON spatial_sensors_indexed (longitude, latitude)
                """);

        Integer existing = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM spatial_sensors_indexed", Integer.class);
        if (existing == null || existing == 0) {
            seedCoordinates(30_000);
        }
    }

    public void seedCoordinates(int totalPoints) {
        int bounded = Math.max(1_000, Math.min(totalPoints, 100_000));
        rwLock.writeLock().lock();
        try {
            jdbcTemplate.execute("DELETE FROM spatial_sensors_raw");
            jdbcTemplate.execute("DELETE FROM spatial_sensors_indexed");

            String insertRaw = "INSERT INTO spatial_sensors_raw (id, sensor_code, longitude, latitude) VALUES (?, ?, ?, ?)";
            String insertIdx = "INSERT INTO spatial_sensors_indexed (id, sensor_code, longitude, latitude) VALUES (?, ?, ?, ?)";

            List<Object[]> batch = new ArrayList<>(2000);
            for (int i = 1; i <= bounded; i++) {
                double lon = 126.0 + ((i * 97) % 3500) * 0.001;
                double lat = 34.5 + ((i * 53) % 3700) * 0.001;
                String code = String.format("SNS-%06d", i);
                batch.add(new Object[]{(long) i, code, lon, lat});
                if (batch.size() == 2000 || i == bounded) {
                    jdbcTemplate.batchUpdate(insertRaw, batch);
                    jdbcTemplate.batchUpdate(insertIdx, batch);
                    batch.clear();
                }
            }
            try {
                jdbcTemplate.execute("ANALYZE spatial_sensors_raw");
                jdbcTemplate.execute("ANALYZE spatial_sensors_indexed");
            } catch (Exception ignored) {
                // Best-effort planner statistics refresh for PostgreSQL
            }
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public BenchmarkReport runRadiusBenchmark(double centerLon, double centerLat, double radiusMeters) {
        if (!Double.isFinite(centerLon) || !Double.isFinite(centerLat) || !Double.isFinite(radiusMeters)
                || centerLon < -180.0 || centerLon > 180.0
                || centerLat < -85.0 || centerLat > 85.0
                || radiusMeters < 10.0 || radiusMeters > 100_000.0) {
            throw new IllegalArgumentException("Invalid spatial coordinates or radiusMeters (10..100000)");
        }

        rwLock.readLock().lock();
        try {
            Integer existing = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM spatial_sensors_indexed", Integer.class);
            int total = existing == null ? 0 : existing;

            String haversineExpr = """
                    (6371000.0 * 2.0 * ASIN(SQRT(
                        POWER(SIN(RADIANS(latitude - ?) / 2.0), 2) +
                        COS(RADIANS(?)) * COS(RADIANS(latitude)) *
                        POWER(SIN(RADIANS(longitude - ?) / 2.0), 2)
                    )))
                    """;

            String beforeSql = "SELECT id, sensor_code, " + haversineExpr + " AS dist_m "
                    + "FROM spatial_sensors_raw "
                    + "WHERE " + haversineExpr + " <= ? "
                    + "ORDER BY dist_m ASC, id ASC LIMIT 20";

            double latDelta = radiusMeters / 111_000.0;
            double lonDelta = radiusMeters / (111_000.0 * Math.max(0.1, Math.cos(Math.toRadians(centerLat))));

            String afterSql = "SELECT id, sensor_code, " + haversineExpr + " AS dist_m "
                    + "FROM spatial_sensors_indexed "
                    + "WHERE longitude BETWEEN ? AND ? "
                    + "  AND latitude BETWEEN ? AND ? "
                    + "  AND " + haversineExpr + " <= ? "
                    + "ORDER BY dist_m ASC, id ASC LIMIT 20";

            Object[] beforeArgs = {centerLat, centerLat, centerLon, centerLat, centerLat, centerLon, radiusMeters};
            Object[] afterArgs = {
                    centerLat, centerLat, centerLon,
                    centerLon - lonDelta, centerLon + lonDelta,
                    centerLat - latDelta, centerLat + latDelta,
                    centerLat, centerLat, centerLon, radiusMeters
            };

            jdbcTemplate.queryForList(beforeSql, beforeArgs);
            jdbcTemplate.queryForList(afterSql, afterArgs);

            QueryResult before = measure("BEFORE (Full-Scan Haversine)", beforeSql, beforeArgs);
            QueryResult after = measure("AFTER (Indexed BBox + Haversine)", afterSql, afterArgs);
            double speedup = after.elapsedMs() > 0 ? Math.round((before.elapsedMs() / after.elapsedMs()) * 10.0) / 10.0 : 1.0;

            return new BenchmarkReport(total, String.format("(%.4f, %.4f) R=%.0fm", centerLon, centerLat, radiusMeters), before, after, speedup);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private QueryResult measure(String label, String sql, Object[] args) {
        List<Map<String, Object>> planRows = jdbcTemplate.queryForList("EXPLAIN " + sql, args);
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> row : planRows) {
            row.values().forEach(v -> sb.append(v).append("\n"));
        }
        List<Map<String, Object>> rows = List.of();
        long start = System.nanoTime();
        int iterations = 5;
        for (int i = 0; i < iterations; i++) {
            rows = jdbcTemplate.queryForList(sql, args);
        }
        double avgMs = Math.round(((System.nanoTime() - start) / 1_000_000.0 / iterations) * 1000.0) / 1000.0;
        List<Long> ids = rows.stream()
                .map(r -> ((Number) (r.get("ID") != null ? r.get("ID") : r.get("id"))).longValue())
                .toList();
        return new QueryResult(label, rows.size(), avgMs, sb.toString().trim(), ids);
    }
}
