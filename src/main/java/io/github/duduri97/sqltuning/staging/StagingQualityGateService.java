package io.github.duduri97.sqltuning.staging;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Clean-room Enterprise Spatial Data Staging Quality Gate (TMP -> SERVICE atomic load).
 *
 * Pattern:
 * 1. Load incoming candidate rows into a staging table (stg_spatial_load_tmp).
 * 2. Run a side-effect-free Dry-Run Quality Rule Trial (completeness, uniqueness,
 *    Korean WGS84 coordinate bounds, and CWE-1236 formula injection checks).
 * 3. Fail-Closed Gate: if score < minScoreThreshold (e.g. 90) or batch is empty,
 *    block promotion, leave production untouched, and log BLOCKED_BY_QUALITY_GATE.
 * 4. Atomic Promotion: snapshot current production rows, swap TMP -> SERVICE in one
 *    transaction, and support one-call rollback to a prior batch snapshot.
 */
@Service
public class StagingQualityGateService {

    private static final Pattern FORMULA_PREFIX = Pattern.compile("^[=+\\-@\\t\\r].*");
    private static final Pattern NUMERIC_VALUE = Pattern.compile("^-?\\d+(\\.\\d+)?$");

    private final JdbcTemplate jdbc;

    public StagingQualityGateService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        initSchema();
    }

    public record StagingFeatureRow(
            String featureCode,
            String name,
            double lon,
            double lat,
            String payloadNote
    ) {}

    public record QualityTrialReport(
            String batchId,
            int totalRows,
            int validRows,
            int missingFieldRows,
            int duplicateKeyRows,
            int outOfRangeRows,
            int formulaRiskRows,
            int qualityScore,
            int minScoreThreshold,
            boolean passedGate,
            List<String> violations
    ) {}

    public record PromotionResult(
            String batchId,
            String decision,
            int qualityScore,
            int promotedRows,
            String previousSnapshotId,
            List<String> violations
    ) {}

    private void initSchema() {
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS stg_spatial_load_tmp (
                    id BIGSERIAL PRIMARY KEY,
                    batch_id VARCHAR(64) NOT NULL,
                    feature_code VARCHAR(64),
                    name VARCHAR(120),
                    lon DOUBLE PRECISION NOT NULL,
                    lat DOUBLE PRECISION NOT NULL,
                    payload_note VARCHAR(255)
                )
                """);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS srv_spatial_catalog (
                    feature_code VARCHAR(64) PRIMARY KEY,
                    name VARCHAR(120) NOT NULL,
                    lon DOUBLE PRECISION NOT NULL,
                    lat DOUBLE PRECISION NOT NULL,
                    payload_note VARCHAR(255),
                    active_batch_id VARCHAR(64) NOT NULL,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS srv_spatial_snapshot (
                    snapshot_id VARCHAR(64) NOT NULL,
                    feature_code VARCHAR(64) NOT NULL,
                    name VARCHAR(120) NOT NULL,
                    lon DOUBLE PRECISION NOT NULL,
                    lat DOUBLE PRECISION NOT NULL,
                    payload_note VARCHAR(255),
                    PRIMARY KEY (snapshot_id, feature_code)
                )
                """);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS staging_gate_audit (
                    id BIGSERIAL PRIMARY KEY,
                    batch_id VARCHAR(64) NOT NULL,
                    decision VARCHAR(32) NOT NULL,
                    quality_score INT NOT NULL,
                    total_rows INT NOT NULL,
                    invalid_rows INT NOT NULL,
                    reason VARCHAR(255),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """);
    }

    @Transactional
    public void resetTables() {
        jdbc.update("DELETE FROM stg_spatial_load_tmp");
        jdbc.update("DELETE FROM srv_spatial_catalog");
        jdbc.update("DELETE FROM srv_spatial_snapshot");
        jdbc.update("DELETE FROM staging_gate_audit");
    }

    @Transactional
    public int stageBatch(String batchId, List<StagingFeatureRow> rows) {
        jdbc.update("DELETE FROM stg_spatial_load_tmp WHERE batch_id = ?", batchId);
        for (StagingFeatureRow row : rows) {
            jdbc.update("""
                    INSERT INTO stg_spatial_load_tmp (batch_id, feature_code, name, lon, lat, payload_note)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """, batchId, row.featureCode(), row.name(), row.lon(), row.lat(), row.payloadNote());
        }
        return rows.size();
    }

    /**
     * Dry-run rule trial: evaluates staging batch quality without mutating production tables.
     */
    public QualityTrialReport trialQualityRules(String batchId, int minScoreThreshold) {
        List<Map<String, Object>> rows = jdbc.queryForList("""
                SELECT feature_code, name, lon, lat, payload_note
                FROM stg_spatial_load_tmp
                WHERE batch_id = ?
                ORDER BY id ASC
                """, batchId);

        int total = rows.size();
        if (total == 0) {
            return new QualityTrialReport(batchId, 0, 0, 0, 0, 0, 0, 0, minScoreThreshold, false,
                    List.of("EMPTY_STAGING_BATCH"));
        }

        Set<String> seenKeys = new HashSet<>();
        int missing = 0;
        int duplicates = 0;
        int outOfRange = 0;
        int formulaRisks = 0;
        int valid = 0;
        List<String> violations = new ArrayList<>();

        for (int i = 0; i < total; i++) {
            Map<String, Object> r = rows.get(i);
            String code = r.get("feature_code") == null ? "" : r.get("feature_code").toString().trim();
            String name = r.get("name") == null ? "" : r.get("name").toString().trim();
            String note = r.get("payload_note") == null ? "" : r.get("payload_note").toString().trim();
            double lon = ((Number) r.get("lon")).doubleValue();
            double lat = ((Number) r.get("lat")).doubleValue();

            boolean rowInvalid = false;
            if (code.isEmpty() || name.isEmpty()) {
                missing++;
                rowInvalid = true;
                violations.add("Row#" + (i + 1) + ": missing feature_code or name");
            } else if (!seenKeys.add(code)) {
                duplicates++;
                rowInvalid = true;
                violations.add("Row#" + (i + 1) + ": duplicate feature_code=" + code);
            }

            if (lon < 123.0 || lon > 133.0 || lat < 32.0 || lat > 40.0) {
                outOfRange++;
                rowInvalid = true;
                violations.add("Row#" + (i + 1) + ": out of Korea WGS84 bounds (" + lon + "," + lat + ")");
            }

            if (isFormulaRisk(name) || isFormulaRisk(note)) {
                formulaRisks++;
                rowInvalid = true;
                violations.add("Row#" + (i + 1) + ": CWE-1236 formula injection pattern detected");
            }

            if (!rowInvalid) {
                valid++;
            }
        }

        double completenessPct = ((double) (total - missing) / total) * 100.0;
        double uniquenessPct = ((double) (total - duplicates) / total) * 100.0;
        double spatialPct = ((double) (total - outOfRange) / total) * 100.0;
        int securityPenalty = Math.min(25, formulaRisks * 15);
        int score = (int) Math.max(0, Math.round(completenessPct * 0.30 + uniquenessPct * 0.25 + spatialPct * 0.45 - securityPenalty));
        boolean passed = score >= minScoreThreshold && duplicates == 0 && formulaRisks == 0;

        return new QualityTrialReport(batchId, total, valid, missing, duplicates, outOfRange, formulaRisks,
                score, minScoreThreshold, passed, violations);
    }

    private boolean isFormulaRisk(String value) {
        if (value == null || value.isEmpty()) return false;
        return FORMULA_PREFIX.matcher(value).matches() && !NUMERIC_VALUE.matcher(value).matches();
    }

    /**
     * Fail-Closed Quality Gate + Atomic TMP -> SERVICE Promotion with automatic pre-swap snapshot.
     */
    @Transactional
    public PromotionResult promoteStagingToService(String batchId, int minScoreThreshold) {
        QualityTrialReport trial = trialQualityRules(batchId, minScoreThreshold);
        int invalidRows = trial.totalRows() - trial.validRows();

        if (!trial.passedGate()) {
            jdbc.update("""
                    INSERT INTO staging_gate_audit (batch_id, decision, quality_score, total_rows, invalid_rows, reason)
                    VALUES (?, 'BLOCKED_BY_QUALITY_GATE', ?, ?, ?, ?)
                    """, batchId, trial.qualityScore(), trial.totalRows(), invalidRows,
                    String.join("; ", trial.violations().stream().limit(3).toList()));
            return new PromotionResult(batchId, "BLOCKED_BY_QUALITY_GATE", trial.qualityScore(), 0, null, trial.violations());
        }

        // Snapshot current production catalog before atomic swap
        String snapshotId = "snap-before-" + batchId;
        jdbc.update("DELETE FROM srv_spatial_snapshot WHERE snapshot_id = ?", snapshotId);
        jdbc.update("""
                INSERT INTO srv_spatial_snapshot (snapshot_id, feature_code, name, lon, lat, payload_note)
                SELECT ?, feature_code, name, lon, lat, payload_note FROM srv_spatial_catalog
                """, snapshotId);

        // Atomic TMP -> SERVICE swap within the same transaction
        jdbc.update("DELETE FROM srv_spatial_catalog");
        int promoted = jdbc.update("""
                INSERT INTO srv_spatial_catalog (feature_code, name, lon, lat, payload_note, active_batch_id)
                SELECT feature_code, name, lon, lat, payload_note, batch_id
                FROM stg_spatial_load_tmp
                WHERE batch_id = ?
                """, batchId);

        jdbc.update("""
                INSERT INTO staging_gate_audit (batch_id, decision, quality_score, total_rows, invalid_rows, reason)
                VALUES (?, 'PROMOTED', ?, ?, ?, 'Atomic TMP->SERVICE swap succeeded')
                """, batchId, trial.qualityScore(), trial.totalRows(), invalidRows);

        return new PromotionResult(batchId, "PROMOTED", trial.qualityScore(), promoted, snapshotId, List.of());
    }

    /**
     * Atomically restores production catalog to a previously captured snapshot.
     */
    @Transactional
    public int rollbackToSnapshot(String snapshotId) {
        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM srv_spatial_snapshot WHERE snapshot_id = ?", Integer.class, snapshotId);
        if (count == null || count == 0) {
            throw new IllegalArgumentException("Snapshot not found or empty: " + snapshotId);
        }
        jdbc.update("DELETE FROM srv_spatial_catalog");
        int restored = jdbc.update("""
                INSERT INTO srv_spatial_catalog (feature_code, name, lon, lat, payload_note, active_batch_id)
                SELECT feature_code, name, lon, lat, payload_note, ?
                FROM srv_spatial_snapshot
                WHERE snapshot_id = ?
                """, snapshotId, snapshotId);
        jdbc.update("""
                INSERT INTO staging_gate_audit (batch_id, decision, quality_score, total_rows, invalid_rows, reason)
                VALUES (?, 'ROLLED_BACK', 100, ?, 0, 'Restored production catalog from snapshot')
                """, snapshotId, restored);
        return restored;
    }

    public List<Map<String, Object>> currentServiceRows() {
        return jdbc.queryForList("SELECT feature_code, name, lon, lat, active_batch_id FROM srv_spatial_catalog ORDER BY feature_code");
    }

    public List<Map<String, Object>> auditHistory() {
        return jdbc.queryForList("SELECT batch_id, decision, quality_score, total_rows, invalid_rows, reason FROM staging_gate_audit ORDER BY id ASC");
    }
}
