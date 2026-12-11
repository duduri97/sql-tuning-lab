package io.github.duduri97.sqltuning;

import io.github.duduri97.sqltuning.staging.StagingQualityGateService;
import io.github.duduri97.sqltuning.staging.StagingQualityGateService.StagingFeatureRow;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class StagingQualityGateTest {

    @Autowired
    private StagingQualityGateService gateService;

    @BeforeEach
    void setUp() {
        gateService.resetTables();
    }

    @Test
    void dryRunTrialEvaluatesDefectsWithoutTouchingProductionAndBlocksUnsafeBatch() {
        // 1. Promote a clean v1 batch into production first
        gateService.stageBatch("batch-v1", List.of(
                new StagingFeatureRow("F-001", "Seoul City Hall", 126.9780, 37.5665, "ok"),
                new StagingFeatureRow("F-002", "Pangyo Station", 127.1112, 37.3948, "ok")
        ));
        var p1 = gateService.promoteStagingToService("batch-v1", 90);
        assertThat(p1.decision()).isEqualTo("PROMOTED");
        assertThat(p1.promotedRows()).isEqualTo(2);
        assertThat(gateService.currentServiceRows()).hasSize(2);

        // 2. Stage a defective v2 batch (out-of-range coord + duplicate key + formula injection)
        gateService.stageBatch("batch-v2-bad", List.of(
                new StagingFeatureRow("F-001", "Seoul City Hall", 126.9780, 37.5665, "ok"),
                new StagingFeatureRow("F-001", "Duplicate Key", 127.0276, 37.4979, "=CMD|' /C calc'!A0"),
                new StagingFeatureRow("F-003", "Swapped LatLon", 37.5665, 126.9780, "bad")
        ));

        // Dry-run rule trial must detect violations with zero production mutation
        var trial = gateService.trialQualityRules("batch-v2-bad", 90);
        assertThat(trial.passedGate()).isFalse();
        assertThat(trial.duplicateKeyRows()).isEqualTo(1);
        assertThat(trial.outOfRangeRows()).isEqualTo(1);
        assertThat(trial.formulaRiskRows()).isEqualTo(1);
        assertThat(trial.qualityScore()).isLessThan(90);

        // Promotion attempt must fail closed and leave production v1 untouched
        var blocked = gateService.promoteStagingToService("batch-v2-bad", 90);
        assertThat(blocked.decision()).isEqualTo("BLOCKED_BY_QUALITY_GATE");
        assertThat(blocked.promotedRows()).isEqualTo(0);
        assertThat(gateService.currentServiceRows())
                .hasSize(2)
                .allSatisfy(row -> assertThat(row.get("active_batch_id")).isEqualTo("batch-v1"));
    }

    @Test
    void atomicSwapPromotesCleanV2AndRollsBackCleanlyToV1Snapshot() {
        gateService.stageBatch("batch-v1", List.of(
                new StagingFeatureRow("F-001", "Seoul City Hall", 126.9780, 37.5665, "v1")
        ));
        gateService.promoteStagingToService("batch-v1", 90);

        gateService.stageBatch("batch-v2", List.of(
                new StagingFeatureRow("F-001", "Seoul City Hall", 126.9780, 37.5665, "v2"),
                new StagingFeatureRow("F-002", "Busan City Hall", 129.0756, 35.1796, "v2"),
                new StagingFeatureRow("F-003", "Daejeon City Hall", 127.3845, 36.3504, "v2")
        ));
        var p2 = gateService.promoteStagingToService("batch-v2", 90);
        assertThat(p2.decision()).isEqualTo("PROMOTED");
        assertThat(p2.promotedRows()).isEqualTo(3);
        assertThat(p2.previousSnapshotId()).isEqualTo("snap-before-batch-v2");
        assertThat(gateService.currentServiceRows()).hasSize(3);

        // Rollback to pre-v2 snapshot must restore exact v1 state
        int restored = gateService.rollbackToSnapshot(p2.previousSnapshotId());
        assertThat(restored).isEqualTo(1);
        assertThat(gateService.currentServiceRows()).hasSize(1);
        assertThat(gateService.currentServiceRows().get(0).get("feature_code")).isEqualTo("F-001");
        assertThat(gateService.auditHistory()).extracting(m -> m.get("decision"))
                .containsExactly("PROMOTED", "PROMOTED", "ROLLED_BACK");
    }
}
