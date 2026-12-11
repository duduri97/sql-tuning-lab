package io.github.duduri97.sqltuning;

import io.github.duduri97.sqltuning.archive.AdaptiveBisectionArchiverService;
import io.github.duduri97.sqltuning.pool.ConnectionPoolSizingService;
import io.github.duduri97.sqltuning.security.AtomicLockLedgerService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
class AdaptiveBisectionAndPoolSizingTest {

    @Autowired
    private AdaptiveBisectionArchiverService bisectionArchiver;

    @Autowired
    private AtomicLockLedgerService lockLedger;

    @Autowired
    private ConnectionPoolSizingService poolSizing;

    @Test
    void adaptiveBisectionEliminatesBurstTimeoutsAndBackfillsMissingSummaryDimensions() {
        // Simulate a 30-minute (1800s) window with a severe 6,000-row spike in minute 10..11 (600..660s)
        var report = bisectionArchiver.compareFixedVsAdaptive(1800, 600, (start, end) -> {
            int overlapStart = Math.max(start, 600);
            int overlapEnd = Math.min(end, 660);
            int spikeRows = overlapEnd > overlapStart ? (overlapEnd - overlapStart) * 100 : 0; // 100 rows/sec = 6,000/min
            int baselineRows = (end - start) * 2;
            return spikeRows + baselineRows;
        });

        assertThat(report.fixedWindowTimeouts()).isEqualTo(1);
        assertThat(report.adaptiveTimeouts()).isZero();
        assertThat(report.adaptiveCollected()).isEqualTo(report.totalSourceRows());
        assertThat(report.minSplitSecondsReached()).isLessThan(60);

        // Zero-DDL Self-Healing Backfill detects missing DAILY_UNIQUE_USERS dimension
        var backfill = bisectionArchiver.backfillMissingDimensions(
                Map.of("DAILY_TOTAL_REQUESTS", 180_000L),
                List.of("DAILY_TOTAL_REQUESTS", "DAILY_UNIQUE_USERS"),
                Map.of("DAILY_UNIQUE_USERS", 1_420L)
        );
        assertThat(backfill.detectedMissingDimensions()).containsExactly("DAILY_UNIQUE_USERS");
        assertThat(backfill.backfilledSummaryCounts().get("DAILY_UNIQUE_USERS")).isEqualTo(1_420L);
    }

    @Test
    void writableCteLockLedgerEnforcesSingleOpenBlockAndImmutableAuditHistory() {
        lockLedger.seedAccount("svc-op-01");
        for (int i = 0; i < 6; i++) {
            lockLedger.recordFailedLoginAttempt("svc-op-01");
        }
        List<Map<String, Object>> history = lockLedger.ledgerHistory("svc-op-01");
        assertThat(history).hasSize(1);
        assertThat(history.get(0).get("status")).isEqualTo("OPEN");

        assertThatThrownBy(() -> lockLedger.releaseBlock("svc-op-01", "", "ADMIN"))
                .isInstanceOf(IllegalArgumentException.class);

        int closed = lockLedger.releaseBlock("svc-op-01", "Identity verified via ticket #412", "ADMIN_MANUAL");
        assertThat(closed).isEqualTo(1);

        // Immutable history preserved with release reason & method
        List<Map<String, Object>> after = lockLedger.ledgerHistory("svc-op-01");
        assertThat(after).hasSize(1);
        assertThat(after.get(0).get("status")).isEqualTo("RELEASED");
        assertThat(after.get(0).get("release_method")).isEqualTo("ADMIN_MANUAL");
    }

    @Test
    void poolDiagnosisDetectsSaturationAndMigrationContractChecksSqlParity() {
        var diag = poolSizing.diagnose(List.of(
                new ConnectionPoolSizingService.ServicePoolSpec("auth-core", 1, 5, 120.0, 45.0),
                new ConnectionPoolSizingService.ServicePoolSpec("spatial-api", 4, 25, 200.0, 15.0)
        ), 100, 10);

        assertThat(diag.overSubscribed()).isTrue();
        assertThat(diag.saturatedServices()).contains("auth-core");
        assertThat(diag.recommendations()).isNotEmpty();

        var contractOk = poolSizing.verifyZeroDowntimeMigration(
                true,
                "status = 'ACTIVE' AND deleted_at IS NULL",
                "status = 'ACTIVE'   AND   deleted_at IS NULL"
        );
        assertThat(contractOk.sqlContractMatched()).isTrue();
        assertThat(contractOk.stagesExecuted()).contains("precheck", "backup", "migrate", "verify");
        assertThat(poolSizing.routeRead(false, "u1").get("routedTable")).isEqualTo("legacy_users_v1");
    }
}
