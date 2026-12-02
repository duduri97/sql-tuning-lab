package io.github.duduri97.sqltuning.archive;

import io.github.duduri97.sqltuning.billing.BenchmarkController;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
class HybridCombinerAndAdvisoryLockTest {

    @Autowired
    private BenchmarkController benchmarkController;

    @Autowired
    private DistributedBatchLockService batchLockService;

    @Test
    void combinesHotAndColdRollupsWithoutDoubleCountingOrBoundaryGapsUnderContention() {
        var report = benchmarkController.hybridCombiner(10_000);

        assertThat(report.linearizabilityViolations()).isZero();
        assertThat(report.concurrentFlushCycles()).isGreaterThan(0);
        assertThat(report.concurrentReadsChecked()).isGreaterThan(0);

        // Before final flush: tail events live in Hot while earlier batches live in Cold, sum == exact total
        assertThat(report.preFinalFlushSnapshot().hotUnflushedTotal()).isEqualTo(37L);
        assertThat(report.preFinalFlushSnapshot().exactCombinedTotal()).isEqualTo(10_037L);

        // After final flush: Hot == 0, Cold == 10,037, combined == 10,037 (zero double-count)
        assertThat(report.postFinalFlushSnapshot().hotUnflushedTotal()).isZero();
        assertThat(report.postFinalFlushSnapshot().coldTotal()).isEqualTo(10_037L);
        assertThat(report.postFinalFlushSnapshot().exactCombinedTotal()).isEqualTo(10_037L);
    }

    @Test
    void enforcesSingleWinnerAcrossContendingBatchNodesAndReleasesLockOnRollback() {
        var report = benchmarkController.advisoryLock("DAILY_ROLLUP_2026_12_01", 8);

        assertThat(report.contendingWorkers()).isEqualTo(8);
        assertThat(report.executedWinners()).isEqualTo(1);
        assertThat(report.skippedContenders()).isEqualTo(7);
        assertThat(report.actualSideEffectCount()).isEqualTo(1);

        // Verify rollback releases the transaction lock/claim so a retry succeeds cleanly
        String retryJobKey = "ROLLBACK_RECOVERY_JOB:" + System.nanoTime();
        assertThatThrownBy(() -> batchLockService.tryExecuteOnce(retryJobKey, "node-fail", () -> {
            throw new IllegalStateException("Simulated mid-batch failure");
        })).isInstanceOf(IllegalStateException.class);

        AtomicInteger recoveredRuns = new AtomicInteger();
        var recovered = batchLockService.tryExecuteOnce(retryJobKey, "node-retry", recoveredRuns::incrementAndGet);
        assertThat(recovered.outcome()).isEqualTo("EXECUTED_WINNER");
        assertThat(recoveredRuns.get()).isEqualTo(1);

        // Subsequent late arrival sees ALREADY_COMPLETED and skips idempotently
        var lateArrival = batchLockService.tryExecuteOnce(retryJobKey, "node-late", recoveredRuns::incrementAndGet);
        assertThat(lateArrival.outcome()).isEqualTo("SKIPPED_ALREADY_COMPLETED");
        assertThat(recoveredRuns.get()).isEqualTo(1);
    }

    @Test
    void verifiesMonthlyRangePartitionPruningAndZeroBloatPartitionDetachRetention() {
        var report = benchmarkController.partitioning(600);

        assertThat(report.seededMonths()).isEqualTo(12);
        assertThat(report.totalSeededRows()).isEqualTo(7_200);
        assertThat(report.targetMonthRowCount()).isEqualTo(600);
        assertThat(report.singlePartitionPruned()).isTrue();

        // Bulk DELETE leaves physical table space unreclaimed (>= before), whereas DETACH + DROP reclaims ~25% immediately
        assertThat(report.monolithicBytesAfterDelete()).isGreaterThanOrEqualTo(report.monolithicBytesBeforeDelete());
        assertThat(report.partitionedBytesAfterDrop()).isLessThan(report.partitionedBytesBeforeDrop());
        assertThat(report.partitionedSpaceReclaimedPercent()).isBetween(20.0, 30.0);
    }
}
