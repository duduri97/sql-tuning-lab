package io.github.duduri97.sqltuning.archive;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class LogArchivePruningTest {

    @Autowired
    private LogArchivePruningService pruningService;

    @Test
    void singleTxRollupPreserves100PercentMetricsWhilePruning75PercentDetailNoise() {
        LocalDate targetDate = LocalDate.of(2026, 11, 29);
        var report = pruningService.simulateDailyArchiveAndPrune(targetDate, 10_000);

        // 1. 100% of raw events are preserved in daily rollup summary
        assertThat(report.rawInsertedRows()).isEqualTo(10_000);
        assertThat(report.rolledUpTotalCount()).isEqualTo(10_000L);

        // 2. Routine GET noise (~75%) is pruned, leaving only 25% high-forensic detail rows
        assertThat(report.prunedNoiseRows()).isEqualTo(7_500);
        assertThat(report.retainedForensicRows()).isEqualTo(2_500);
        assertThat(report.detailReductionPercent()).isEqualTo(75.0);

        // 3. Re-running for the same date is 100% idempotent
        var rerun = pruningService.simulateDailyArchiveAndPrune(targetDate, 10_000);
        assertThat(rerun.rolledUpTotalCount()).isEqualTo(10_000L);
        assertThat(rerun.retainedForensicRows()).isEqualTo(2_500);
    }
}
