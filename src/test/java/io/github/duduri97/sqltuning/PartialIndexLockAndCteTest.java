package io.github.duduri97.sqltuning;

import io.github.duduri97.sqltuning.archive.PartialIndexLockAndCteLabService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class PartialIndexLockAndCteTest {

    @Autowired
    private PartialIndexLockAndCteLabService labService;

    @Test
    void partialUniqueIndexLockEnforcesSingleWinnerReapsStaleLockAndRevokesAtomically() {
        PartialIndexLockAndCteLabService.PartialLockAndCteReport report = labService.runBenchmark(8);

        assertThat(report.contendingNodes()).isEqualTo(8);
        assertThat(report.reapedStaleLocks()).isEqualTo(1);
        assertThat(report.lockWinners()).isEqualTo(1);
        assertThat(report.lockSkipped()).isEqualTo(7);
        assertThat(report.revokedGrants()).isEqualTo(60);
        assertThat(report.auditRowsInserted()).isEqualTo(60);
    }
}
