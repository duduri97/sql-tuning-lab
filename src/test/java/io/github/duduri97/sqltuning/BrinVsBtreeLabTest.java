package io.github.duduri97.sqltuning;

import io.github.duduri97.sqltuning.archive.BrinVsBtreeIndexLabService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class BrinVsBtreeLabTest {

    @Autowired
    private BrinVsBtreeIndexLabService brinVsBtreeService;

    @Test
    void brinShrinksTimeSeriesIndexFootprintOverNinetyPercentWithExactRowMatch() {
        BrinVsBtreeIndexLabService.BrinVsBtreeReport report = brinVsBtreeService.runBenchmark(12_000);

        assertThat(report.seededRows()).isEqualTo(12_000);
        assertThat(report.matchedWindowRows()).isGreaterThan(0);
        assertThat(report.brinIndexBytes()).isLessThan(report.btreeIndexBytes());
        assertThat(report.indexSizeReductionPercent()).isGreaterThan(90.0);
        assertThat(report.brinPlanSummary()).isNotBlank();
    }
}
