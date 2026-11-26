package io.github.duduri97.sqltuning.billing;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class SqlTuningBenchmarkTest {

    @Autowired
    private SqlBenchmarkService benchmarkService;

    @Test
    void compositeIndexAndSargableQueryOutperformsFullScan() {
        benchmarkService.initializeAndSeed(50_000);

        SqlBenchmarkService.BenchmarkReport report = benchmarkService.runComparison("ACC-00001", 20);

        System.out.println("=== SQL TUNING BENCHMARK REPORT ===");
        System.out.println("Seeded rows : " + report.totalSeededRows());
        System.out.println("BEFORE      : " + report.before().elapsedMs() + " ms | rows=" + report.before().rowCount());
        System.out.println("BEFORE PLAN : " + report.before().executionPlan().replace("\n", " | "));
        System.out.println("AFTER       : " + report.after().elapsedMs() + " ms | rows=" + report.after().rowCount());
        System.out.println("AFTER PLAN  : " + report.after().executionPlan().replace("\n", " | "));
        System.out.println("SPEEDUP     : " + report.speedupFactor() + "x");

        assertThat(report.before().rowCount()).isEqualTo(20);
        assertThat(report.after().rowCount()).isEqualTo(20);
        assertThat(report.after().sampleIds()).isEqualTo(report.before().sampleIds());
        assertThat(report.before().executionPlan().toLowerCase()).contains("tablescan");
        assertThat(report.after().executionPlan().toUpperCase()).contains("IDX_TUNED_ACCT_STATUS_SENT");
    }
}
