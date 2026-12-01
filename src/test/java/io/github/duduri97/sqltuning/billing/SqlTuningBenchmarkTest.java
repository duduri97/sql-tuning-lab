package io.github.duduri97.sqltuning.billing;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class SqlTuningBenchmarkTest {

    @Autowired
    private SqlBenchmarkService benchmarkService;

    @Autowired
    private BenchmarkController benchmarkController;

    @Test
    void compositeIndexAndSargableQueryOutperformsFullScan() {
        benchmarkService.initializeAndSeed(50_000);

        SqlBenchmarkService.BenchmarkReport report = benchmarkService.runComparison("ACC-00001", 20);

        assertThat(report.before().rowCount()).isEqualTo(20);
        assertThat(report.after().rowCount()).isEqualTo(20);
        assertThat(report.after().sampleIds()).isEqualTo(report.before().sampleIds());
        assertThat(report.before().executionPlan().toLowerCase()).containsAnyOf("tablescan", "seq scan");
        assertThat(report.after().executionPlan().toUpperCase()).contains("IDX_TUNED_ACCT_STATUS_SENT");

        var history = benchmarkController.equipHistory("EQ-01-0001");
        assertThat(history.get("usesCompositeIndex")).isEqualTo(true);

        var ack1 = benchmarkController.acknowledgeAlarm("EQ-01-0001", "PESSIMISTIC");
        var ack2 = benchmarkController.acknowledgeAlarm("EQ-01-0001", "OPTIMISTIC");
        assertThat(ack1.get("ackCount")).isEqualTo(1L);
        assertThat(ack2.get("ackCount")).isEqualTo(2L);

        // Verify Deep OFFSET vs Keyset Cursor returns identical page IDs using composite cursor index
        var pageReport = benchmarkController.pagination(15_000, 20);
        assertThat(pageReport.before().rowCount()).isEqualTo(20);
        assertThat(pageReport.after().sampleIds()).isEqualTo(pageReport.before().sampleIds());
        assertThat(pageReport.after().executionPlan().toUpperCase()).contains("IDX_TUNED_STATUS_SENT_CURSOR");

        // Verify Spatial Full-Scan Haversine vs Indexed BBox + Haversine returns identical nearest sensors
        var spatialReport = benchmarkController.spatial(126.9780, 37.5665, 5000);
        assertThat(spatialReport.after().sampleIds()).isEqualTo(spatialReport.before().sampleIds());
        assertThat(spatialReport.before().executionPlan().toLowerCase()).containsAnyOf("tablescan", "seq scan");
        assertThat(spatialReport.after().executionPlan().toUpperCase()).contains("IDX_SPATIAL_LON_LAT");
    }
}
