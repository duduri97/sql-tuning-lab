package io.github.duduri97.sqltuning.isolation;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class PoolerIsolationSafetyTest {

    @Autowired
    private PoolerIsolationLabService isolationLabService;

    @Autowired
    private MockMvc mockMvc;

    @Test
    void provesUnscopedIsolationLeakageAndVerifiesZeroLeakageWithScopedTransactions() throws Exception {
        PoolerIsolationLabService.IsolationLabReport report =
                isolationLabService.runIsolationPoolSafetyBenchmark(16);

        assertThat(report.borrowerRounds()).isEqualTo(16);
        assertThat(report.unscopedLeakedBorrowers()).isEqualTo(16);
        assertThat(report.scopedLeakedBorrowers()).isZero();
        assertThat(report.rollbackStillRestoresDefault()).isTrue();
        assertThat(report.repeatableSnapshotVerified()).isTrue();
        assertThat(report.readCommittedObservedAfterUpdate()).isEqualTo(1_500L);
        assertThat(report.repeatableReadObservedAfterUpdate()).isEqualTo(1_000L);

        mockMvc.perform(get("/api/v1/benchmark/isolation").param("rounds", "12"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.unscopedLeakedBorrowers").value(12))
                .andExpect(jsonPath("$.scopedLeakedBorrowers").value(0))
                .andExpect(jsonPath("$.rollbackStillRestoresDefault").value(true))
                .andExpect(jsonPath("$.repeatableSnapshotVerified").value(true));
    }
}
