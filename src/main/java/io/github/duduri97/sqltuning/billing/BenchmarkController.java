package io.github.duduri97.sqltuning.billing;

import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/benchmark")
public class BenchmarkController {

    private final SqlBenchmarkService benchmarkService;
    private final ConcurrencyControlService concurrencyService;

    public BenchmarkController(
            SqlBenchmarkService benchmarkService,
            ConcurrencyControlService concurrencyService) {
        this.benchmarkService = benchmarkService;
        this.concurrencyService = concurrencyService;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of(
                "service", "sql-tuning-lab",
                "status", "UP",
                "seededRows", benchmarkService.countTunedRows()
        );
    }

    @PostMapping("/seed")
    public Map<String, Object> seed(@RequestParam(defaultValue = "50000") int rows) {
        benchmarkService.initializeAndSeed(rows);
        return Map.of("seededRows", rows, "status", "SEEDED");
    }

    @GetMapping("/run")
    public SqlBenchmarkService.BenchmarkReport run(
            @RequestParam(defaultValue = "ACC-00001") String accountNo,
            @RequestParam(defaultValue = "20") int limit) {
        return benchmarkService.runComparison(accountNo, limit);
    }

    /**
     * Cross-service endpoint consumed by realtime-3d-twin when inspecting an equipment node.
     * Deterministically maps equipId -> synthetic account_no and compares Full Scan vs Composite Index query.
     */
    @GetMapping("/equip-history")
    public Map<String, Object> equipHistory(@RequestParam String equipId) {
        String accountNo = mapEquipToAccount(equipId);
        SqlBenchmarkService.BenchmarkReport report = benchmarkService.runComparison(accountNo, 10);
        long ackCount = concurrencyService.getAccountBalanceOrZero(accountNo);

        Map<String, Object> res = new LinkedHashMap<>();
        res.put("equipId", equipId);
        res.put("mappedAccountNo", accountNo);
        res.put("totalSeededRows", report.totalSeededRows());
        res.put("beforeMs", report.before().elapsedMs());
        res.put("afterMs", report.after().elapsedMs());
        res.put("speedupFactor", report.speedupFactor());
        res.put("usesCompositeIndex", report.after().executionPlan().toUpperCase().contains("IDX_TUNED_ACCT_STATUS_SENT"));
        res.put("ackCount", ackCount);
        res.put("recentRecordIds", report.after().sampleIds());
        return res;
    }

    /**
     * Cross-service endpoint consumed by realtime-3d-twin to acknowledge equipment alarms safely under concurrency.
     */
    @PostMapping("/ack")
    public Map<String, Object> acknowledgeAlarm(
            @RequestParam String equipId,
            @RequestParam(defaultValue = "PESSIMISTIC") String mode) {
        String accountNo = mapEquipToAccount(equipId);
        concurrencyService.createAccount(accountNo, 0L);

        long updatedAckCount = "OPTIMISTIC".equalsIgnoreCase(mode)
                ? concurrencyService.adjustWithOptimisticRetry(accountNo, 1L, 20)
                : concurrencyService.adjustWithPessimisticLock(accountNo, 1L);

        return Map.of(
                "equipId", equipId,
                "mappedAccountNo", accountNo,
                "lockMode", mode.toUpperCase(),
                "ackCount", updatedAckCount
        );
    }

    private String mapEquipToAccount(String equipId) {
        int bucket = (Math.abs(equipId.hashCode()) % 500) + 1;
        return String.format("ACC-%05d", bucket);
    }
}
