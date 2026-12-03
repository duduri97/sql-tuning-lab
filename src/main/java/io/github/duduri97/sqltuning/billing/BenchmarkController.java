package io.github.duduri97.sqltuning.billing;

import io.github.duduri97.sqltuning.archive.BrinVsBtreeIndexLabService;
import io.github.duduri97.sqltuning.archive.DistributedBatchLockService;
import io.github.duduri97.sqltuning.archive.HotColdHybridCombinerService;
import io.github.duduri97.sqltuning.archive.PartialIndexLockAndCteLabService;
import io.github.duduri97.sqltuning.archive.PartitionPruningLabService;
import io.github.duduri97.sqltuning.isolation.PoolerIsolationLabService;
import io.github.duduri97.sqltuning.spatial.SpatialIndexBenchmarkService;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/benchmark")
public class BenchmarkController {

    private final SqlBenchmarkService benchmarkService;
    private final ConcurrencyControlService concurrencyService;
    private final SpatialIndexBenchmarkService spatialBenchmarkService;
    private final PoolerIsolationLabService isolationLabService;
    private final HotColdHybridCombinerService hybridCombinerService;
    private final DistributedBatchLockService batchLockService;
    private final PartitionPruningLabService partitionPruningService;
    private final BrinVsBtreeIndexLabService brinVsBtreeService;
    private final PartialIndexLockAndCteLabService partialLockCteService;

    public BenchmarkController(
            SqlBenchmarkService benchmarkService,
            ConcurrencyControlService concurrencyService,
            SpatialIndexBenchmarkService spatialBenchmarkService,
            PoolerIsolationLabService isolationLabService,
            HotColdHybridCombinerService hybridCombinerService,
            DistributedBatchLockService batchLockService,
            PartitionPruningLabService partitionPruningService,
            BrinVsBtreeIndexLabService brinVsBtreeService,
            PartialIndexLockAndCteLabService partialLockCteService) {
        this.benchmarkService = benchmarkService;
        this.concurrencyService = concurrencyService;
        this.spatialBenchmarkService = spatialBenchmarkService;
        this.isolationLabService = isolationLabService;
        this.hybridCombinerService = hybridCombinerService;
        this.batchLockService = batchLockService;
        this.partitionPruningService = partitionPruningService;
        this.brinVsBtreeService = brinVsBtreeService;
        this.partialLockCteService = partialLockCteService;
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
        int bounded = Math.max(1_000, Math.min(rows, 200_000));
        benchmarkService.initializeAndSeed(bounded);
        return Map.of("seededRows", bounded, "status", "SEEDED");
    }

    @GetMapping("/run")
    public SqlBenchmarkService.BenchmarkReport run(
            @RequestParam(defaultValue = "ACC-00001") String accountNo,
            @RequestParam(defaultValue = "20") int limit) {
        return benchmarkService.runComparison(accountNo, limit);
    }

    @GetMapping("/pagination")
    public SqlBenchmarkService.BenchmarkReport pagination(
            @RequestParam(defaultValue = "12000") int deepOffset,
            @RequestParam(defaultValue = "20") int limit) {
        return benchmarkService.runKeysetPaginationComparison(deepOffset, limit);
    }

    @GetMapping("/spatial")
    public SqlBenchmarkService.BenchmarkReport spatial(
            @RequestParam(defaultValue = "126.9780") double lon,
            @RequestParam(defaultValue = "37.5665") double lat,
            @RequestParam(defaultValue = "3000") double radiusMeters) {
        return spatialBenchmarkService.runRadiusBenchmark(lon, lat, radiusMeters);
    }

    @GetMapping("/isolation")
    public PoolerIsolationLabService.IsolationLabReport isolation(
            @RequestParam(defaultValue = "16") int rounds) {
        return isolationLabService.runIsolationPoolSafetyBenchmark(rounds);
    }

    @PostMapping("/hybrid-combiner")
    public HotColdHybridCombinerService.HybridContentionBenchmarkReport hybridCombiner(
            @RequestParam(defaultValue = "12000") int events) {
        return hybridCombinerService.runContentionVerification(events);
    }

    @PostMapping("/advisory-lock")
    public DistributedBatchLockService.DistributedLockReport advisoryLock(
            @RequestParam(defaultValue = "DAILY_ROLLUP_BACKFILL") String jobName,
            @RequestParam(defaultValue = "8") int workers) {
        return batchLockService.simulateMultiInstanceContention(jobName, workers);
    }

    @PostMapping("/partitioning")
    public PartitionPruningLabService.PartitionPruningReport partitioning(
            @RequestParam(defaultValue = "1000") int rowsPerMonth) {
        return partitionPruningService.runMonthlyPartitionBenchmark(rowsPerMonth);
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

    @PostMapping("/brin-vs-btree")
    public BrinVsBtreeIndexLabService.BrinVsBtreeReport runBrinVsBtreeBenchmark(
            @RequestParam(defaultValue = "20000") int rows) {
        return brinVsBtreeService.runBenchmark(rows);
    }

    @PostMapping("/partial-lock-cte")
    public PartialIndexLockAndCteLabService.PartialLockAndCteReport runPartialLockAndCteBenchmark(
            @RequestParam(defaultValue = "8") int nodes) {
        return partialLockCteService.runBenchmark(nodes);
    }

    private String mapEquipToAccount(String equipId) {
        int bucket = Math.floorMod(equipId.hashCode(), 500) + 1;
        return String.format("ACC-%05d", bucket);
    }
}
