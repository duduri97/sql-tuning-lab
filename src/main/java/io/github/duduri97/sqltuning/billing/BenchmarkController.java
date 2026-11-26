package io.github.duduri97.sqltuning.billing;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/benchmark")
public class BenchmarkController {

    private final SqlBenchmarkService benchmarkService;

    public BenchmarkController(SqlBenchmarkService benchmarkService) {
        this.benchmarkService = benchmarkService;
    }

    @PostMapping("/seed")
    public String seed(@RequestParam(defaultValue = "50000") int rows) {
        benchmarkService.initializeAndSeed(rows);
        return "Seeded " + rows + " synthetic rows into raw and tuned tables.";
    }

    @GetMapping("/run")
    public SqlBenchmarkService.BenchmarkReport run(
            @RequestParam(defaultValue = "ACC-00001") String accountNo,
            @RequestParam(defaultValue = "20") int limit) {
        return benchmarkService.runComparison(accountNo, limit);
    }
}
