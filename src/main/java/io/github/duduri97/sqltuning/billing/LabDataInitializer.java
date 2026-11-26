package io.github.duduri97.sqltuning.billing;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
public class LabDataInitializer implements CommandLineRunner {

    private final SqlBenchmarkService benchmarkService;
    private final int initialRows;

    public LabDataInitializer(
            SqlBenchmarkService benchmarkService,
            @Value("${sqltuning.auto-seed-rows:30000}") int initialRows) {
        this.benchmarkService = benchmarkService;
        this.initialRows = initialRows;
    }

    @Override
    public void run(String... args) {
        if (initialRows > 0) {
            benchmarkService.initializeAndSeed(initialRows);
        }
    }
}
