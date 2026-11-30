package io.github.duduri97.sqltuning.archive;

import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.concurrent.locks.ReentrantLock;

@RestController
@RequestMapping("/api/v1/log-archive")
public class LogArchiveController {

    private final LogArchivePruningService pruningService;
    // Serialize concurrent archive simulations outside the @Transactional proxy boundary
    private final ReentrantLock simulationLock = new ReentrantLock();

    public LogArchiveController(LogArchivePruningService pruningService) {
        this.pruningService = pruningService;
    }

    @PostMapping("/simulate")
    public LogArchivePruningService.PruningReport simulate(
            @RequestParam(defaultValue = "20000") int rows) {
        int bounded = Math.max(100, Math.min(rows, 100_000));
        simulationLock.lock();
        try {
            return pruningService.simulateDailyArchiveAndPrune(LocalDate.now().minusDays(1), bounded);
        } finally {
            simulationLock.unlock();
        }
    }
}
