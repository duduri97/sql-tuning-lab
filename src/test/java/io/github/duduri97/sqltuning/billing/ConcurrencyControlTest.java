package io.github.duduri97.sqltuning.billing;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class ConcurrencyControlTest {

    @Autowired
    private ConcurrencyControlService concurrencyService;

    @Autowired
    private BillingAccountRepository accountRepository;

    @Test
    void pessimisticLockPreventsLostUpdatesUnderConcurrentLoad() throws Exception {
        String acct = "CONC-PESS-001";
        concurrencyService.createAccount(acct, 0L);

        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                startGate.await();
                concurrencyService.adjustWithPessimisticLock(acct, 1_000L);
                return null;
            }));
        }
        startGate.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        BillingAccount updated = accountRepository.findByAccountNo(acct).orElseThrow();
        assertThat(updated.getBalance()).isEqualTo(16_000L);
    }

    @Test
    void optimisticLockWithRetryPreservesAllUpdates() throws Exception {
        String acct = "CONC-OPT-001";
        concurrencyService.createAccount(acct, 0L);

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                startGate.await();
                concurrencyService.adjustWithOptimisticRetry(acct, 1_000L, 20);
                return null;
            }));
        }
        startGate.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        BillingAccount updated = accountRepository.findByAccountNo(acct).orElseThrow();
        assertThat(updated.getBalance()).isEqualTo(8_000L);
    }
}
