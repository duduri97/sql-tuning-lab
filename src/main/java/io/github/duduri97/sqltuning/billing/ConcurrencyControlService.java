package io.github.duduri97.sqltuning.billing;

import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class ConcurrencyControlService {

    private final BillingAccountRepository repository;
    private final TransactionTemplate txTemplate;

    public ConcurrencyControlService(
            BillingAccountRepository repository,
            PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.txTemplate = new TransactionTemplate(transactionManager);
    }

    public synchronized BillingAccount createAccount(String accountNo, long initialBalance) {
        return txTemplate.execute(status -> repository.findByAccountNo(accountNo)
                .orElseGet(() -> repository.saveAndFlush(new BillingAccount(accountNo, initialBalance))));
    }

    @Transactional(readOnly = true)
    public long getAccountBalanceOrZero(String accountNo) {
        return repository.findByAccountNo(accountNo)
                .map(BillingAccount::getBalance)
                .orElse(0L);
    }

    /**
     * Pessimistic lock (SELECT ... FOR UPDATE) guarantees strict serialization without retries.
     */
    @Transactional
    public long adjustWithPessimisticLock(String accountNo, long delta) {
        BillingAccount account = repository.findByAccountNoForUpdate(accountNo)
                .orElseThrow(() -> new IllegalArgumentException("Account not found: " + accountNo));
        account.adjustBalance(delta);
        return account.getBalance();
    }

    /**
     * Optimistic lock (@Version) with per-attempt independent transaction via TransactionTemplate.
     */
    public long adjustWithOptimisticRetry(String accountNo, long delta, int maxRetries) {
        int attempt = 0;
        while (true) {
            try {
                Long result = txTemplate.execute(status -> {
                    BillingAccount account = repository.findByAccountNo(accountNo)
                            .orElseThrow(() -> new IllegalArgumentException("Account not found: " + accountNo));
                    account.adjustBalance(delta);
                    repository.flush();
                    return account.getBalance();
                });
                return result == null ? 0L : result;
            } catch (OptimisticLockingFailureException ex) {
                attempt++;
                if (attempt >= maxRetries) {
                    throw ex;
                }
            }
        }
    }
}
