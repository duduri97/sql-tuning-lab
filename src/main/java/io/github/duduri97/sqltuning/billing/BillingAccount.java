package io.github.duduri97.sqltuning.billing;

import jakarta.persistence.*;

@Entity
@Table(name = "billing_accounts", indexes = {
        @Index(name = "idx_billing_account_no", columnList = "accountNo", unique = true)
})
public class BillingAccount {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 32)
    private String accountNo;

    @Column(nullable = false)
    private long balance;

    @Version
    private Long version;

    protected BillingAccount() {
    }

    public BillingAccount(String accountNo, long balance) {
        this.accountNo = accountNo;
        this.balance = balance;
    }

    public void adjustBalance(long delta) {
        this.balance += delta;
    }

    public Long getId() { return id; }
    public String getAccountNo() { return accountNo; }
    public long getBalance() { return balance; }
    public Long getVersion() { return version; }
}
