package io.github.duduri97.sqltuning.security;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.sql.Connection;
import java.util.List;
import java.util.Map;

/**
 * Atomic Brute-Force Lock & Immutable Block Ledger using a single PostgreSQL Writable CTE
 * (with portable H2 fallback for zero-config unit tests).
 *
 * Enforces:
 * - Single open block row per (account_id, block_type) via Partial Unique Index
 * - Preserves full immutable history on release (release_reason + release_method required)
 */
@Service
public class AtomicLockLedgerService {

    public static final int LOCK_THRESHOLD = 5;

    private final JdbcTemplate jdbc;
    private final boolean postgres;

    public AtomicLockLedgerService(JdbcTemplate jdbc, DataSource dataSource) {
        this.jdbc = jdbc;
        boolean pg = false;
        try (Connection c = dataSource.getConnection()) {
            pg = c.getMetaData().getDatabaseProductName().toLowerCase().contains("postgresql");
        } catch (Exception ignored) {
            pg = false;
        }
        this.postgres = pg;
        initSchema();
    }

    private void initSchema() {
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS sec_account_state (
                    account_id VARCHAR(64) PRIMARY KEY,
                    failed_attempts INT NOT NULL DEFAULT 0,
                    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE'
                )
                """);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS sec_block_ledger (
                    id BIGSERIAL PRIMARY KEY,
                    account_id VARCHAR(64) NOT NULL,
                    block_type VARCHAR(32) NOT NULL,
                    status VARCHAR(16) NOT NULL,
                    release_reason VARCHAR(200),
                    release_method VARCHAR(32),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """);
        if (postgres) {
            jdbc.execute("""
                    CREATE UNIQUE INDEX IF NOT EXISTS uq_open_block_ledger
                    ON sec_block_ledger (account_id, block_type)
                    WHERE status = 'OPEN'
                    """);
        }
    }

    @Transactional
    public void seedAccount(String accountId) {
        jdbc.update("DELETE FROM sec_block_ledger WHERE account_id = ?", accountId);
        jdbc.update("DELETE FROM sec_account_state WHERE account_id = ?", accountId);
        jdbc.update("INSERT INTO sec_account_state (account_id, failed_attempts, status) VALUES (?, 0, 'ACTIVE')", accountId);
    }

    @Transactional
    public Map<String, Object> recordFailedLoginAttempt(String accountId) {
        if (postgres) {
            // Single atomic PostgreSQL Writable CTE: increment failures -> transition to LOCKED -> open immutable ledger row
            jdbc.update("""
                    WITH bumped AS (
                        UPDATE sec_account_state
                        SET failed_attempts = failed_attempts + 1,
                            status = CASE WHEN failed_attempts + 1 >= ? THEN 'LOCKED' ELSE status END
                        WHERE account_id = ?
                        RETURNING account_id, failed_attempts, status
                    )
                    INSERT INTO sec_block_ledger (account_id, block_type, status)
                    SELECT account_id, 'BRUTE_FORCE', 'OPEN'
                    FROM bumped
                    WHERE status = 'LOCKED'
                    ON CONFLICT (account_id, block_type) WHERE status = 'OPEN' DO NOTHING
                    """, LOCK_THRESHOLD, accountId);
        } else {
            jdbc.update("""
                    UPDATE sec_account_state
                    SET failed_attempts = failed_attempts + 1,
                        status = CASE WHEN failed_attempts + 1 >= ? THEN 'LOCKED' ELSE status END
                    WHERE account_id = ?
                    """, LOCK_THRESHOLD, accountId);
            String st = jdbc.queryForObject("SELECT status FROM sec_account_state WHERE account_id = ?", String.class, accountId);
            Integer openCnt = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM sec_block_ledger WHERE account_id = ? AND block_type = 'BRUTE_FORCE' AND status = 'OPEN'",
                    Integer.class, accountId);
            if ("LOCKED".equals(st) && (openCnt == null || openCnt == 0)) {
                jdbc.update("INSERT INTO sec_block_ledger (account_id, block_type, status) VALUES (?, 'BRUTE_FORCE', 'OPEN')", accountId);
            }
        }
        return jdbc.queryForMap("SELECT account_id, failed_attempts, status FROM sec_account_state WHERE account_id = ?", accountId);
    }

    @Transactional
    public int releaseBlock(String accountId, String releaseReason, String releaseMethod) {
        if (releaseReason == null || releaseReason.isBlank() || releaseMethod == null || releaseMethod.isBlank()) {
            throw new IllegalArgumentException("releaseReason and releaseMethod are mandatory for immutable ledger audit");
        }
        int closed = jdbc.update("""
                UPDATE sec_block_ledger
                SET status = 'RELEASED', release_reason = ?, release_method = ?
                WHERE account_id = ? AND block_type = 'BRUTE_FORCE' AND status = 'OPEN'
                """, releaseReason.trim(), releaseMethod.trim(), accountId);
        jdbc.update("UPDATE sec_account_state SET status = 'ACTIVE', failed_attempts = 0 WHERE account_id = ?", accountId);
        return closed;
    }

    public List<Map<String, Object>> ledgerHistory(String accountId) {
        return jdbc.queryForList(
                "SELECT account_id, block_type, status, release_reason, release_method FROM sec_block_ledger WHERE account_id = ? ORDER BY id ASC",
                accountId);
    }
}
