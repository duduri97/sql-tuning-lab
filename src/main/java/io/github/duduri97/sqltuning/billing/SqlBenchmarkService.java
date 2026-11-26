package io.github.duduri97.sqltuning.billing;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Reproducible SQL tuning lab comparing:
 *  - BEFORE: Full table scan + non-sargable predicate + deep OFFSET pagination
 *  - AFTER : Composite index (account_no, status, sent_at DESC, id DESC) + sargable range + keyset cursor pagination
 */
@Service
public class SqlBenchmarkService {

    private final JdbcTemplate jdbcTemplate;

    public SqlBenchmarkService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public record QueryResult(
            String label,
            int rowCount,
            double elapsedMs,
            String executionPlan,
            List<Long> sampleIds
    ) {}

    public record BenchmarkReport(
            int totalSeededRows,
            String targetAccount,
            QueryResult before,
            QueryResult after,
            double speedupFactor
    ) {}

    public void initializeAndSeed(int totalRows) {
        jdbcTemplate.execute("DROP TABLE IF EXISTS billing_notices_raw");
        jdbcTemplate.execute("DROP TABLE IF EXISTS billing_notices_tuned");

        String createSql = """
                CREATE TABLE %s (
                    id BIGINT PRIMARY KEY,
                    account_no VARCHAR(20) NOT NULL,
                    billing_month CHAR(6) NOT NULL,
                    status VARCHAR(16) NOT NULL,
                    channel VARCHAR(16) NOT NULL,
                    amount INT NOT NULL,
                    sent_at TIMESTAMP NOT NULL
                )
                """;
        jdbcTemplate.execute(String.format(createSql, "billing_notices_raw"));
        jdbcTemplate.execute(String.format(createSql, "billing_notices_tuned"));

        // Composite covering/filtering index for tuned table
        jdbcTemplate.execute("""
                CREATE INDEX idx_tuned_acct_status_sent
                ON billing_notices_tuned (account_no, status, sent_at DESC, id DESC)
                """);

        String[] statuses = {"SENT", "SENT", "SENT", "FAILED", "RETRY"};
        String[] channels = {"EMAIL", "KAKAO", "SMS"};
        LocalDateTime baseTime = LocalDateTime.of(2025, 1, 1, 0, 0);

        String insertRaw = "INSERT INTO billing_notices_raw (id, account_no, billing_month, status, channel, amount, sent_at) VALUES (?, ?, ?, ?, ?, ?, ?)";
        String insertTuned = "INSERT INTO billing_notices_tuned (id, account_no, billing_month, status, channel, amount, sent_at) VALUES (?, ?, ?, ?, ?, ?, ?)";

        int batchSize = 2000;
        List<Object[]> batch = new ArrayList<>(batchSize);
        for (int i = 1; i <= totalRows; i++) {
            // 500 distinct accounts -> ~200 rows per account at 100k total rows
            String acct = String.format("ACC-%05d", (i % 500) + 1);
            LocalDateTime sentAt = baseTime.plusMinutes(i);
            String billingMonth = String.format("%04d%02d", sentAt.getYear(), sentAt.getMonthValue());
            String status = statuses[i % statuses.length];
            String channel = channels[i % channels.length];
            int amount = 15_000 + (i % 50) * 1_000;

            batch.add(new Object[]{(long) i, acct, billingMonth, status, channel, amount, Timestamp.valueOf(sentAt)});
            if (batch.size() == batchSize || i == totalRows) {
                jdbcTemplate.batchUpdate(insertRaw, batch);
                jdbcTemplate.batchUpdate(insertTuned, batch);
                batch.clear();
            }
        }
    }

    public BenchmarkReport runComparison(String targetAccount, int limit) {
        // BEFORE: No index + non-sargable LOWER(status) + function on billing_month
        String beforeSql = """
                SELECT id, account_no, billing_month, status, amount, sent_at
                FROM billing_notices_raw
                WHERE account_no = ?
                  AND LOWER(status) = 'sent'
                  AND SUBSTRING(billing_month, 1, 4) = '2025'
                ORDER BY sent_at DESC, id DESC
                LIMIT ? OFFSET 0
                """;

        // AFTER: Composite index + sargable range predicate on sent_at
        String afterSql = """
                SELECT id, account_no, billing_month, status, amount, sent_at
                FROM billing_notices_tuned
                WHERE account_no = ?
                  AND status = 'SENT'
                  AND sent_at >= TIMESTAMP '2025-01-01 00:00:00'
                  AND sent_at <  TIMESTAMP '2026-01-01 00:00:00'
                ORDER BY sent_at DESC, id DESC
                LIMIT ?
                """;

        // Warm-up once
        jdbcTemplate.queryForList(beforeSql, targetAccount, limit);
        jdbcTemplate.queryForList(afterSql, targetAccount, limit);

        QueryResult before = measure("BEFORE (Full Scan + Non-Sargable)", beforeSql, targetAccount, limit, 5);
        QueryResult after = measure("AFTER (Composite Index + Sargable Range)", afterSql, targetAccount, limit, 5);

        Integer totalRows = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM billing_notices_tuned", Integer.class);
        double speedup = after.elapsedMs() > 0 ? Math.round((before.elapsedMs() / after.elapsedMs()) * 10.0) / 10.0 : 1.0;

        return new BenchmarkReport(totalRows == null ? 0 : totalRows, targetAccount, before, after, speedup);
    }

    public int countTunedRows() {
        try {
            Integer c = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM billing_notices_tuned", Integer.class);
            return c == null ? 0 : c;
        } catch (Exception ex) {
            return 0;
        }
    }

    private QueryResult measure(String label, String sql, String targetAccount, int limit, int iterations) {
        String plan = explain(sql, targetAccount, limit);
        List<Map<String, Object>> rows = List.of();
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            rows = jdbcTemplate.queryForList(sql, targetAccount, limit);
        }
        double avgMs = Math.round(((System.nanoTime() - start) / 1_000_000.0 / iterations) * 1000.0) / 1000.0;
        List<Long> ids = rows.stream().map(r -> ((Number) r.get("ID") != null ? ((Number) r.get("ID")).longValue() : ((Number) r.get("id")).longValue())).toList();
        return new QueryResult(label, rows.size(), avgMs, plan, ids);
    }

    private String explain(String sql, String targetAccount, int limit) {
        List<Map<String, Object>> planRows = jdbcTemplate.queryForList("EXPLAIN " + sql, targetAccount, limit);
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> row : planRows) {
            row.values().forEach(v -> sb.append(v).append("\n"));
        }
        return sb.toString().trim();
    }
}
