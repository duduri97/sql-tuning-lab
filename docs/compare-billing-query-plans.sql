\pset pager off
BEGIN;
CREATE TEMP TABLE raw (id bigint PRIMARY KEY, account_no text NOT NULL, billing_month text NOT NULL, status text NOT NULL, amount integer NOT NULL, sent_at timestamp NOT NULL);
INSERT INTO raw
SELECT i, 'ACC-' || lpad((i % 500 + 1)::text, 5, '0'),
       to_char(t, 'YYYYMM'), (ARRAY['SENT','SENT','SENT','FAILED','RETRY'])[i % 5 + 1],
       15000 + i % 50 * 1000, t
FROM generate_series(1, 30000) AS g(i)
CROSS JOIN LATERAL (SELECT timestamp '2025-01-01' + i * interval '1 minute' AS t) AS d;
CREATE TEMP TABLE tuned AS TABLE raw;
CREATE INDEX idx_tuned_acct_status_sent ON tuned (account_no, status, sent_at DESC, id DESC);
ANALYZE raw;
ANALYZE tuned;
CREATE TEMP VIEW before_query AS
SELECT id,account_no,billing_month,status,amount,sent_at FROM raw
WHERE account_no='ACC-00001' AND lower(status)='sent' AND substring(billing_month,1,4)='2025'
ORDER BY sent_at DESC,id DESC LIMIT 20;
CREATE TEMP VIEW after_query AS
SELECT id,account_no,billing_month,status,amount,sent_at FROM tuned
WHERE account_no='ACC-00001' AND status='SENT' AND sent_at >= timestamp '2025-01-01' AND sent_at < timestamp '2026-01-01'
ORDER BY sent_at DESC,id DESC LIMIT 20;
SELECT count(*) as seed_rows FROM raw;
SELECT count(*) as result_rows FROM before_query;
SELECT ARRAY(SELECT id FROM before_query ORDER BY sent_at DESC, id DESC)
       = ARRAY(SELECT id FROM after_query ORDER BY sent_at DESC, id DESC) AS same_ids_in_order;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT * FROM before_query;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT * FROM after_query;
ROLLBACK;
