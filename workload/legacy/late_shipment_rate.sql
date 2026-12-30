SELECT l_shipmode, ROUND(100.0 * SUM(CASE WHEN l_receiptdate > l_commitdate THEN 1 ELSE 0 END) / COUNT(*), 2) AS late_pct FROM lineitem GROUP BY l_shipmode ORDER BY l_shipmode
