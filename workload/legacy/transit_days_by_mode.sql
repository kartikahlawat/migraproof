SELECT l_shipmode, MIN(l_receiptdate - l_shipdate) AS fastest_days, MAX(l_receiptdate - l_shipdate) AS slowest_days FROM lineitem GROUP BY l_shipmode ORDER BY l_shipmode
