SELECT c_mktsegment, COUNT(*) AS customers, AVG(c_acctbal) AS avg_balance FROM customer WHERE c_acctbal > 0 GROUP BY c_mktsegment ORDER BY c_mktsegment
