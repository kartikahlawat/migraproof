SELECT DATE_TRUNC('month', o_orderdate) AS month, SUM(o_totalprice) AS revenue, COUNT(*) AS orders FROM orders WHERE o_orderdate >= DATE '1997-01-01' GROUP BY 1 ORDER BY 1
