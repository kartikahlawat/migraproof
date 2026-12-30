SELECT EXTRACT(DOW FROM o_orderdate) AS dow, COUNT(*) AS orders, SUM(o_totalprice) AS revenue FROM orders GROUP BY 1 ORDER BY 1
