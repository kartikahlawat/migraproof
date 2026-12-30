SELECT n_name, COUNT(*) / 1000 AS customers_k FROM customer JOIN nation ON c_nationkey = n_nationkey GROUP BY n_name ORDER BY n_name
