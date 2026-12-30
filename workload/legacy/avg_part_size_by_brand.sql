SELECT p_brand, SUM(p_size) / COUNT(*) AS avg_size FROM part GROUP BY p_brand ORDER BY p_brand
