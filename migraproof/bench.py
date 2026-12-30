"""Benchmark: typical analytics queries from a retail / financial-services warehouse,
written in the SOURCE dialect (PostgreSQL), as a client's legacy reporting layer would be."""

QUERIES: dict[str, str] = {
    "revenue_by_region": """
        SELECT c.region, SUM(o.amount) AS revenue, COUNT(*) AS n
        FROM orders o JOIN customers c ON o.cust_id = c.cust_id
        WHERE o.status <> 'cancelled'
        GROUP BY c.region ORDER BY revenue DESC""",
    "top_customers": """
        SELECT c.cust_id, c.name, SUM(o.amount) AS total
        FROM customers c JOIN orders o ON o.cust_id = c.cust_id
        GROUP BY c.cust_id, c.name ORDER BY total DESC, c.cust_id LIMIT 5""",
    "avg_units_per_status": """
        SELECT status, SUM(qty) / COUNT(*) AS avg_units FROM orders GROUP BY status""",
    "unpaid_shipped_orders": """
        SELECT order_id, amount FROM orders
        WHERE order_id NOT IN (SELECT order_id FROM payments) AND status = 'shipped'""",
    "customers_without_orders": """
        SELECT c.cust_id FROM customers c LEFT JOIN orders o ON o.cust_id = c.cust_id
        WHERE o.order_id IS NULL""",
    "net_amount": """
        SELECT order_id, amount * (1 - COALESCE(discount, 0) / 100) AS net
        FROM orders WHERE amount > 100""",
    "orders_per_customer": """
        SELECT c.cust_id, COUNT(o.order_id) AS n_orders
        FROM customers c LEFT JOIN orders o ON o.cust_id = c.cust_id GROUP BY c.cust_id""",
    "monthly_revenue": """
        SELECT DATE_TRUNC('month', order_date) AS m, SUM(amount) AS rev
        FROM orders GROUP BY 1 ORDER BY 1""",
    "payment_ratio": """
        SELECT o.order_id, SUM(p.paid) / NULLIF(o.amount, 0) AS ratio
        FROM orders o JOIN payments p ON p.order_id = o.order_id GROUP BY o.order_id, o.amount""",
    "value_band": """
        SELECT order_id, CASE WHEN amount >= 1000 THEN 'high' WHEN amount >= 100 THEN 'mid' ELSE 'low' END AS band
        FROM orders""",
    "segment_counts": """
        SELECT segment, COUNT(*) AS n, COUNT(credit_limit) AS with_limit FROM customers GROUP BY segment""",
    "rank_orders": """
        SELECT order_id, cust_id, RANK() OVER (PARTITION BY cust_id ORDER BY amount DESC) AS rk FROM orders""",
    "first_order": """
        SELECT cust_id, order_id FROM (
          SELECT cust_id, order_id, ROW_NUMBER() OVER (PARTITION BY cust_id ORDER BY order_date, order_id) AS rn
          FROM orders) t
        WHERE rn = 1""",
    "days_to_pay": """
        SELECT p.pay_id, p.pay_date - o.order_date AS days
        FROM payments p JOIN orders o ON o.order_id = p.order_id""",
    "orders_by_weekday": """
        SELECT EXTRACT(DOW FROM order_date) AS dow, COUNT(*) AS n FROM orders GROUP BY 1""",
    "name_prefix": """
        SELECT SUBSTRING(name FROM 1 FOR 4) AS prefix, COUNT(*) AS n FROM customers GROUP BY 1""",
    "north_regions": """
        SELECT UPPER(region) AS r, COUNT(*) AS n FROM customers WHERE region LIKE 'n%' GROUP BY 1""",
    "h2_2025_orders": """
        SELECT COUNT(*) AS n FROM orders WHERE order_date BETWEEN DATE '2025-06-01' AND DATE '2025-12-31'""",
    "credit_utilisation": """
        SELECT c.cust_id, ROUND(SUM(o.amount) / c.credit_limit * 100, 1) AS util_pct
        FROM customers c JOIN orders o ON o.cust_id = c.cust_id GROUP BY c.cust_id, c.credit_limit""",
    "avg_discount": """
        SELECT AVG(discount) AS avg_disc FROM orders""",
    "payment_methods": """
        SELECT COUNT(DISTINCT method) AS m FROM payments""",
    "key_accounts": """
        SELECT cust_id FROM customers WHERE segment = 'enterprise'
        UNION SELECT cust_id FROM orders WHERE amount > 1000""",
    "half_qty": """
        SELECT order_id, qty / 2 AS half FROM orders WHERE qty > 1""",
    "credit_ranking": """
        SELECT cust_id, credit_limit FROM customers ORDER BY credit_limit, cust_id""",
    "repeat_buyers": """
        SELECT cust_id, COUNT(*) AS n FROM orders GROUP BY cust_id HAVING COUNT(*) >= 2""",
    "customer_label": """
        SELECT cust_id, name || '-' || region AS label FROM customers""",
}

QUERIES = {k: " ".join(v.split()) for k, v in QUERIES.items()}
