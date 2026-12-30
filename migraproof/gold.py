"""Corrected Databricks translations for the queries where Phase A refuted sqlglot's
output. Each is re-verified in Phase B with a larger search budget."""

GOLD: dict[str, str] = {
    # Postgres integer / integer truncates; Spark `/` returns a fractional result. DIV truncates toward zero.
    "avg_units_per_status": "SELECT status, SUM(qty) DIV COUNT(*) AS avg_units FROM orders GROUP BY status",
    "half_qty": "SELECT order_id, qty DIV 2 AS half FROM orders WHERE qty > 1",
    # Postgres DOW: Sunday = 0..Saturday = 6. Spark DAYOFWEEK: Sunday = 1..Saturday = 7.
    "orders_by_weekday": "SELECT DAYOFWEEK(order_date) - 1 AS dow, COUNT(*) AS n FROM orders GROUP BY 1",
    # Postgres date - date is an integer number of days; in Spark it is an INTERVAL.
    "days_to_pay": ("SELECT p.pay_id, DATEDIFF(p.pay_date, o.order_date) AS days "
                    "FROM payments AS p JOIN orders AS o ON o.order_id = p.order_id"),
}
