# MigraProof results

## Real bugs in sqlglot's PostgreSQL to Databricks translations: 4 of 26 queries

| Query | Minimal counterexample | PostgreSQL | Databricks (sqlglot) |
|---|---|---|---|
| avg_units_per_status | 2 row(s) | `[('returned', 0)]` | `[('returned', 0.5)]` |
| days_to_pay | 2 row(s) | `[(7, 767)]` | `[(7, datetime.timedelta(days=767))]` |
| orders_by_weekday | 1 row(s) | `[(Decimal('5'), 1)]` | `[(6, 1)]` |
| half_qty | 1 row(s) | `[(2, 3)]` | `[(2, 3.5)]` |

Precision-only differences (beyond 6 significant digits): payment_ratio, avg_discount

## Planted-bug experiment: 48 mutants, 32 detectable

| Strategy | Detection rate | Rate on detectable mutants | Median tests to detect |
|---|---|---|---|
| Client sample data | 29% | 44% | 1 |
| Random small tables | 40% | 59% | 2 |
| Edge-seeded | 60% | 90% | 2.0 |
| Edge + bandit | 60% | 91% | 2 |

Never detected (likely equivalent mutants): revenue_by_region:flip_null_order, revenue_by_region:join_eq_to_nullsafe, top_customers:flip_null_order, top_customers:flip_null_order, top_customers:join_eq_to_nullsafe, customers_without_orders:join_eq_to_nullsafe, orders_per_customer:join_eq_to_nullsafe, monthly_revenue:flip_null_order, payment_ratio:join_eq_to_nullsafe, rank_orders:flip_null_order, first_order:flip_null_order, first_order:flip_null_order, first_order:rank_vs_row_number, days_to_pay:join_eq_to_nullsafe, credit_utilisation:join_eq_to_nullsafe, credit_ranking:flip_null_order
