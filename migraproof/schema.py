"""Benchmark schema: a small retail / financial-services warehouse.

Mirrors the kind of client warehouse that gets migrated (customers, orders, payments).
Constraints matter: generators must respect NOT NULL and primary keys, or the
"counterexample" would be a database that could never exist (a false alarm).
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Column:
    name: str
    type: str  # sqlglot-buildable type string
    nullable: bool = True
    pk: bool = False
    domain: tuple = ()  # optional categorical domain for realistic sample data


@dataclass
class Schema:
    tables: dict[str, list[Column]] = field(default_factory=dict)
    fks: dict = field(default_factory=dict)  # (table, column) -> (parent table, parent column)
    order: list = field(default_factory=list)  # parents before children, for generation

    def col(self, table: str, name: str) -> Column:
        return next(c for c in self.tables[table] if c.name == name)

    def find_column(self, name: str) -> list[tuple[str, Column]]:
        return [(t, c) for t, cols in self.tables.items() for c in cols if c.name == name]


RETAIL = Schema(
    {
        "customers": [
            Column("cust_id", "INT", nullable=False, pk=True),
            Column("name", "VARCHAR(40)", nullable=False),
            Column("segment", "VARCHAR(12)", domain=("retail", "smb", "enterprise")),
            Column("region", "VARCHAR(12)", domain=("north", "south", "east", "west")),
            Column("signup_date", "DATE", nullable=False),
            Column("credit_limit", "DECIMAL(12,2)"),
        ],
        "orders": [
            Column("order_id", "INT", nullable=False, pk=True),
            Column("cust_id", "INT"),
            Column("order_date", "DATE", nullable=False),
            Column("status", "VARCHAR(10)", nullable=False, domain=("open", "shipped", "returned", "cancelled")),
            Column("amount", "DECIMAL(12,2)", nullable=False),
            Column("discount", "DECIMAL(5,2)"),
            Column("qty", "INT", nullable=False),
        ],
        "payments": [
            Column("pay_id", "INT", nullable=False, pk=True),
            Column("order_id", "INT"),
            Column("pay_date", "DATE"),
            Column("method", "VARCHAR(10)", domain=("card", "ach", "wire", "check")),
            Column("paid", "DECIMAL(12,2)"),
        ],
    }
)
