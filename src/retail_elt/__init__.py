"""Incremental CDC ELT from a Postgres source into a DuckDB warehouse."""

__version__ = "0.1.0"

TABLES = ("customers", "products", "orders", "order_items")
