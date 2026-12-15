"""The operational (OLTP) source database: schema, deterministic seed data and change simulation.

The schema is defined with SQLAlchemy Core so the same code creates it on Postgres (the real
source, via Docker) and on SQLite (fast unit tests). Every table carries:

* ``updated_at`` - set on every insert and update; the CDC watermark column.
* ``deleted_at`` - soft-delete marker; rows are never physically deleted.

All timestamps are naive UTC.
"""

from __future__ import annotations

import random
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    Column,
    DateTime,
    Engine,
    ForeignKey,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    func,
    insert,
    select,
    update,
)

from retail_elt.config import utcnow

Row = dict[str, Any]

metadata = MetaData()

customers = Table(
    "customers",
    metadata,
    Column("customer_id", Integer, primary_key=True),
    Column("first_name", String(50), nullable=False),
    Column("last_name", String(50), nullable=False),
    Column("email", String(120), nullable=False),
    Column("city", String(60), nullable=False),
    Column("country", String(2), nullable=False),
    Column("segment", String(20), nullable=False),
    Column("created_at", DateTime, nullable=False),
    Column("updated_at", DateTime, nullable=False, index=True),
    Column("deleted_at", DateTime),
)

products = Table(
    "products",
    metadata,
    Column("product_id", Integer, primary_key=True),
    Column("sku", String(20), nullable=False, unique=True),
    Column("name", String(80), nullable=False),
    Column("category", String(40), nullable=False),
    Column("unit_price", Numeric(10, 2), nullable=False),
    Column("created_at", DateTime, nullable=False),
    Column("updated_at", DateTime, nullable=False, index=True),
    Column("deleted_at", DateTime),
)

orders = Table(
    "orders",
    metadata,
    Column("order_id", Integer, primary_key=True),
    Column("customer_id", Integer, ForeignKey("customers.customer_id"), nullable=False),
    Column("order_ts", DateTime, nullable=False),
    Column("status", String(20), nullable=False),
    Column("created_at", DateTime, nullable=False),
    Column("updated_at", DateTime, nullable=False, index=True),
    Column("deleted_at", DateTime),
)

order_items = Table(
    "order_items",
    metadata,
    Column("order_item_id", Integer, primary_key=True),
    Column("order_id", Integer, ForeignKey("orders.order_id"), nullable=False),
    Column("product_id", Integer, ForeignKey("products.product_id"), nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("unit_price", Numeric(10, 2), nullable=False),
    Column("discount", Numeric(4, 2), nullable=False),
    Column("created_at", DateTime, nullable=False),
    Column("updated_at", DateTime, nullable=False, index=True),
    Column("deleted_at", DateTime),
)

FIRST_NAMES = [
    "Thandi",
    "Sipho",
    "Lerato",
    "Ayanda",
    "Emma",
    "Oliver",
    "Mia",
    "Liam",
    "Zanele",
    "Noah",
    "Amara",
    "James",
    "Naledi",
    "Sophia",
    "Kagiso",
    "Lucas",
]
LAST_NAMES = [
    "Nkosi",
    "Dlamini",
    "Smith",
    "Mokoena",
    "Brown",
    "Naidoo",
    "Jones",
    "Botha",
    "Taylor",
    "Khumalo",
    "Williams",
    "Pillay",
]
CITIES = {
    "ZA": ["Durban", "Cape Town", "Johannesburg"],
    "GB": ["London", "Manchester"],
    "US": ["Austin", "Chicago", "Denver"],
}
SEGMENTS = ["consumer", "small_business", "corporate"]
CATEGORIES = {
    "Electronics": (899, 14999),
    "Home": (149, 3499),
    "Outdoor": (299, 6999),
    "Office": (49, 2499),
}
ORDER_STATUSES = ["placed", "paid", "shipped", "cancelled"]

SEED_EPOCH = datetime(2026, 1, 1)


def create_schema(engine: Engine) -> None:
    metadata.create_all(engine)


def drop_schema(engine: Engine) -> None:
    metadata.drop_all(engine)


def _customer(rng: random.Random, customer_id: int, ts: datetime) -> Row:
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    country = rng.choice(list(CITIES))
    return {
        "customer_id": customer_id,
        "first_name": first,
        "last_name": last,
        "email": f"{first}.{last}{customer_id}@example.com".lower(),
        "city": rng.choice(CITIES[country]),
        "country": country,
        "segment": rng.choice(SEGMENTS),
        "created_at": ts,
        "updated_at": ts,
        "deleted_at": None,
    }


def _order_with_items(
    rng: random.Random,
    order_id: int,
    customer_id: int,
    ts: datetime,
    product_rows: Sequence[Row],
    next_item_id: int,
) -> tuple[Row, list[Row], int]:
    order: Row = {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_ts": ts,
        "status": rng.choice(ORDER_STATUSES[:3]),
        "created_at": ts,
        "updated_at": ts,
        "deleted_at": None,
    }
    items: list[Row] = []
    for product in rng.sample(product_rows, k=rng.randint(1, 4)):
        items.append(
            {
                "order_item_id": next_item_id,
                "order_id": order_id,
                "product_id": product["product_id"],
                "quantity": rng.randint(1, 5),
                "unit_price": product["unit_price"],
                "discount": Decimal(rng.choice(["0.00", "0.00", "0.05", "0.10"])),
                "created_at": ts,
                "updated_at": ts,
                "deleted_at": None,
            }
        )
        next_item_id += 1
    return order, items, next_item_id


def seed(
    engine: Engine,
    n_customers: int = 60,
    n_products: int = 25,
    n_orders: int = 400,
    rng_seed: int = 42,
) -> dict[str, int]:
    """Create the schema and load deterministic history spread over the first half of 2026."""
    rng = random.Random(rng_seed)
    create_schema(engine)

    def ts() -> datetime:
        return SEED_EPOCH + timedelta(minutes=rng.randint(0, 60 * 24 * 150))

    customer_rows = [_customer(rng, i, ts()) for i in range(1, n_customers + 1)]
    product_rows = []
    for i in range(1, n_products + 1):
        category = rng.choice(list(CATEGORIES))
        low, high = CATEGORIES[category]
        created = ts()
        product_rows.append(
            {
                "product_id": i,
                "sku": f"SKU-{i:05d}",
                "name": f"{category} item {i}",
                "category": category,
                "unit_price": Decimal(rng.randint(low, high)).quantize(Decimal("0.01")),
                "created_at": created,
                "updated_at": created,
                "deleted_at": None,
            }
        )

    order_rows, item_rows, next_item_id = [], [], 1
    for order_id in range(1, n_orders + 1):
        customer = rng.choice(customer_rows)
        order_ts = max(customer["created_at"], ts()) + timedelta(minutes=1)
        order, items, next_item_id = _order_with_items(
            rng, order_id, customer["customer_id"], order_ts, product_rows, next_item_id
        )
        order_rows.append(order)
        item_rows.extend(items)

    with engine.begin() as conn:
        conn.execute(insert(customers), customer_rows)
        conn.execute(insert(products), product_rows)
        conn.execute(insert(orders), order_rows)
        conn.execute(insert(order_items), item_rows)
    return {
        "customers": len(customer_rows),
        "products": len(product_rows),
        "orders": len(order_rows),
        "order_items": len(item_rows),
    }


def simulate_changes(
    engine: Engine, now: datetime | None = None, rng_seed: int | None = None, bad_row: bool = False
) -> dict[str, int]:
    """Apply a realistic batch of OLTP changes so the next incremental load has work to do.

    Updates customer attributes (drives SCD2 history), soft-deletes a customer and a product,
    inserts new customers and orders, and moves order statuses forward. With ``bad_row`` it
    also inserts a customer with an invalid email, which the data contract must quarantine.
    """
    rng = random.Random(rng_seed)
    now = now or utcnow()
    counts = {
        "customers_updated": 0,
        "customers_inserted": 0,
        "customers_deleted": 0,
        "products_deleted": 0,
        "orders_inserted": 0,
        "orders_updated": 0,
    }

    with engine.begin() as conn:
        live_customers = (
            conn.execute(select(customers).where(customers.c.deleted_at.is_(None))).mappings().all()
        )
        live_products = [
            dict(r)
            for r in conn.execute(
                select(products).where(products.c.deleted_at.is_(None))
            ).mappings()
        ]

        for row in rng.sample(live_customers, k=min(5, len(live_customers))):
            country = rng.choice(list(CITIES))
            conn.execute(
                update(customers)
                .where(customers.c.customer_id == row["customer_id"])
                .values(
                    city=rng.choice(CITIES[country]),
                    country=country,
                    segment=rng.choice(SEGMENTS),
                    updated_at=now,
                )
            )
            counts["customers_updated"] += 1

        victim = rng.choice(live_customers)
        conn.execute(
            update(customers)
            .where(customers.c.customer_id == victim["customer_id"])
            .values(deleted_at=now, updated_at=now)
        )
        counts["customers_deleted"] += 1

        retired = rng.choice(live_products)
        conn.execute(
            update(products)
            .where(products.c.product_id == retired["product_id"])
            .values(deleted_at=now, updated_at=now)
        )
        counts["products_deleted"] += 1
        live_products = [p for p in live_products if p["product_id"] != retired["product_id"]]

        next_customer = (conn.execute(select(func.max(customers.c.customer_id))).scalar() or 0) + 1
        new_customers = []
        for i in range(3):
            new_customers.append(_customer(rng, next_customer + i, now))
        if bad_row:
            broken = _customer(rng, next_customer + 3, now)
            broken["email"] = "not-an-email"
            new_customers.append(broken)
        conn.execute(insert(customers), new_customers)
        counts["customers_inserted"] += len(new_customers)

        next_order = (conn.execute(select(func.max(orders.c.order_id))).scalar() or 0) + 1
        next_item = (conn.execute(select(func.max(order_items.c.order_item_id))).scalar() or 0) + 1
        buyers = [c for c in live_customers if c["customer_id"] != victim["customer_id"]]
        new_orders, new_items = [], []
        for i in range(15):
            order, items, next_item = _order_with_items(
                rng,
                next_order + i,
                rng.choice(buyers)["customer_id"],
                now,
                live_products,
                next_item,
            )
            new_orders.append(order)
            new_items.extend(items)
        conn.execute(insert(orders), new_orders)
        conn.execute(insert(order_items), new_items)
        counts["orders_inserted"] += len(new_orders)

        open_orders = conn.execute(
            select(orders.c.order_id, orders.c.status).where(
                orders.c.status.in_(["placed", "paid"]), orders.c.order_id < next_order
            )
        ).all()
        for order_id, status in rng.sample(open_orders, k=min(10, len(open_orders))):
            new_status = (
                "cancelled" if rng.random() < 0.2 else ("paid" if status == "placed" else "shipped")
            )
            conn.execute(
                update(orders)
                .where(orders.c.order_id == order_id)
                .values(status=new_status, updated_at=now)
            )
            counts["orders_updated"] += 1
    return counts
