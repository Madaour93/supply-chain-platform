"""
Chargeur de données historiques
Génère 90 jours de données passées pour amorcer les modèles ML
"""

import os
import random
import uuid
import logging
from datetime import datetime, timedelta

from faker import Faker
from sqlalchemy import create_engine, text

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

fake = Faker("fr_FR")

POSTGRES_URL = os.getenv(
    "POSTGRES_URL", "postgresql://admin:admin@localhost:5432/supply_chain"
)

PRODUCTS = [
    {"sku": "PROD-001", "price": 89.99, "base_sales": 8},
    {"sku": "PROD-002", "price": 29.99, "base_sales": 15},
    {"sku": "PROD-003", "price": 149.99, "base_sales": 4},
    {"sku": "PROD-004", "price": 34.99, "base_sales": 10},
    {"sku": "PROD-005", "price": 59.99, "base_sales": 6},
    {"sku": "PROD-006", "price": 79.99, "base_sales": 5},
    {"sku": "PROD-007", "price": 299.99, "base_sales": 2},
    {"sku": "PROD-008", "price": 39.99, "base_sales": 7},
    {"sku": "PROD-009", "price": 24.99, "base_sales": 12},
    {"sku": "PROD-010", "price": 19.99, "base_sales": 9},
]

WAREHOUSES = ["Paris", "Lyon", "Marseille", "Bordeaux", "Lille"]
STATUSES = ["pending", "confirmed", "shipped", "delivered", "delayed", "cancelled"]
W_STATUS = [0.05, 0.10, 0.20, 0.55, 0.07, 0.03]


def seasonal_factor(date: datetime) -> float:
    """Simule la saisonnalité : pics en décembre et été."""
    month = date.month
    if month == 12:
        return 2.5
    elif month in [7, 8]:
        return 1.4
    elif month in [1, 2]:
        return 0.7
    return 1.0


def load_historical_data(days: int = 90):
    engine = create_engine(POSTGRES_URL)
    log.info(f"Chargement de {days} jours d'historique...")

    total_orders = 0
    total_stocks = 0

    for day_offset in range(days, 0, -1):
        current_date = datetime.now() - timedelta(days=day_offset)
        factor = seasonal_factor(current_date)

        for product in PRODUCTS:
            # Ventes journalières (avec bruit + saisonnalité)
            daily_sales = max(
                0, int(product["base_sales"] * factor * random.gauss(1, 0.3))
            )

            for _ in range(daily_sales):
                order_time = current_date.replace(
                    hour=random.randint(8, 22), minute=random.randint(0, 59)
                )
                status = random.choices(STATUSES, weights=W_STATUS)[0]
                qty = random.randint(1, 5)
                eta = order_time + timedelta(days=random.randint(2, 12))

                with engine.connect() as conn:
                    conn.execute(
                        text(
                            """
                        INSERT INTO bronze.raw_orders
                            (order_id, sku, product_name, quantity, unit_price,
                             status, supplier, destination, warehouse, created_at, eta)
                        VALUES
                            (:order_id, :sku, :product_name, :quantity, :unit_price,
                             :status, :supplier, :destination, :warehouse, :created_at, :eta)
                        ON CONFLICT DO NOTHING
                    """
                        ),
                        {
                            "order_id": str(uuid.uuid4()),
                            "sku": product["sku"],
                            "product_name": f"Produit {product['sku']}",
                            "quantity": qty,
                            "unit_price": product["price"],
                            "status": status,
                            "supplier": fake.company(),
                            "destination": fake.city(),
                            "warehouse": random.choice(WAREHOUSES),
                            "created_at": order_time,
                            "eta": eta,
                        },
                    )
                    conn.commit()
                total_orders += 1

            # Stock snapshot journalier par entrepôt
            for warehouse in WAREHOUSES:
                with engine.connect() as conn:
                    conn.execute(
                        text(
                            """
                        INSERT INTO bronze.raw_stock_events
                            (event_id, sku, stock_level, warehouse, event_type, event_timestamp)
                        VALUES
                            (:event_id, :sku, :stock_level, :warehouse, :event_type, :event_timestamp)
                        ON CONFLICT DO NOTHING
                    """
                        ),
                        {
                            "event_id": str(uuid.uuid4()),
                            "sku": product["sku"],
                            "stock_level": random.randint(0, 300),
                            "warehouse": warehouse,
                            "event_type": "daily_snapshot",
                            "event_timestamp": current_date,
                        },
                    )
                    conn.commit()
                total_stocks += 1

        if day_offset % 10 == 0:
            log.info(
                f"Progression: J-{day_offset} traitée ({total_orders} commandes insérées)"
            )

    log.info(
        f" Historique chargé: {total_orders} commandes | {total_stocks} snapshots stock"
    )


if __name__ == "__main__":
    load_historical_data(days=90)
