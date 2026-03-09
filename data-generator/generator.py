"""
Supply Chain Data Generator
Simule des événements réels : commandes, stocks, expéditions
et les envoie dans Kafka + insère dans PostgreSQL (Bronze)
"""

import json
import os
import random
import time
import uuid
import logging
from datetime import datetime, timedelta

from faker import Faker
from kafka import KafkaProducer
from sqlalchemy import create_engine, text

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

fake = Faker("fr_FR")

# ─── CONFIG ───────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
POSTGRES_URL = os.getenv(
    "POSTGRES_URL", "postgresql://admin:admin@localhost:5432/supply_chain"
)
EVENT_INTERVAL = float(os.getenv("EVENT_INTERVAL_SECONDS", 2))

PRODUCTS = [
    {
        "sku": "PROD-001",
        "name": "Chaussure Nike Air Max 42",
        "price": 89.99,
        "category": "Chaussures",
    },
    {
        "sku": "PROD-002",
        "name": "T-shirt Adidas Originals L",
        "price": 29.99,
        "category": "Vetements",
    },
    {
        "sku": "PROD-003",
        "name": "Veste The North Face M",
        "price": 149.99,
        "category": "Vetements",
    },
    {
        "sku": "PROD-004",
        "name": "Casquette New Era 59FIFTY",
        "price": 34.99,
        "category": "Accessoires",
    },
    {
        "sku": "PROD-005",
        "name": "Sac a dos Eastpak 30L",
        "price": 59.99,
        "category": "Accessoires",
    },
    {
        "sku": "PROD-006",
        "name": "Montre Casio G-Shock",
        "price": 79.99,
        "category": "Montres",
    },
    {
        "sku": "PROD-007",
        "name": "Ecouteurs Sony WH-1000XM5",
        "price": 299.99,
        "category": "Electronique",
    },
    {
        "sku": "PROD-008",
        "name": "Livre Clean Code",
        "price": 39.99,
        "category": "Livres",
    },
    {
        "sku": "PROD-009",
        "name": "Bouteille Thermos 1L",
        "price": 24.99,
        "category": "Cuisine",
    },
    {
        "sku": "PROD-010",
        "name": "Tapis de yoga 6mm",
        "price": 19.99,
        "category": "Sport",
    },
]

WAREHOUSES = ["Paris", "Lyon", "Marseille", "Bordeaux", "Lille"]
CARRIERS = ["Chronopost", "DHL", "UPS", "FedEx", "Colissimo", "DPD"]
STATUSES = ["pending", "confirmed", "shipped", "delivered", "delayed", "cancelled"]

# Poids des statuts pour simuler réalistement ~15% de retards
STATUS_WEIGHTS = [0.10, 0.15, 0.25, 0.40, 0.07, 0.03]


# ─── KAFKA PRODUCER ────────────────────────────────────────────
def create_producer(retries=10):
    for i in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
            )
            log.info(f"Kafka connecté: {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except Exception as e:
            log.warning(f"Kafka pas encore prêt ({i+1}/{retries}): {e}")
            time.sleep(5)
    raise RuntimeError("Impossible de connecter Kafka")


# ─── POSTGRES ──────────────────────────────────────────────────
def create_db_engine(retries=10):
    for i in range(retries):
        try:
            engine = create_engine(POSTGRES_URL)
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            log.info(" PostgreSQL connecté")
            return engine
        except Exception as e:
            log.warning(f"Postgres pas encore prêt ({i+1}/{retries}): {e}")
            time.sleep(5)
    raise RuntimeError("Impossible de connecter PostgreSQL")


# ─── GÉNÉRATEURS D'ÉVÉNEMENTS ─────────────────────────────────
def generate_order():
    product = random.choice(PRODUCTS)
    status = random.choices(STATUSES, weights=STATUS_WEIGHTS)[0]
    qty = random.randint(1, 15)
    created = fake.date_time_between(start_date="-30d", end_date="now")
    eta = created + timedelta(days=random.randint(2, 14))

    return {
        "order_id": str(uuid.uuid4()),
        "sku": product["sku"],
        "product_name": product["name"],
        "quantity": qty,
        "unit_price": product["price"],
        "total_amount": round(qty * product["price"], 2),
        "status": status,
        "supplier": fake.company(),
        "destination": fake.city(),
        "warehouse": random.choice(WAREHOUSES),
        "created_at": created.isoformat(),
        "eta": eta.isoformat(),
        "event_type": "order",
    }


def generate_stock_event():
    product = random.choice(PRODUCTS)
    stock = random.randint(0, 300)
    return {
        "event_id": str(uuid.uuid4()),
        "sku": product["sku"],
        "stock_level": stock,
        "warehouse": random.choice(WAREHOUSES),
        "event_type": random.choice(["stock_update", "restock", "sale", "return"]),
        "event_timestamp": datetime.now().isoformat(),
    }


def generate_shipment(order_id: str):
    shipped_at = fake.date_time_between(start_date="-7d", end_date="now")
    return {
        "shipment_id": str(uuid.uuid4()),
        "order_id": order_id,
        "carrier": random.choice(CARRIERS),
        "tracking_number": fake.bothify(text="??-########-??").upper(),
        "origin": random.choice(WAREHOUSES),
        "destination": fake.city(),
        "status": random.choice(
            ["in_transit", "out_for_delivery", "delivered", "delayed"]
        ),
        "shipped_at": shipped_at.isoformat(),
        "delivered_at": (shipped_at + timedelta(days=random.randint(1, 7))).isoformat(),
        "event_type": "shipment",
    }


# ─── INSERTION POSTGRES (Bronze) ───────────────────────────────
def insert_order(engine, order: dict):
    with engine.connect() as conn:
        conn.execute(
            text(
                """
            INSERT INTO bronze.raw_orders
                (order_id, sku, product_name, quantity, unit_price, status,
                 supplier, destination, warehouse, created_at, eta)
            VALUES
                (:order_id, :sku, :product_name, :quantity, :unit_price, :status,
                 :supplier, :destination, :warehouse, :created_at, :eta)
            ON CONFLICT DO NOTHING
        """
            ),
            order,
        )
        conn.commit()


def insert_stock_event(engine, event: dict):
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
            event,
        )
        conn.commit()


def insert_shipment(engine, shipment: dict):
    with engine.connect() as conn:
        conn.execute(
            text(
                """
            INSERT INTO bronze.raw_shipments
                (shipment_id, order_id, carrier, tracking_number,
                 origin, destination, status, shipped_at, delivered_at)
            VALUES
                (:shipment_id, :order_id, :carrier, :tracking_number,
                 :origin, :destination, :status, :shipped_at, :delivered_at)
            ON CONFLICT DO NOTHING
        """
            ),
            shipment,
        )
        conn.commit()


# ─── MAIN LOOP ─────────────────────────────────────────────────
def main():
    log.info("🚀 Démarrage du générateur de données supply chain")
    producer = create_producer()
    engine = create_db_engine()

    counter = {"orders": 0, "stocks": 0, "shipments": 0}

    while True:
        try:
            # Générer une commande
            order = generate_order()
            producer.send("orders", key=order["sku"], value=order)
            insert_order(engine, order)
            counter["orders"] += 1

            # Générer 2 événements de stock
            for _ in range(2):
                stock_event = generate_stock_event()
                producer.send("stock_events", key=stock_event["sku"], value=stock_event)
                insert_stock_event(engine, stock_event)
                counter["stocks"] += 1

            # Générer une expédition (70% des commandes)
            if random.random() < 0.7:
                shipment = generate_shipment(order["order_id"])
                producer.send("shipments", key=shipment["order_id"], value=shipment)
                insert_shipment(engine, shipment)
                counter["shipments"] += 1

            producer.flush()

            if counter["orders"] % 10 == 0:
                log.info(
                    f" Stats: {counter['orders']} commandes | "
                    f"{counter['stocks']} events stock | "
                    f"{counter['shipments']} expéditions"
                )

            time.sleep(EVENT_INTERVAL)

        except KeyboardInterrupt:
            log.info("⏹ Arrêt du générateur")
            break
        except Exception as e:
            log.error(f"Erreur: {e}")
            time.sleep(5)


if __name__ == "__main__":
    main()
