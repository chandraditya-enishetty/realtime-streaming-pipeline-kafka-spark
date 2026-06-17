"""
producer.py — E-commerce Order Event Producer
==============================================
Simulates a real-time order stream by generating realistic
e-commerce orders and publishing them to a Kafka topic.

Run:
    pip install kafka-python faker
    python producer.py

Publishes to topic: orders_topic
Rate: ~1 order per second (configurable via ORDERS_PER_SECOND)
"""

import json
import time
import uuid
import random
import logging
from datetime import datetime

from kafka import KafkaProducer
from faker import Faker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
)
log = logging.getLogger(__name__)

fake = Faker()

# ── Configuration ──────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC             = "orders_topic"
ORDERS_PER_SECOND       = 1          # increase to stress test
MAX_ORDERS              = None       # set to an int to stop after N orders

# ── Product catalogue ──────────────────────────────────────────────────────
PRODUCTS = {
    "Electronics": [
        ("Laptop Pro 15",        999.99),
        ("Wireless Headphones",   79.99),
        ("Smart Watch",          249.99),
        ("4K Monitor",           449.99),
        ("USB-C Hub",             39.99),
        ("Mechanical Keyboard",   129.99),
        ("Gaming Mouse",          59.99),
        ("Webcam HD",             89.99),
    ],
    "Clothing": [
        ("Running Shoes",         89.99),
        ("Denim Jacket",          59.99),
        ("Yoga Pants",            39.99),
        ("Cotton T-Shirt",        19.99),
        ("Winter Coat",          149.99),
        ("Sports Socks 6-Pack",   14.99),
    ],
    "Home & Garden": [
        ("Air Purifier",         199.99),
        ("Robot Vacuum",         299.99),
        ("Coffee Maker",          79.99),
        ("Blender Pro",           49.99),
        ("Plant Pot Set",         24.99),
        ("LED Strip Lights",      29.99),
    ],
    "Books": [
        ("Data Engineering Book",  39.99),
        ("Python Cookbook",        44.99),
        ("System Design Guide",    34.99),
        ("Cloud Architecture",     49.99),
        ("SQL Mastery",            29.99),
    ],
    "Sports": [
        ("Yoga Mat",               29.99),
        ("Dumbbell Set",           89.99),
        ("Resistance Bands",       19.99),
        ("Jump Rope",               9.99),
        ("Water Bottle",           24.99),
    ],
}

COUNTRIES = [
    "United States", "United Kingdom", "Canada", "Germany",
    "France", "Australia", "India", "Brazil", "Japan", "Mexico",
]

PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "crypto"]
ORDER_STATUSES  = ["confirmed", "processing", "shipped"]

# Weighted status distribution (most orders are confirmed/processing)
STATUS_WEIGHTS = [0.5, 0.35, 0.15]


def generate_order() -> dict:
    """Generate a single realistic e-commerce order event."""
    category = random.choice(list(PRODUCTS.keys()))
    product, unit_price = random.choice(PRODUCTS[category])

    # Add slight price variation (±10%)
    unit_price = round(unit_price * random.uniform(0.9, 1.1), 2)
    quantity   = random.choices([1, 2, 3, 4, 5], weights=[0.5, 0.25, 0.15, 0.07, 0.03])[0]

    return {
        "order_id":        str(uuid.uuid4()),
        "customer_id":     f"CUST_{random.randint(1000, 9999)}",
        "product":         product,
        "category":        category,
        "quantity":        quantity,
        "unit_price":      unit_price,
        "total_amount":    round(unit_price * quantity, 2),
        "payment_method":  random.choice(PAYMENT_METHODS),
        "country":         random.choices(COUNTRIES, weights=[0.35, 0.15, 0.10, 0.10, 0.08, 0.07, 0.06, 0.04, 0.03, 0.02])[0],
        "order_status":    random.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS)[0],
        "event_timestamp": datetime.utcnow().isoformat(),
    }


def on_send_success(record_metadata):
    log.info(
        f"  ✓ Sent to {record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )


def on_send_error(excp):
    log.error(f"  ✗ Failed to send message: {excp}")


def create_producer(retries: int = 10) -> KafkaProducer:
    """Create Kafka producer with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",                  # wait for all replicas to confirm
                retries=3,
                linger_ms=10,                # small batching delay for efficiency
            )
            log.info(f"✅ Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except Exception as e:
            log.warning(f"Attempt {attempt}/{retries} failed: {e}. Retrying in 5s...")
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after multiple retries.")


def main():
    producer   = create_producer()
    order_count = 0
    interval   = 1.0 / ORDERS_PER_SECOND

    log.info(f"🚀 Starting order producer → topic: {KAFKA_TOPIC}")
    log.info(f"   Rate: {ORDERS_PER_SECOND} order(s)/sec")
    log.info(f"   Press Ctrl+C to stop\n")

    try:
        while True:
            order = generate_order()
            order_count += 1

            producer.send(
                KAFKA_TOPIC,
                key=order["order_id"],
                value=order,
            ).add_callback(on_send_success).add_errback(on_send_error)

            log.info(
                f"Order #{order_count:>5}  "
                f"[{order['category']:<15}]  "
                f"{order['product']:<25}  "
                f"${order['total_amount']:>8.2f}  "
                f"{order['country']}"
            )

            if MAX_ORDERS and order_count >= MAX_ORDERS:
                log.info(f"Reached MAX_ORDERS={MAX_ORDERS}. Stopping.")
                break

            time.sleep(interval)

    except KeyboardInterrupt:
        log.info(f"\n⏹  Producer stopped. Total orders sent: {order_count}")
    finally:
        producer.flush()
        producer.close()
        log.info("Producer closed cleanly.")


if __name__ == "__main__":
    main()
