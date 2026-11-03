import json
import logging
import os
import sys

import psycopg2
from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv
from psycopg2.extras import execute_values

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("reference_loader")

KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
READ_TIMEOUT = 15

PG_CONN = dict(
    host=os.environ["POSTGRES_HOST"],
    port=os.environ["POSTGRES_PORT"],
    dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
)

PRODUCTS_UPSERT_SQL = """
    INSERT INTO products (product_id, title, category, price, stock, brand)
    VALUES %s
    ON CONFLICT (product_id) DO UPDATE SET
        title = EXCLUDED.title,
        category = EXCLUDED.category,
        price = EXCLUDED.price,
        stock = EXCLUDED.stock,
        brand = EXCLUDED.brand;
"""

CUSTOMERS_UPSERT_SQL = """
    INSERT INTO customers (customer_id, first_name, last_name, email, city)
    VALUES %s
    ON CONFLICT (customer_id) DO UPDATE SET
        first_name = EXCLUDED.first_name,
        last_name = EXCLUDED.last_name,
        email = EXCLUDED.email,
        city = EXCLUDED.city;
"""


def read_topic_to_dict(topic: str, key_field: str) -> dict:
    """Lit un topic de reference depuis le debut jusqu'a la fin et retourne {id: record}.

    Meme logique que order_simulator.load_reference : le dernier message lu
    pour un meme id ecrase les precedents (rejeu sans doublon par construction).
    """
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"reference-loader-{topic}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    records: dict = {}
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        topic_partitions = [TopicPartition(topic, p) for p in partitions]
        consumer.assign(topic_partitions)

        remaining = {}
        for tp in topic_partitions:
            _low, high = consumer.get_watermark_offsets(tp, timeout=10)
            if high > 0:
                remaining[tp.partition] = high

        import time
        deadline = time.monotonic() + READ_TIMEOUT
        while remaining and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.warning("Erreur de lecture sur %s : %s", topic, msg.error())
                continue
            record = json.loads(msg.value().decode("utf-8"))
            records[record[key_field]] = record
            if msg.offset() + 1 >= remaining.get(msg.partition(), 0):
                remaining.pop(msg.partition(), None)
    finally:
        consumer.close()

    logger.info("Lu %s : %s element(s)", topic, len(records))
    return records


def upsert_products(products: dict) -> int:
    if not products:
        return 0
    values = [
        (p["product_id"], p["title"], p["category"], p["price"], p["stock"], p["brand"])
        for p in products.values()
    ]
    conn = psycopg2.connect(**PG_CONN)
    try:
        with conn.cursor() as cur:
            execute_values(cur, PRODUCTS_UPSERT_SQL, values)
        conn.commit()
    finally:
        conn.close()
    return len(values)


def upsert_customers(customers: dict) -> int:
    if not customers:
        return 0
    values = [
        (c["customer_id"], c["first_name"], c["last_name"], c["email"], c["city"])
        for c in customers.values()
    ]
    conn = psycopg2.connect(**PG_CONN)
    try:
        with conn.cursor() as cur:
            execute_values(cur, CUSTOMERS_UPSERT_SQL, values)
        conn.commit()
    finally:
        conn.close()
    return len(values)


def main() -> int:
    products = read_topic_to_dict("retail-products", "product_id")
    customers = read_topic_to_dict("retail-customers", "customer_id")

    if not products or not customers:
        logger.error(
            "Referentiel vide (produits=%s, clients=%s) : lancez d'abord collector.py",
            len(products), len(customers),
        )
        return 1

    products_count = upsert_products(products)
    customers_count = upsert_customers(customers)

    logger.info(
        "Chargement termine : %s produit(s) et %s client(s) upsertes dans PostgreSQL",
        products_count, customers_count,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
