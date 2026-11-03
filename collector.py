import json
import logging
import os
import sys
from datetime import datetime, timezone

from dotenv import load_dotenv
import requests
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("collector")

DUMMYJSON_BASE_URL = os.environ["DUMMYJSON_BASE_URL"]
DUMMYJSON_PRODUCTS_PATH = os.environ["DUMMYJSON_PRODUCTS_PATH"]
DUMMYJSON_USERS_PATH = os.environ["DUMMYJSON_USERS_PATH"]
KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

PRODUCTS_TOPIC = "retail-products"
CUSTOMERS_TOPIC = "retail-customers"
REQUEST_TIMEOUT = 10
MAX_RETRIES = 3


def fetch_json(url: str, retries: int = MAX_RETRIES) -> dict:
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            last_error = exc
            logger.warning("Tentative %s/%s echouee pour %s : %s", attempt, retries, url, exc)
    raise RuntimeError(f"Echec de collecte apres {retries} tentatives : {url}") from last_error


def fetch_all(base_url: str, path: str, items_key: str) -> list[dict]:
    url = f"{base_url}{path}?limit=0"
    payload = fetch_json(url)
    items = payload.get(items_key, [])
    total = payload.get("total", len(items))
    if len(items) != total:
        logger.warning(
            "Reponse incomplete pour %s : %s element(s) recu(s) sur %s annonce(s)",
            url, len(items), total,
        )
    logger.info("Collecte %s : %s element(s) recu(s) depuis %s", items_key, len(items), url)
    return items


def normalize_product(raw: dict) -> dict | None:
    try:
        return {
            "product_id": raw["id"],
            "title": raw["title"],
            "description": raw.get("description", ""),
            "category": raw["category"],
            "brand": raw.get("brand", ""),
            "price": raw["price"],
            "discount_percentage": raw.get("discountPercentage", 0.0),
            "rating": raw.get("rating", 0.0),
            "stock": raw.get("stock", 0),
            "thumbnail": raw.get("thumbnail", ""),
            "collected_at": datetime.now(timezone.utc).isoformat(),
        }
    except KeyError as exc:
        logger.error("Produit invalide, champ manquant %s (id=%s)", exc, raw.get("id"))
        return None


def normalize_customer(raw: dict) -> dict | None:
    try:
        address = raw.get("address") or {}
        return {
            "customer_id": raw["id"],
            "first_name": raw["firstName"],
            "last_name": raw["lastName"],
            "email": raw["email"],
            "age": raw.get("age"),
            "city": address.get("city", ""),
            "collected_at": datetime.now(timezone.utc).isoformat(),
        }
    except KeyError as exc:
        logger.error("Client invalide, champ manquant %s (id=%s)", exc, raw.get("id"))
        return None


def ensure_topics(admin: AdminClient, topics: list[str]) -> None:
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=3, replication_factor=1) for topic in topics]
    )
    for topic, future in futures.items():
        try:
            future.result()
            logger.info("Topic cree : %s", topic)
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                logger.info("Topic deja existant : %s", topic)
            else:
                raise


def publish(producer: Producer, topic: str, key_field: str, records: list[dict]) -> tuple[int, int]:
    delivered = 0
    failed = 0

    def delivery_report(err, _msg):
        nonlocal delivered, failed
        if err is not None:
            failed += 1
            logger.error("Echec de livraison sur %s : %s", topic, err)
        else:
            delivered += 1

    for record in records:
        producer.produce(
            topic,
            key=str(record[key_field]),
            value=json.dumps(record, ensure_ascii=False),
            callback=delivery_report,
        )

    remaining = producer.flush(30)
    if remaining:
        logger.error("%s message(s) non livre(s) sur %s", remaining, topic)

    return delivered, failed


def main() -> int:
    started_at = datetime.now(timezone.utc)

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    ensure_topics(admin, [PRODUCTS_TOPIC, CUSTOMERS_TOPIC])

    try:
        raw_products = fetch_all(DUMMYJSON_BASE_URL, DUMMYJSON_PRODUCTS_PATH, "products")
        raw_customers = fetch_all(DUMMYJSON_BASE_URL, DUMMYJSON_USERS_PATH, "users")
    except RuntimeError as exc:
        logger.error("Collecte interrompue : %s", exc)
        return 1

    products = [p for p in (normalize_product(r) for r in raw_products) if p is not None]
    customers = [c for c in (normalize_customer(r) for r in raw_customers) if c is not None]
    invalid_products = len(raw_products) - len(products)
    invalid_customers = len(raw_customers) - len(customers)

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
    })

    delivered_products, failed_products = publish(producer, PRODUCTS_TOPIC, "product_id", products)
    delivered_customers, failed_customers = publish(producer, CUSTOMERS_TOPIC, "customer_id", customers)

    duration = (datetime.now(timezone.utc) - started_at).total_seconds()
    logger.info(
        "Resume collecte [%s] : produits %s/%s publies (%s invalides) | "
        "clients %s/%s publies (%s invalides) | duree %.2fs",
        started_at.isoformat(),
        delivered_products, len(raw_products), invalid_products,
        delivered_customers, len(raw_customers), invalid_customers,
        duration,
    )

    return 1 if (failed_products or failed_customers) else 0


if __name__ == "__main__":
    sys.exit(main())
