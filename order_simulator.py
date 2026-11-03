import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("order_simulator")

KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
PRODUCTS_TOPIC = "retail-products"
CUSTOMERS_TOPIC = "retail-customers"
ORDERS_TOPIC = "retail-orders"
ORDER_EVENTS_TOPIC = "retail-order-events"
CURRENCY = "EUR"

INTERVAL_MIN = float(os.environ.get("PRODUCER_INTERVAL_MIN_SECONDS", "0.5"))
INTERVAL_MAX = float(os.environ.get("PRODUCER_INTERVAL_MAX_SECONDS", "2"))
PAYMENT_COMPLETED_RATE = float(os.environ.get("PRODUCER_PAYMENT_COMPLETED_RATE", "0.85"))
PAYMENT_FAILED_RATE = float(os.environ.get("PRODUCER_PAYMENT_FAILED_RATE", "0.10"))
PAYMENT_CANCELLED_RATE = max(0.0, 1.0 - PAYMENT_COMPLETED_RATE - PAYMENT_FAILED_RATE)

REFERENCE_LOAD_TIMEOUT = 15
stop_requested = False


def handle_stop_signal(signum, _frame):
    global stop_requested
    logger.info("Signal d'arret recu (%s), fin de la simulation en cours...", signum)
    stop_requested = True


def load_reference(topic: str, key_field: str) -> dict:
    """Consomme un topic de reference depuis le debut et retourne {id: record}.

    Utilise ici comme referentiel en memoire tant que PostgreSQL/Reference
    Loader n'existent pas encore (cf. README, section 'Choix d'architecture').
    """
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"order-simulator-catalog-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    records: dict = {}
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        topic_partitions = [TopicPartition(topic, p) for p in partitions]
        consumer.assign(topic_partitions)

        targets = {}
        for tp in topic_partitions:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            targets[tp.partition] = high
        remaining = {p: end for p, end in targets.items() if end > 0}

        deadline = time.monotonic() + REFERENCE_LOAD_TIMEOUT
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

    logger.info("Referentiel charge depuis %s : %s element(s)", topic, len(records))
    return records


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


def delivery_report(err, msg):
    if err is not None:
        logger.error("Echec de livraison sur %s : %s", msg.topic(), err)


def build_order(products: dict, customers: dict) -> tuple[str, dict]:
    product = random.choice(list(products.values()))
    customer = random.choice(list(customers.values()))
    quantity = random.randint(1, 5)
    unit_price = float(product["price"])
    amount = round(unit_price * quantity, 2)
    order_id = str(uuid.uuid4())

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "ORDER_CREATED",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "order_id": order_id,
        "customer_id": customer["customer_id"],
        "product_id": product["product_id"],
        "category": product["category"],
        "quantity": quantity,
        "unit_price": unit_price,
        "amount": amount,
        "currency": CURRENCY,
    }
    return order_id, event


def build_payment_event(order_event: dict) -> dict:
    outcome = random.choices(
        population=["PAYMENT_COMPLETED", "PAYMENT_FAILED", "ORDER_CANCELLED"],
        weights=[PAYMENT_COMPLETED_RATE, PAYMENT_FAILED_RATE, PAYMENT_CANCELLED_RATE],
        k=1,
    )[0]

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": outcome,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "order_id": order_event["order_id"],
        "customer_id": order_event["customer_id"],
        "amount": order_event["amount"],
        "currency": order_event["currency"],
    }


def main() -> int:
    signal.signal(signal.SIGINT, handle_stop_signal)
    signal.signal(signal.SIGTERM, handle_stop_signal)

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    ensure_topics(admin, [ORDERS_TOPIC, ORDER_EVENTS_TOPIC])

    products = load_reference(PRODUCTS_TOPIC, "product_id")
    customers = load_reference(CUSTOMERS_TOPIC, "customer_id")

    if not products or not customers:
        logger.error(
            "Referentiel vide (produits=%s, clients=%s) : lancez d'abord collector.py",
            len(products), len(customers),
        )
        return 1

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
    })

    orders_sent = 0
    logger.info(
        "Simulation demarree : intervalle %.1f-%.1fs, PAYMENT_COMPLETED=%.0f%%, "
        "PAYMENT_FAILED=%.0f%%, ORDER_CANCELLED=%.0f%%",
        INTERVAL_MIN, INTERVAL_MAX,
        PAYMENT_COMPLETED_RATE * 100, PAYMENT_FAILED_RATE * 100, PAYMENT_CANCELLED_RATE * 100,
    )

    while not stop_requested:
        order_id, order_event = build_order(products, customers)
        producer.produce(
            ORDERS_TOPIC,
            key=order_id,
            value=json.dumps(order_event, ensure_ascii=False),
            callback=delivery_report,
        )

        payment_event = build_payment_event(order_event)
        producer.produce(
            ORDER_EVENTS_TOPIC,
            key=order_id,
            value=json.dumps(payment_event, ensure_ascii=False),
            callback=delivery_report,
        )

        producer.poll(0)
        orders_sent += 1
        logger.info(
            "Commande %s : client=%s produit=%s qte=%s montant=%.2f%s -> %s",
            order_id, order_event["customer_id"], order_event["product_id"],
            order_event["quantity"], order_event["amount"], CURRENCY,
            payment_event["event_type"],
        )

        sleep_for = random.uniform(INTERVAL_MIN, INTERVAL_MAX)
        slept = 0.0
        while slept < sleep_for and not stop_requested:
            step = min(0.2, sleep_for - slept)
            time.sleep(step)
            slept += step

    remaining = producer.flush(30)
    if remaining:
        logger.error("%s message(s) non livre(s) a l'arret", remaining)

    logger.info("Simulation arretee proprement. %s commande(s) generee(s).", orders_sent)
    return 0


if __name__ == "__main__":
    sys.exit(main())
