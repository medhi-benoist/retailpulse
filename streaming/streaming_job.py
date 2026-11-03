"""Pipeline Spark Structured Streaming RetailPulse (cahier des charges, section 8).

Etapes :
1. Lit retail-orders (ORDER_CREATED) et retail-order-events (filtre PAYMENT_COMPLETED).
2. Deduplique les paiements par event_id (dropDuplicatesWithinWatermark).
3. Jointure stream-stream orders <-> payments sur order_id, bornee dans le temps
   (watermark des deux cotes, requis par Spark pour les jointures stream-stream).
4. Enrichit avec le catalogue produits (retail-products, lu en batch au demarrage)
   pour recuperer la category.
5. Agrege par categorie sur des fenetres de 5 minutes.
6. Upsert dans PostgreSQL (sales_aggregates) via foreachBatch, idempotent grace
   a la contrainte UNIQUE(category, window_start, window_end). Upsert egalement
   le detail de chaque commande payee dans la table orders (order_id en cle).
7. Checkpoint persistant (volume monte) pour la reprise apres redemarrage.

Limites connues :
- Le catalogue produits est charge une seule fois au demarrage (lecture batch,
  pas streaming). Un produit ajoute apres coup ne sera pris en compte qu'au
  prochain redemarrage du job.
- La table orders n'est alimentee que pour les commandes dont le paiement a
  reussi (PAYMENT_COMPLETED) ; les commandes en attente, echouees ou annulees
  n'y apparaissent pas pour l'instant (limite assumee, cf. PROJET_RETAILPULSE.md).
"""
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, count, expr, from_json, lit, sum as spark_sum, window
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
WATERMARK_DELAY = "10 minutes"
JOIN_WINDOW = "10 minutes"
AGGREGATION_WINDOW = "5 minutes"
AGGREGATES_CHECKPOINT = "/opt/streaming/checkpoints/sales_aggregates"
ORDERS_CHECKPOINT = "/opt/streaming/checkpoints/orders_detail"

PG_CONN = dict(
    host=os.environ["POSTGRES_HOST"],
    port=os.environ["POSTGRES_PORT"],
    dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
)

AGGREGATES_UPSERT_SQL = """
    INSERT INTO sales_aggregates
        (category, window_start, window_end, order_count, total_quantity, total_revenue)
    VALUES %s
    ON CONFLICT (category, window_start, window_end)
    DO UPDATE SET
        order_count = EXCLUDED.order_count,
        total_quantity = EXCLUDED.total_quantity,
        total_revenue = EXCLUDED.total_revenue;
"""

ORDERS_UPSERT_SQL = """
    INSERT INTO orders (order_id, customer_id, created_at, status, total_amount)
    VALUES %s
    ON CONFLICT (order_id) DO UPDATE SET
        customer_id = EXCLUDED.customer_id,
        created_at = EXCLUDED.created_at,
        status = EXCLUDED.status,
        total_amount = EXCLUDED.total_amount;
"""

ORDER_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_timestamp", TimestampType()),
    StructField("order_id", StringType()),
    StructField("customer_id", IntegerType()),
    StructField("product_id", IntegerType()),
    StructField("category", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
])

PAYMENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_timestamp", TimestampType()),
    StructField("order_id", StringType()),
    StructField("customer_id", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
])

PRODUCT_SCHEMA = StructType([
    StructField("product_id", IntegerType()),
    StructField("title", StringType()),
    StructField("category", StringType()),
])


def _upsert_with_isolation(label: str, batch_id, sql: str, values: list) -> None:
    """Tente l'upsert en un seul batch ; si une ligne est invalide (erreur SQL),
    isole-la en rejouant ligne a ligne pour ne perdre que celle-ci. Ne laisse
    jamais une ligne malformee faire planter toute la requete de streaming
    (cf. cahier des charges : tracer/isoler les messages invalides)."""
    conn = psycopg2.connect(**PG_CONN)
    try:
        with conn.cursor() as cur:
            execute_values(cur, sql, values)
        conn.commit()
        print(f"[{label} batch {batch_id}] {len(values)} ligne(s) upsert(s)")
        return
    except psycopg2.Error as exc:
        conn.rollback()
        print(f"[{label} batch {batch_id}] echec du batch complet ({exc}), isolation ligne par ligne")
    finally:
        conn.close()

    ok = 0
    for row in values:
        conn = psycopg2.connect(**PG_CONN)
        try:
            with conn.cursor() as cur:
                execute_values(cur, sql, [row])
            conn.commit()
            ok += 1
        except psycopg2.Error as exc:
            conn.rollback()
            print(f"[{label} batch {batch_id}] ligne invalide ignoree : {row!r} ({exc})")
        finally:
            conn.close()
    print(f"[{label} batch {batch_id}] {ok}/{len(values)} ligne(s) upsert(s) apres isolation")


def upsert_aggregates_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        print(f"[aggregates batch {batch_id}] aucune ligne a upserter")
        return

    values = [
        (
            r["category"],
            r["window_start"],
            r["window_end"],
            r["order_count"],
            r["total_quantity"],
            float(r["total_revenue"]),
        )
        for r in rows
    ]
    _upsert_with_isolation("aggregates", batch_id, AGGREGATES_UPSERT_SQL, values)


def upsert_orders_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        print(f"[orders batch {batch_id}] aucune ligne a upserter")
        return

    values = [
        (r["order_id"], r["customer_id"], r["created_at"], r["status"], float(r["total_amount"]))
        for r in rows
    ]
    _upsert_with_isolation("orders", batch_id, ORDERS_UPSERT_SQL, values)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("retailpulse-sales-aggregates")
        # Volume pedagogique faible : 200 partitions de shuffle (defaut Spark)
        # creeraient 200 state stores a recharger au redemarrage. On reduit
        # drastiquement pour un seul executeur local.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # --- Catalogue produits : lecture batch (snapshot), utilise en jointure statique ---
    products_raw = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "retail-products")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    products = (
        products_raw
        .select(from_json(col("value").cast("string"), PRODUCT_SCHEMA).alias("p"))
        .select("p.product_id", "p.category")
        .dropDuplicates(["product_id"])
    )
    products.cache()
    print(f"Catalogue produits charge : {products.count()} produit(s)")

    # --- retail-orders : ORDER_CREATED, watermark pour la jointure ---
    orders_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "retail-orders")
        .option("startingOffsets", "earliest")
        .load()
    )
    orders = (
        orders_raw
        .select(from_json(col("value").cast("string"), ORDER_SCHEMA, {"timestampFormat": TIMESTAMP_FORMAT}).alias("e"))
        .select("e.*")
        .filter((col("event_type") == "ORDER_CREATED") & col("event_id").isNotNull() & col("order_id").isNotNull())
        .withWatermark("event_timestamp", WATERMARK_DELAY)
    )

    # --- retail-order-events : seul PAYMENT_COMPLETED alimente le CA (regle metier) ---
    payments_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "retail-order-events")
        .option("startingOffsets", "earliest")
        .load()
    )
    payments = (
        payments_raw
        .select(from_json(col("value").cast("string"), PAYMENT_SCHEMA, {"timestampFormat": TIMESTAMP_FORMAT}).alias("e"))
        .select("e.*")
        .filter((col("event_type") == "PAYMENT_COMPLETED") & col("event_id").isNotNull() & col("order_id").isNotNull())
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    # --- Jointure stream-stream : un paiement rejoint sa commande sur order_id ---
    # Bornee dans le temps (requis par Spark pour purger l'etat des deux cotes).
    joined = payments.alias("pay").join(
        orders.alias("ord"),
        expr(
            f"""
            pay.order_id = ord.order_id AND
            pay.event_timestamp >= ord.event_timestamp AND
            pay.event_timestamp <= ord.event_timestamp + interval {JOIN_WINDOW}
            """
        ),
        "inner",
    )

    revenue_events = joined.select(
        col("pay.order_id").alias("order_id"),
        col("pay.customer_id").alias("customer_id"),
        col("ord.event_timestamp").alias("order_created_at"),
        col("pay.event_timestamp").alias("event_timestamp"),
        col("ord.product_id").alias("product_id"),
        col("ord.quantity").alias("quantity"),
        col("pay.amount").alias("amount"),
    )

    # --- Enrichissement avec le catalogue produits (jointure stream-statique) ---
    enriched = (
        revenue_events
        .join(products, on="product_id", how="left")
        .withColumn("category", coalesce(col("category"), lit("unknown")))
    )

    # --- Detail des commandes payees, pour la table orders ---
    orders_detail = enriched.select(
        col("order_id"),
        col("customer_id"),
        col("order_created_at").alias("created_at"),
        lit("PAID").alias("status"),
        col("amount").alias("total_amount"),
    )

    # --- Agregation par categorie, fenetres de 5 minutes ---
    aggregates = (
        enriched
        .groupBy(window(col("event_timestamp"), AGGREGATION_WINDOW), col("category"))
        .agg(
            count(lit(1)).alias("order_count"),
            spark_sum("quantity").alias("total_quantity"),
            spark_sum("amount").alias("total_revenue"),
        )
        .select(
            col("category"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("order_count"),
            col("total_quantity"),
            col("total_revenue"),
        )
    )

    aggregates_query = (
        aggregates.writeStream
        .foreachBatch(upsert_aggregates_batch)
        .outputMode("update")
        .option("checkpointLocation", AGGREGATES_CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    orders_query = (
        orders_detail.writeStream
        .foreachBatch(upsert_orders_batch)
        .outputMode("append")
        .option("checkpointLocation", ORDERS_CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
