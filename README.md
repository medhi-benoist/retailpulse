# RetailPulse

Plateforme distribuée pédagogique de traitement des données e-commerce en
quasi-temps réel — Master 2 Data, Sup de Vinci, module Données distribuées.

> Projet normalement réalisé en binôme ; réalisé ici en solo.

**Rapport de projet (synthèse finale) : [RAPPORT.md](RAPPORT.md).**
Journal de bord détaillé (statut par étape, tests, limites connues) :
[PROJET_RETAILPULSE.md](PROJET_RETAILPULSE.md). Déploiement Kubernetes :
[k8s/README.md](k8s/README.md).

## Problématique

Construire une chaîne de données distribuée, depuis une source externe (API
DummyJSON) jusqu'à des indicateurs consultables, en maîtrisant la qualité des
données, les doublons, la cohérence, la persistance et la reprise après incident.

## Architecture

```
DummyJSON (products, users)
      │
      ▼
collector.py ──────────► retail-products, retail-customers (Kafka)
      │                           │
      │                           ▼
      │                 reference_loader.py ──► products, customers (PostgreSQL)
      ▼
order_simulator.py ─────► retail-orders, retail-order-events (Kafka)
                                  │
                                  ▼
streaming/streaming_job.py (Spark Structured Streaming)
  - jointure stream-stream orders <-> order-events (sur order_id, watermark 10 min)
  - enrichissement avec le catalogue produits
  - filtre PAYMENT_COMPLETED uniquement pour le CA, dedup par event_id
  - agrégation par catégorie, fenêtres de 5 minutes
                                  │
                      ┌───────────┴───────────┐
                      ▼                       ▼
         PostgreSQL : sales_aggregates   PostgreSQL : orders
                                  │
                                  ▼
                   dashboard/app.py (Streamlit, port 8501)
```

## Démarrage rapide (Docker Compose)

Prérequis : Docker Engine + plugin Docker Compose.

```bash
cp .env.example .env
docker compose up -d kafka postgres
docker compose build
docker compose run --rm collector
docker compose run --rm reference-loader
docker compose up -d order-simulator spark dashboard
```

Tableau de bord : http://localhost:8501

## Composants

| Composant | Fichier | Rôle |
|---|---|---|
| Collecteur | `collector.py` | DummyJSON → Kafka (`retail-products`, `retail-customers`) |
| Reference Loader | `reference_loader.py` | Kafka → PostgreSQL (`products`, `customers`), upsert |
| Producteur | `order_simulator.py` | Simulation commandes/paiements → Kafka |
| Traitement | `streaming/streaming_job.py` | Spark Structured Streaming : filtrage, dédup, jointure, agrégation |
| Persistance | `postgres/init.sql` | Schéma PostgreSQL |
| Tableau de bord | `dashboard/app.py` | Streamlit, indicateurs quasi temps réel |
| Déploiement | `k8s/` | Manifestes Kubernetes |

Le TP Kafka de base (`producer.py`/`consumer.py`, topic `sales-events`) reste
présent mais n'est pas branché sur le pipeline RetailPulse — voir
[docs/tp-kafka-base.md](docs/tp-kafka-base.md) pour ses instructions d'origine.

## Kubernetes

Voir [k8s/README.md](k8s/README.md) pour l'ordre de déploiement complet.

## Tests et limites connues

Voir [PROJET_RETAILPULSE.md](PROJET_RETAILPULSE.md) — tableau de tests de
résilience (doublon d'événement, PostgreSQL indisponible, événement tardif,
etc.) et limites assumées, à jour.

## Consignes respectées

- Aucun secret versionné (`.env` ignoré par Git, `.env.example` fourni).
- Identifiants de démonstration uniquement (PostgreSQL local, non exposé).

## Contributions

Projet réalisé en solo (voir note en tête de fichier).
