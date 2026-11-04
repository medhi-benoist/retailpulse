# RetailPulse — Journal de bord du projet

Documentation vivante, mise à jour à chaque étape. Complète le [README.md](README.md)
(qui documente le TP Kafka de base) en couvrant l'ensemble du pipeline RetailPulse
construit par-dessus. Référence : `../../RetailPulse_Cahier_des_charges_Master2_Sup_de_Vinci.pdf`.

## Avancement par rapport à la démarche recommandée (cahier des charges, section 16)

| # | Étape | Statut |
|---|---|---|
| 1 | Cadrage et conception | ✅ |
| 2 | Exploration de DummyJSON | ✅ |
| 3 | Référentiels (collecteur → Kafka → PostgreSQL) | ✅ |
| 4 | Kafka KRaft (topics, partitions, clés) | ✅ |
| 5 | Simulation commerciale (producteur) | ✅ |
| 6 | Spark Structured Streaming | ✅ fonctionnel et testé ; reprise à froid validée, reprise à chaud limitée (voir ci-dessous) |
| 7 | Persistance PostgreSQL | ✅ schéma, upsert agrégats, table `orders` alimentée |
| 8 | Tableau de bord | ✅ Streamlit fonctionnel (`dashboard/`) |
| 9 | Docker / Kubernetes | ✅ Docker complet ; déployé et vérifié sur Kubernetes (`docker-desktop`), tous les pods opérationnels |
| 10 | Validation et soutenance | ✅ Tous les scénarios de tests réalisés (y compris « pod indisponible ») ; mesures de performance faites ; support de soutenance restant à préparer |

## Architecture réellement construite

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
  - enrichissement avec le catalogue produits (lecture batch de retail-products)
  - filtre PAYMENT_COMPLETED uniquement pour le CA
  - dedup par event_id, agrégation par catégorie, fenêtres de 5 minutes
                                  │
                      ┌───────────┴───────────┐
                      ▼                       ▼
         PostgreSQL : sales_aggregates   PostgreSQL : orders
         (upsert ON CONFLICT)            (upsert ON CONFLICT, status='PAID')
                                  │
                                  ▼
                   dashboard/app.py (Streamlit, port 8501)
```

## Composants

### `collector.py`
Appelle DummyJSON (`/products`, `/users`) via les URL du `.env`, normalise les champs
utiles au modèle relationnel, publie dans `retail-products` / `retail-customers`.
Retry + détection de réponse incomplète (total vs reçu). Testé : 194 produits,
208 clients publiés avec succès.

### `reference_loader.py`
Lit `retail-products`/`retail-customers` depuis le début et upsert dans les tables
PostgreSQL `products`/`customers` (`ON CONFLICT DO UPDATE`). Rejouable sans
doublons. Testé : 194 produits + 208 clients upsertés.

### `order_simulator.py`
Charge `retail-products`/`retail-customers` **depuis Kafka** en mémoire (choix
d'architecture explicitement permis par le cahier des charges : « se connecter à
PostgreSQL... ou utiliser les référentiels disponibles selon l'architecture
retenue »). Génère en boucle `ORDER_CREATED` (1 produit, quantité 1-5) puis son
paiement (`PAYMENT_COMPLETED` 85% / `PAYMENT_FAILED` 10% / `ORDER_CANCELLED` 5%,
réglable via `.env`). Clé Kafka = `order_id`. Arrêt propre sur SIGINT/SIGTERM
(flush + comptage des commandes générées). Testé avec succès.

### `postgres/init.sql`
Schéma complet section 9 du cahier des charges : `products`, `customers`, `orders`,
`sales_aggregates` (avec `UNIQUE(category, window_start, window_end)` pour l'upsert),
index sur `orders.customer_id`/`created_at`, `products.category`,
`sales_aggregates.window_start`/`category`.

### `streaming/streaming_job.py`
Pipeline Spark Structured Streaming complet, deux requêtes en parallèle :
1. Lit `retail-orders` (filtre `ORDER_CREATED`) et `retail-order-events` (filtre
   `PAYMENT_COMPLETED` uniquement — règle de chiffre d'affaires du cahier des charges).
2. Déduplique les paiements par `event_id` (`dropDuplicatesWithinWatermark`).
3. Jointure stream-stream des deux flux sur `order_id`, bornée dans le temps
   (watermark 10 min des deux côtés, requis par Spark pour les jointures stream-stream).
4. Enrichit avec le catalogue produits (`retail-products`, lu en **batch** au
   démarrage — limite connue : un nouveau produit ajouté après coup ne sera pris
   en compte qu'au prochain redémarrage du job).
5. Agrège par catégorie sur des fenêtres de 5 minutes → upsert `sales_aggregates`.
6. En parallèle, upsert le détail de chaque commande payée → table `orders`
   (`status='PAID'` ; limite assumée : les commandes en attente/échouées/annulées
   n'y apparaissent pas pour l'instant).
7. Les deux upserts passent par `foreachBatch` + `psycopg2`
   (`INSERT ... ON CONFLICT DO UPDATE`), idempotents.
8. Checkpoint persistant sur un **volume Docker nommé** (`spark_checkpoints`),
   pas un bind-mount Windows.

**Config notable** : `spark.sql.shuffle.partitions` réduit à 4 (défaut Spark = 200,
largement surdimensionné pour ce volume pédagogique).

## Infrastructure (`docker-compose.yml`)

| Service | Image | Rôle |
|---|---|---|
| `kafka` | `apache/kafka:4.0.0` | Broker KRaft, 3 partitions par topic |
| `collector` | build local | Job one-shot DummyJSON → Kafka |
| `reference-loader` | build local | Job one-shot Kafka → PostgreSQL (référentiels) |
| `order-simulator` | build local | Simulation continue commandes/paiements |
| `postgres` | `postgres:16-alpine` | Persistance, schéma auto-initialisé |
| `spark` | `quay.io/jupyter/pyspark-notebook` | Spark 4.2.0, job streaming |
| `dashboard` | build local (`dashboard/`) | Streamlit, port 8501 |

`consumer`/`producer` restent le TP Kafka de base (non branchés sur le pipeline RetailPulse).

## Kubernetes (`k8s/`)

**Déployé et vérifié sur deux clusters distincts**, pour la portabilité :
Kubernetes intégré à Docker Desktop (cluster `docker-desktop`, nœud
`desktop-control-plane` — implémentation interne de type `kind`) **et**
minikube (pilote Docker, cluster `minikube`). Mêmes manifestes, même ordre
d'application sur les deux. Voir [`k8s/README.md`](k8s/README.md) et
[`RAPPORT.md`](RAPPORT.md#8-déploiement-kubernetes) (section 8, captures
d'écran des deux clusters).

Installation minikube : `winget install -e --id Kubernetes.minikube`, puis
`minikube start --driver=docker`. Les images locales doivent être chargées
explicitement (`minikube image load <image>`), minikube ayant son propre
magasin d'images séparé du démon Docker de l'hôte — contrairement au
Kubernetes de Docker Desktop qui partage directement le même magasin.

### État du déploiement

| Ressource | Statut constaté |
|---|---|
| `kafka-0` (StatefulSet) | ✅ Running, PVC liée (1Gi) |
| `postgres-0` (StatefulSet) | ✅ Running, PVC liée (1Gi) |
| Job `collector` | ✅ Complete — 194 produits + 208 clients publiés dans Kafka |
| Job `reference-loader` | ✅ Complete après 1 retry (premier essai en échec transitoire : coordinateur Kafka pas encore élu juste après le démarrage du broker — comportement normal, le `backoffLimit` du Job a géré la reprise automatiquement) |
| `order-simulator` (Deployment) | ✅ Running, génère des commandes |
| `spark` (Deployment) | ✅ Running, **pipeline complet vérifié en base** : `[orders batch 0] 282 ligne(s)`, `[aggregates batch 0] 55 ligne(s)` → confirmé via `psql` dans le cluster (`orders` : 282 lignes, `sales_aggregates` : 55 lignes, 1 626 527,97 € de CA). Démarrage lent (~5 min) : `quay.io/jupyter/pyspark-notebook` doit être importé dans le containerd interne du nœud `kind`, séparé du cache Docker habituel |
| `dashboard` (Deployment + Service NodePort) | ✅ Running, healthcheck HTTP OK |

### Accès au dashboard — limite réseau NodePort découverte

Le Service `dashboard` est bien de type `NodePort` (port 30851) comme demandé
par le cahier des charges, et **fonctionne correctement à l'intérieur du
cluster** (`curl http://dashboard:8501` depuis un autre pod → `200`). En
revanche, **le NodePort n'est pas routé vers `localhost` depuis Windows** sur
ce cluster — limite du type d'implémentation Kubernetes de Docker Desktop
constatée ici (nœud nommé `desktop-control-plane`, schéma typique d'un
cluster `kind` : les NodePort d'un cluster `kind` ne sont exposés sur l'hôte
que si le cluster a été créé avec un mapping de port explicite, ce que
l'intégration Docker Desktop ne fait pas automatiquement pour les Services
applicatifs).

**Contournement utilisé et documenté** : `kubectl -n retailpulse port-forward
svc/dashboard 8502:8501`, accès ensuite sur `http://localhost:8502` — testé,
fonctionne (`200`). Pour un vrai cluster multi-nœuds (cloud ou on-prem), le
NodePort fonctionnerait nativement sans ce contournement ; c'est une
particularité de cet environnement de développement local, pas du manifeste
lui-même.

### Test de résilience « pod indisponible »

```bash
kubectl -n retailpulse delete pod -l app=order-simulator
```

Résultat : le pod supprimé (`order-simulator-...-9tvms`) a été remplacé par
un nouveau pod (`order-simulator-...-94ckt`) **en moins de 5 secondes**,
`1/1 Running` immédiatement. Logs confirmés : le nouveau pod a rechargé ses
référentiels depuis Kafka et repris la génération de commandes normalement —
aucune intervention manuelle nécessaire, comportement du contrôleur
Deployment conforme à l'attendu du cahier des charges.

| Ressource | Fichier | Détail |
|---|---|---|
| Namespace | `namespace/namespace.yaml` | `retailpulse` |
| ConfigMap / Secret | `config/` | Config non sensible + identifiants PostgreSQL (démo) |
| Kafka | `kafka/kafka.yaml` | StatefulSet 1 réplique, KRaft, PVC 1Gi, service headless |
| PostgreSQL | `postgres/postgres.yaml` | StatefulSet, PVC 1Gi, init SQL monté via ConfigMap (généré depuis `postgres/init.sql`) |
| Collecteur | `collector/job.yaml` | Job one-shot |
| Reference Loader | `reference-loader/job.yaml` | Job one-shot (après le collecteur) |
| Producteur | `order-simulator/deployment.yaml` | Deployment 1 réplique |
| Spark | `spark/deployment.yaml` | Deployment, PVC checkpoint 1Gi, script monté via ConfigMap (généré depuis `streaming/streaming_job.py`), `fsGroup: 100` pour la propriété du volume |
| Dashboard | `dashboard/deployment.yaml` | Deployment + Service NodePort (30851), probes readiness/liveness HTTP |

Les ConfigMaps `postgres-init-sql` et `spark-streaming-job` sont générées avec
`kubectl create configmap ... --from-file=... --dry-run=client -o yaml` à partir
des fichiers réels (pas de copie manuelle, pas de divergence possible).

## Tests réalisés (section 13 du cahier des charges)

| Scénario (cahier des charges) | Manipulation | Résultat |
|---|---|---|
| Flux nominal | Collecte + producteur + Spark | ✅ Messages circulent, agrégats visibles dans PostgreSQL |
| Collecte DummyJSON → Kafka | `collector.py` | ✅ 194 produits + 208 clients, 0 invalide |
| Référentiels Kafka → PostgreSQL | `reference_loader.py` | ✅ 194 produits + 208 clients upsertés |
| Simulation commandes → Kafka | `order_simulator.py` | ✅ Génération continue, arrêt propre vérifié (SIGTERM) |
| Paiement échoué | `PAYMENT_FAILED`/`ORDER_CANCELLED` générés par le simulateur (10%/5%) | ✅ Filtrés en amont de la jointure Spark, n'augmentent jamais `sales_aggregates` |
| **Doublon (`event_id` rejoué)** | Publié manuellement le même `event_id` de paiement 2 fois (2 commandes de test distinctes) | ✅ **Confirmé en base** : `order_count=1` et non 2 dans les deux cas (`dropDuplicatesWithinWatermark`) — voir détail ci-dessous |
| **PostgreSQL indisponible** | `docker stop postgres-demo`, attente, `docker start` | ✅ Connexion échoue proprement (`OperationalError`), dashboard conçu pour l'intercepter et se reconnecter (`st.cache_resource.clear()`) ; au redémarrage, reconnexion réussie, **0 perte de données** (189 commandes retrouvées) |
| Reprise Spark (checkpoint vidé) | Arrêt puis relance avec volume de checkpoint vide | ✅ Recalcul complet correct et idempotent, rapide (~20s) |
| Reprise Spark (checkpoint conservé) | Arrêt puis relance sans vider le checkpoint | 🟡 Limite connue, voir ci-dessous |
| **Pod indisponible** | `kubectl delete pod` sur `order-simulator` (Kubernetes) | ✅ Nouveau pod recréé en < 5s, service repris automatiquement (référentiels rechargés, commandes générées) — voir section Kubernetes |
| **Événement tardif** | Publié une commande+paiement avec `event_timestamp` à -2h, après avoir laissé le watermark avancer près de l'heure courante | ✅ **Rejeté silencieusement** : 0 ligne dans `orders` et `sales_aggregates` pour cette commande (watermark 10 min dépassé) — comportement attendu et documenté |
| Spark : pipeline complet → PostgreSQL | — | ✅ `sales_aggregates` + `orders` alimentées en parallèle, FK valides |
| Dashboard | — | ✅ Démarre, répond HTTP 200, affiche les KPI/graphiques à partir des données réelles |

### Détail du test de déduplication

Deux commandes de test publiées manuellement (hors simulateur), chacune avec son
`event_id` de paiement publié **deux fois d'affilée** avant le démarrage de Spark :

```sql
SELECT category, window_start, order_count, total_revenue
FROM sales_aggregates WHERE category='beauty' ORDER BY window_start;

   category   |      window_start      | order_count | total_revenue
   beauty     | 2026-11-02 15:10:00+00 |      1      |     999.99
   beauty     | 2026-11-02 15:15:00+00 |      1      |     999.99
```

`order_count=1` dans les deux fenêtres malgré le paiement publié deux fois chacune :
la déduplication par `event_id` fonctionne.

### Bug trouvé et corrigé pendant les tests

Le premier essai de ce test utilisait un `order_id` au format `"test-dup-<uuid>"`
au lieu d'un UUID pur. La table `orders.order_id` est typée `UUID` : l'insertion a
levé `psycopg2.errors.InvalidTextRepresentation`, et **cette seule ligne invalide
a fait planter tout le job Spark** (`foreachBatch` sans gestion d'erreur →
`StreamingQueryException` → process JVM arrêté). Corrigé dans
`streaming_job.py` (`_upsert_with_isolation`) : l'upsert tente d'abord le batch
complet ; s'il échoue, il rejoue **ligne par ligne** et n'ignore que les lignes
réellement invalides (loguées), sans jamais arrêter la requête de streaming —
conforme à l'exigence du cahier des charges de « tracer ou isoler les messages
invalides ». Re-testé avec succès : `[orders batch 0] 190/191 ligne(s) upsert(s)
apres isolation`, la ligne malformée a été ignorée et loguée, le reste du
pipeline a continué normalement.

## Fiabilité, cohérence et transactions (cahier des charges, section 12)

| Exigence | Où / comment |
|---|---|
| Gestion des erreurs de collecte et de publication | `collector.py` : retry (3 tentatives) sur l'appel DummyJSON, détection de réponse incomplète (`total` vs reçu), producteur Kafka `acks=all` + `enable.idempotence=True` |
| Tracer/isoler les événements invalides | `collector.py` : enregistrements sans champ obligatoire loggés et exclus (ne bloquent pas le reste). `streaming_job.py` : filtre `event_id`/`order_id` non nuls ; upsert PostgreSQL avec isolation ligne par ligne en cas d'erreur (voir bug corrigé ci-dessous) |
| Distinguer `event_id`, `order_id`, identifiants de référentiel | Contrat d'événement respecté partout : `event_id` (dédup), `order_id` (corrélation commande/paiement), `product_id`/`customer_id` (référentiels DummyJSON) — jamais confondus dans le code |
| Événements tardifs et watermark | `WATERMARK_DELAY = "10 minutes"` sur les deux flux (orders, payments) avant la jointure stream-stream ; documenté dans `streaming_job.py`. Test explicite pas encore réalisé (voir Tests) |
| Arrêt propre du producteur, reprise contrôlée | `order_simulator.py` : handler SIGINT/SIGTERM, flush Kafka avant sortie, comptage des commandes générées affiché. Testé. |
| Idempotence du stockage des agrégats | Contrainte `UNIQUE(category, window_start, window_end)` + `ON CONFLICT DO UPDATE` sur `sales_aggregates` ; `ON CONFLICT (order_id) DO UPDATE` sur `orders`. Démontré par la reprise à froid (mêmes totaux après recalcul complet) et par le test de doublon |

## Mesures de performance (cahier des charges, section 14)

Protocole : `order_simulator.py` lancé exactement 60 secondes (paramètre
`PRODUCER_INTERVAL_*_SECONDS` variable entre les deux expériences), arrêt
propre (SIGTERM), lecture du nombre de commandes générées dans les logs,
`docker stats --no-stream` sur `kafka-demo`/`spark-streaming-demo`/`postgres-demo`
pris ~5s avant l'arrêt, latence mesurée sur la dernière commande payée
(différence entre son `event_timestamp` et l'instant où elle devient lisible
dans la table `orders`).

### Expérience A — débit par défaut (intervalle 0,5–2 s)

| Indicateur | Valeur |
|---|---|
| Commandes générées | 51 en 60 s |
| Débit | **0,85 commande/s** (~51/min) |
| CPU Kafka | 4,45 % |
| CPU Spark | 353 % (plusieurs cœurs utilisés par le micro-batching) |
| CPU PostgreSQL | ~0 % |
| RAM Spark | 1,93 GiB |
| RAM Kafka | 953 MiB |
| RAM PostgreSQL | 37,6 MiB |
| Latence observée | < 17 s (commande émise à 12:55:57.83, déjà visible en base à 12:56:14.90) — cohérent avec le déclencheur Spark configuré à 10 s (`trigger(processingTime="10 seconds")`) |

### Expérience B — débit élevé (intervalle 0,02–0,05 s)

| Indicateur | Valeur |
|---|---|
| Commandes générées | 1698 en 60 s |
| Débit | **28,3 commandes/s** (~1698/min) — **×33 par rapport à l'expérience A** |
| CPU Kafka | 10,90 % |
| CPU Spark | 35,44 % (instantané, voir note ci-dessous) |
| CPU PostgreSQL | ~0 % |
| RAM Spark | 1,99 GiB |
| RAM Kafka | 955 MiB |
| RAM PostgreSQL | 38,7 MiB |
| Latence observée | < 16,2 s (commande émise à 12:57:32.96, déjà visible en base à 12:57:48.32) |

### Interprétation

- **Débit** : le pipeline absorbe un débit de production ×33 (0,85 → 28,3
  commandes/s) sans erreur ni rejet, Kafka et PostgreSQL restant très peu
  sollicités dans les deux cas (CPU Kafka 4,45 % → 10,9 %, PostgreSQL ~0 %
  dans les deux cas). Le goulot d'étranglement se situe côté traitement Spark
  (jointure stream-stream + double upsert PostgreSQL par micro-batch), pas
  côté transport ou stockage.
- **CPU Spark, note de méthode** : `docker stats` est un instantané, pas une
  moyenne sur 60 s — le relevé de l'expérience A (353 %) a été pris alors que
  Spark terminait de rattraper le retard initial après un redémarrage à
  froid, pendant que celui de l'expérience B (35 %) a capté un intervalle
  plus calme entre deux déclenchements. Une mesure plus rigoureuse
  utiliserait `docker stats` en continu (streaming, pas `--no-stream`) sur
  toute la fenêtre et calculerait une moyenne — limite assumée de ce protocole.
- **Latence** : stable en ordre de grandeur entre les deux expériences
  (~16-17 s), dominée par l'intervalle de déclenchement Spark configuré à
  10 s (`trigger(processingTime="10 seconds")`) plutôt que par le débit de
  production lui-même à ces niveaux de charge — réduire ce trigger
  rapprocherait la latence du temps réel au prix d'une charge CPU plus
  constante sur Spark.

## Limites connues (à exposer en soutenance)

- **Reprise à chaud de Spark lente/bloquante.** Redémarrer le job avec un
  checkpoint **non vide** reste bloqué (CPU quasi nul, I/O inactif) sur cet
  environnement Docker Desktop / WSL2, y compris après avoir déplacé le
  checkpoint sur un volume Docker natif (donc pas un problème de bind-mount
  Windows) et corrigé la propriété du volume (`jovyan`, uid 1000). Le
  redémarrage à **froid** (checkpoint vidé) fonctionne et est rapide (~20s) et
  produit un résultat strictement correct (upsert idempotent démontré, mêmes
  totaux retrouvés). Cause racine non identifiée avec certitude — probablement
  liée à la restauration du state store Spark (`HDFSBackedStateStoreProvider`)
  pour la jointure stream-stream, potentiellement amplifiée par les deux
  requêtes de streaming concurrentes. À ré-investiguer si le temps le permet
  (pistes : RocksDB state store backend, réduire encore le nombre de
  partitions, tester sur une machine Linux native).
- Catalogue produits chargé une seule fois en batch par le job Spark (pas de
  rafraîchissement à chaud).
- `order_simulator.py` lit les référentiels depuis Kafka et non depuis
  PostgreSQL — choix explicitement permis par le cahier des charges (6.3).
- Table `orders` n'est alimentée que pour les commandes payées avec succès
  (`PAYMENT_COMPLETED`) ; pas de suivi des commandes en attente/échouées/annulées.
- Dashboard : « commandes payées » = nombre de lignes dans `orders` (donc
  déjà filtré sur succès par construction, cf. point précédent).

## Prochaines étapes

1. **Déployer sur Kubernetes dès le cluster disponible** (`k8s/README.md`) —
   seul point bloquant restant, en attente de l'activation de Kubernetes
   dans Docker Desktop (Settings → Kubernetes → Enable Kubernetes).
2. Test « pod indisponible » (`kubectl delete pod`) une fois le cluster en place.
3. Éventuellement : repartir sur la reprise à chaud de Spark si le temps le
   permet (cause non confirmée avec certitude — voir Limites connues).
4. Support de soutenance (slides/démo live).

### Fait depuis la dernière mise à jour

- Dépôt Git initialisé (commit initial propre, `.env` exclu).
- Test « doublon d'event_id » : confirmé (`order_count=1`).
- Bug trouvé et corrigé : ligne malformée crashait tout le job Spark →
  isolation ligne par ligne.
- Test « PostgreSQL indisponible » : confirmé (reconnexion auto, 0 perte).
- Test « événement tardif » : confirmé (rejet silencieux par le watermark).
- Mesures de performance : 2 expériences réalisées (débit ×33, 0,85 → 28,3
  commandes/s), goulot d'étranglement identifié côté traitement Spark.
