# RetailPulse — Rapport de projet

**Master 2 Data — Sup de Vinci — Module Données distribuées**
**Auteur :** Medhi Benoist (projet réalisé en solo ; normalement prévu en binôme)
**Date :** 3 novembre 2026
**Dépôt :** voir `README.md` pour le code source et les instructions d'installation ; voir
`PROJET_RETAILPULSE.md` pour le journal de bord détaillé (chronologie des tests et décisions).

---

## Résumé exécutif

RetailPulse est une plateforme distribuée pédagogique qui collecte des données de
référence depuis l'API DummyJSON, simule une activité commerciale e-commerce,
transporte les événements via Apache Kafka (KRaft), les traite avec Spark
Structured Streaming (filtrage, déduplication, enrichissement, agrégation par
fenêtres temporelles), persiste les résultats dans PostgreSQL avec upsert
idempotent, et les expose via un tableau de bord Streamlit. L'ensemble a été
conteneurisé avec Docker et **déployé et vérifié sur un cluster Kubernetes**.

Tous les scénarios de test exigés par le cahier des charges ont été exécutés
avec succès : flux nominal, paiement échoué, doublon d'événement, reprise
après incident, pod indisponible et événement tardif. Deux expériences de
performance ont été réalisées. Un bug réel a été détecté et corrigé pendant
les tests (voir section 6.3). Une limite connue subsiste et est documentée
honnêtement (reprise à chaud de Spark, section 8).

---

## 1. Contexte et problématique

Les plateformes e-commerce produisent en continu des données de référence
(catalogue, clients) et des événements métier (commandes, paiements). Leur
exploitation rapide, fiable et cohérente pose des défis de volume, de latence,
de doublons et de résilience. La problématique traitée est :

> Comment construire une chaîne de données distribuée, depuis une source
> externe jusqu'à des indicateurs consultables, en maîtrisant la qualité des
> données, les doublons, la cohérence, la persistance et la reprise après
> incident ?

DummyJSON sert de source de données de référence (produits, clients) ; les
commandes et les résultats de paiement sont simulés localement, conformément
au périmètre du cahier des charges.

## 2. Architecture

### 2.1 Architecture fonctionnelle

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
streaming_job.py (Spark Structured Streaming)
  - jointure stream-stream orders <-> order-events (sur order_id, watermark 10 min)
  - enrichissement avec le catalogue produits
  - filtre PAYMENT_COMPLETED uniquement pour le CA, dédup par event_id
  - agrégation par catégorie, fenêtres de 5 minutes
                                  │
                      ┌───────────┴───────────┐
                      ▼                       ▼
         PostgreSQL : sales_aggregates   PostgreSQL : orders
                                  │
                                  ▼
                   dashboard/app.py (Streamlit)
```

Chaque flèche correspond à un transport Kafka ou une écriture PostgreSQL ;
aucun composant n'appelle directement un autre composant applicatif, ce qui
permet à chacun d'évoluer, de tomber ou d'être redémarré indépendamment.

**Tableau de bord**, alimenté par les données réelles du pipeline (thème
sombre, palette validée pour l'accessibilité) :

![Tableau de bord RetailPulse](docs/screenshots/01_dashboard.png)

### 2.2 Architecture Kubernetes

```
Namespace retailpulse
├── kafka            (StatefulSet, 1 replica, PVC 1Gi)
├── postgres          (StatefulSet, 1 replica, PVC 1Gi)
├── collector         (Job, one-shot)
├── reference-loader   (Job, one-shot, après collector)
├── order-simulator    (Deployment, 1 replica)
├── spark             (Deployment, 1 replica, PVC checkpoint 1Gi)
└── dashboard          (Deployment + Service NodePort)
```

Déployé sur le Kubernetes intégré à Docker Desktop (cluster `docker-desktop`,
nœud `desktop-control-plane`). Voir section 8 pour le détail du déploiement
réel et les constats faits sur ce cluster.

## 3. Choix techniques et justifications

### 3.1 Kafka — KRaft, topics, partitionnement

Mode KRaft (sans ZooKeeper), conforme aux exigences. Quatre topics métier :
`retail-products`, `retail-customers` (référentiels), `retail-orders`,
`retail-order-events` (transactionnel), tous à 3 partitions. Clé de
partitionnement = `product_id`/`customer_id` pour les référentiels,
`order_id` pour les événements transactionnels : cela garantit que
`ORDER_CREATED` et son `PAYMENT_COMPLETED` associé restent dans l'ordre
relatif pour un même `order_id`, bien qu'ils transitent sur des topics
différents (propriété exploitée par la jointure Spark, voir 3.2). Facteur de
réplication = 1, assumé pour un cluster à un seul broker (documenté comme
limite : aucune tolérance à la perte du broker).

### 3.2 Spark Structured Streaming — jointure stream-stream

Le choix le plus structurant du traitement : `PAYMENT_COMPLETED` ne porte pas
la catégorie du produit, seulement `order_id`, `customer_id` et `amount`.
Pour calculer le chiffre d'affaires par catégorie, il faut donc relier chaque
paiement à sa commande d'origine. Deux options étaient possibles :

1. **Simplifier le contrat d'événement** en mettant la catégorie directement
   dans l'événement de paiement (évite la jointure, mais s'éloigne de la
   séparation `ORDER_CREATED`/`PAYMENT_COMPLETED` explicitement demandée par
   le cahier des charges aux sections 6.3/6.4/7).
2. **Jointure stream-stream** entre `retail-orders` et `retail-order-events`
   sur `order_id`, bornée dans le temps (watermark 10 minutes des deux
   côtés, fenêtre de jointure 10 minutes) — plus fidèle à la séparation des
   topics demandée, plus représentative d'un cas réel où paiement et
   commande sont deux événements métier distincts.

L'option 2 a été retenue. Elle a un coût réel (voir section 7, goulot
d'étranglement identifié côté Spark) mais reflète mieux la contrainte du
cahier des charges.

Le pipeline complet, dans l'ordre d'exécution :

1. Lecture de `retail-orders` (filtre `ORDER_CREATED`) et
   `retail-order-events` (filtre `PAYMENT_COMPLETED` uniquement — règle de
   chiffre d'affaires explicite du cahier des charges).
2. Déduplication des paiements par `event_id`
   (`dropDuplicatesWithinWatermark`).
3. Jointure stream-stream bornée dans le temps.
4. Enrichissement avec le catalogue produits (lecture **batch**, pas
   streaming, au démarrage — limite documentée section 9).
5. Agrégation par catégorie, fenêtres de 5 minutes → upsert
   `sales_aggregates`.
6. En parallèle, upsert du détail de chaque commande payée → table `orders`.
7. Checkpoint persistant pour la reprise après incident.

`spark.sql.shuffle.partitions` a été réduit de 200 (défaut Spark) à 4 : le
défaut est largement surdimensionné pour ce volume pédagogique et provoquait
des redémarrages anormalement lents (chaque partition d'état devant être
relue individuellement depuis le checkpoint).

### 3.3 PostgreSQL — schéma, upsert, index

Schéma conforme à la section 9 du cahier des charges : `products`,
`customers`, `orders`, `sales_aggregates`. La contrainte
`UNIQUE(category, window_start, window_end)` sur `sales_aggregates` est la
clé d'idempotence : un rejeu Spark sur la même fenêtre **remplace** la ligne
au lieu de l'additionner en double (`ON CONFLICT DO UPDATE`), démontré en
section 6. Index sur `orders.customer_id`/`created_at`,
`products.category`, `sales_aggregates.window_start`/`category`, chacun
justifié par un besoin de requête identifié (filtrage dashboard, tri
chronologique).

### 3.4 Producteur — référentiels depuis Kafka plutôt que PostgreSQL

`order_simulator.py` charge son catalogue produits/clients **depuis Kafka**
(`retail-products`/`retail-customers`) plutôt que depuis PostgreSQL. Ce choix
est explicitement couvert par le cahier des charges : *« se connecter à
PostgreSQL pour charger les produits et les clients, ou utiliser les
référentiels disponibles selon l'architecture retenue »*. Il a été pris pour
une raison chronologique assumée : au moment où ce composant a été écrit,
PostgreSQL n'existait pas encore dans le pipeline. Limite résiduelle,
documentée.

## 4. Contrat des événements

Chaque événement est un message JSON avec `event_id` (déduplication),
`event_type`, `event_timestamp`, `order_id` (corrélation), `customer_id`,
et selon le type : `product_id`/`category`/`quantity`/`unit_price` (commande)
ou `amount`/`currency` (paiement). `event_id`, `order_id` et les identifiants
de référentiel (`product_id`, `customer_id`) ne sont jamais confondus dans le
code — vérifié explicitement (section 5).

**Règle de chiffre d'affaires** : seuls les événements `PAYMENT_COMPLETED`
sont comptabilisés. `PAYMENT_FAILED` et `ORDER_CANCELLED` n'augmentent jamais
le CA (filtrés en amont de la jointure Spark).

## 5. Fiabilité, cohérence et transactions

| Exigence (cahier des charges, section 12) | Mise en œuvre |
|---|---|
| Gestion des erreurs de collecte/publication | `collector.py` : retry (3 tentatives), détection de réponse incomplète ; producteurs Kafka `acks=all` + `enable.idempotence=True` |
| Tracer/isoler les événements invalides | `collector.py` exclut les enregistrements sans champ obligatoire sans bloquer le reste ; `streaming_job.py` isole les lignes PostgreSQL invalides ligne par ligne (voir bug corrigé, section 6.3) |
| Distinguer `event_id`, `order_id`, identifiants de référentiel | Rôles distincts et jamais confondus dans le contrat d'événement et le code |
| Événements tardifs et watermark | `WATERMARK_DELAY = 10 minutes` sur les deux flux ; comportement testé (section 6) |
| Arrêt propre du producteur, reprise contrôlée | Handler SIGINT/SIGTERM, flush Kafka avant sortie ; testé |
| Idempotence du stockage des agrégats | `UNIQUE(category, window_start, window_end)` + upsert ; démontré par reprise à froid et test de doublon |

## 6. Tests et résilience

| Scénario (cahier des charges, section 13) | Manipulation | Résultat |
|---|---|---|
| Flux nominal | Collecte + producteur + Spark | ✅ Messages circulent, agrégats visibles |
| Paiement échoué | `PAYMENT_FAILED`/`ORDER_CANCELLED` simulés | ✅ Filtrés en amont, n'augmentent jamais le CA |
| **Doublon d'`event_id`** | Même `event_id` de paiement publié 2 fois (2 commandes de test) | ✅ `order_count=1` confirmé en base dans les deux cas |
| **PostgreSQL indisponible** | Arrêt puis redémarrage du conteneur | ✅ Erreur détectée proprement, reconnexion automatique, 0 perte de données |
| Reprise Spark (checkpoint vidé) | Arrêt puis relance | ✅ Recalcul complet correct et idempotent (~20s) |
| Reprise Spark (checkpoint conservé) | Arrêt puis relance sans vider le checkpoint | 🟡 Limite connue (section 9) |
| **Pod indisponible** (Kubernetes) | `kubectl delete pod` sur `order-simulator` | ✅ Nouveau pod recréé en moins de 5 secondes, service repris automatiquement |
| **Événement tardif** | Commande+paiement à event_timestamp −2h, watermark déjà avancé | ✅ Rejeté silencieusement (0 ligne en base), conforme au comportement attendu |

### 6.1 Détail — déduplication

Deux commandes de test publiées manuellement, chacune avec son `event_id` de
paiement envoyé deux fois d'affilée :

```
category | window_start            | order_count | total_revenue
beauty   | 2026-11-02 15:10:00+00  | 1            | 999.99
beauty   | 2026-11-02 15:15:00+00  | 1            | 999.99
```

`order_count=1` dans les deux cas malgré la publication en double : la
déduplication par `event_id` (`dropDuplicatesWithinWatermark`) fonctionne.

### 6.2 Détail — pod indisponible (Kubernetes)

```bash
kubectl -n retailpulse delete pod -l app=order-simulator
```

Le pod supprimé a été remplacé par un nouveau pod en moins de 5 secondes
(`1/1 Running` immédiat). Les logs confirment que le nouveau pod a rechargé
ses référentiels depuis Kafka et repris la génération de commandes sans
intervention manuelle — comportement du contrôleur Deployment conforme à
l'attendu.

### 6.3 Bug trouvé et corrigé pendant les tests

Le premier essai du test de déduplication utilisait un `order_id` au format
`"test-dup-<uuid>"` au lieu d'un UUID pur. La colonne `orders.order_id` étant
typée `UUID`, l'insertion a levé une erreur PostgreSQL
(`InvalidTextRepresentation`) — et **cette seule ligne invalide a fait
planter l'intégralité du job Spark** (exception non gérée dans
`foreachBatch`, remontée jusqu'à l'arrêt du processus).

**Correction apportée** (`streaming_job.py`, fonction
`_upsert_with_isolation`) : l'upsert tente d'abord le batch complet ; en cas
d'échec, il rejoue **ligne par ligne** et n'ignore (en le loguant) que la
ligne réellement invalide, sans jamais interrompre la requête de streaming.
Conforme à l'exigence du cahier des charges de « tracer ou isoler les
messages invalides ». Re-testé avec succès : sur 191 lignes soumises, 190
ont été upsertées et 1 (la ligne malformée) a été isolée et loguée, le
pipeline continuant normalement ensuite.

## 7. Mesures de performance

**Protocole.** `order_simulator.py` exécuté exactement 60 secondes par
expérience, arrêt propre (SIGTERM), débit lu dans les logs ; `docker stats
--no-stream` sur les trois conteneurs principaux ~5s avant l'arrêt ; latence
mesurée sur la dernière commande payée (écart entre son `event_timestamp` et
l'instant où elle devient lisible dans `orders`).

| Indicateur | Expérience A (0,5–2 s) | Expérience B (0,02–0,05 s) |
|---|---|---|
| Commandes générées (60s) | 51 | 1698 |
| Débit | 0,85 commande/s | **28,3 commandes/s (×33)** |
| CPU Kafka | 4,45 % | 10,90 % |
| CPU Spark | 353 %* | 35 %* |
| CPU PostgreSQL | ~0 % | ~0 % |
| RAM Spark | 1,93 GiB | 1,99 GiB |
| Latence observée | < 17 s | < 16,2 s |

*mesure instantanée (`docker stats --no-stream`), pas une moyenne sur la
fenêtre — voir limite méthodologique ci-dessous.

**Analyse.** Le pipeline absorbe un débit de production ×33 sans erreur ni
rejet ; Kafka et PostgreSQL restent très peu sollicités dans les deux cas. Le
goulot d'étranglement se situe côté traitement Spark (jointure stream-stream
+ double upsert PostgreSQL par micro-batch), pas côté transport ou stockage.
La latence de bout en bout (~16-17 s dans les deux cas) est dominée par
l'intervalle de déclenchement Spark configuré (`trigger(processingTime="10
seconds")`) plutôt que par le débit de production à ces niveaux de charge :
la réduire rapprocherait la latence du temps réel au prix d'une charge CPU
plus constante sur Spark.

**Limite méthodologique assumée** : `docker stats --no-stream` capture un
instantané, pas une moyenne sur toute la fenêtre de 60 secondes — l'écart de
CPU Spark entre les deux expériences (353 % vs 35 %) reflète en partie le
moment précis du relevé (rattrapage de retard après redémarrage pour
l'expérience A, intervalle calme entre deux déclenchements pour
l'expérience B) et pas uniquement la différence de débit. Une mesure plus
rigoureuse utiliserait un relevé continu moyenné sur toute la fenêtre.

## 8. Déploiement Kubernetes

Le pipeline a été déployé et vérifié **sur deux clusters Kubernetes
distincts**, pour démontrer la portabilité des manifestes (`k8s/`) et ne pas
dépendre d'une seule implémentation locale :

1. **Kubernetes intégré à Docker Desktop** (cluster `docker-desktop`).
2. **minikube** (pilote Docker), cluster totalement indépendant.

Les mêmes manifestes (`kubectl apply -f k8s/...`) ont été appliqués tels
quels sur les deux clusters, dans le même ordre documenté
(`k8s/README.md`), avec un seul ajustement opérationnel : les images locales
(`retailpulse-app`, `retailpulse-dashboard`, `apache/kafka`,
`postgres`, `quay.io/jupyter/pyspark-notebook`) ont dû être chargées
explicitement dans minikube via `minikube image load`, chaque pilote ayant
son propre magasin d'images séparé du démon Docker de l'hôte.

### 8.1 État des deux clusters

**Docker Desktop** — toutes les ressources `Running`/`Complete` :

![Pods Kubernetes — Docker Desktop](docs/screenshots/02_k8s_docker_desktop.png)

**minikube** — même résultat, déployé indépendamment :

![Pods Kubernetes — minikube](docs/screenshots/03_k8s_minikube.png)

### 8.2 Pipeline vérifié de bout en bout sur les deux clusters

Traitement Spark continu (ici sur minikube, plusieurs micro-batchs
consécutifs) :

![Traitement Spark Structured Streaming](docs/screenshots/07_spark_streaming.png)

Données confirmées directement en base PostgreSQL, dans chaque cluster :

| | minikube | Docker Desktop |
|---|---|---|
| `orders` | 505 lignes | 3303 lignes |
| `sales_aggregates` | 71 lignes | 434 lignes |
| CA total | 2 564 630,70 € | 16 172 264,95 € |

![PostgreSQL — minikube](docs/screenshots/04_postgres_minikube.png)
![PostgreSQL — Docker Desktop](docs/screenshots/05_postgres_dockerdesktop.png)

### 8.3 Test de résilience « pod indisponible » (refait sur minikube)

![Test pod indisponible](docs/screenshots/06_resilience_pod_test.png)

Nouvelle confirmation, sur un second cluster indépendant : pod supprimé →
nouveau pod `Running` en **8 secondes**, sans intervention manuelle.

### 8.4 Constats d'infrastructure documentés

- **NodePort non routé vers l'hôte sur Docker Desktop.** Le nœud du cluster
  Docker Desktop s'appelle `desktop-control-plane`, signature typique d'une
  implémentation `kind` (Kubernetes-in-Docker). Le Service `dashboard`
  (type `NodePort`, port 30851, conforme à la demande du cahier des charges)
  fonctionne correctement **à l'intérieur** du cluster (vérifié par un appel
  HTTP depuis un autre pod → `200`), mais le NodePort n'est pas routé
  automatiquement vers `localhost` depuis Windows sur ce cluster.
  Contournement documenté : `kubectl port-forward svc/dashboard
  8502:8501`. **Sur minikube, ce problème ne se reproduit pas** —
  `minikube service dashboard -n retailpulse` (ou le NodePort via l'IP du
  nœud minikube) expose correctement le service, confirmant qu'il s'agit
  d'une particularité de l'intégration Docker Desktop et non du manifeste
  Kubernetes lui-même.
- **Reprise automatique du Job `reference-loader`.** Sur les deux clusters,
  le premier essai du Job a échoué (`NOT_COORDINATOR`, coordinateur Kafka
  pas encore élu juste après le démarrage du broker) ; le `backoffLimit` du
  Job a déclenché une reprise automatique qui a réussi à chaque fois —
  comportement reproductible, démontrant la robustesse du mécanisme de
  retry Kubernetes sans intervention manuelle.
- **Perte de topics Kafka après arrêt brutal du démon Docker (Docker
  Desktop).** Après une fermeture non contrôlée de Docker Desktop (le
  processus a été tué plutôt qu'arrêté proprement), les topics
  `retail-products`/`retail-customers` ont disparu du broker Kafka à son
  redémarrage (`retail-orders`/`retail-order-events` ont survécu), rendant
  `order-simulator` et `spark` incapables de démarrer
  (`CrashLoopBackOff`). Diagnostic confirmé par `kafka-topics.sh --list`.
  Corrigé en relançant simplement les Jobs `collector`/`reference-loader`
  (idempotents) puis en redémarrant les pods en échec — aucune perte de
  données PostgreSQL déjà persistées. Limite assumée d'un broker Kafka à
  **un seul nœud** (RF=1, documenté section 3.1) : sans réplication, un
  arrêt non propre du seul broker peut corrompre l'état le plus récent de
  certains topics. Non reproduite sur minikube dans cette session (cluster
  resté stable pendant toute la durée des tests).

## 9. Limites connues

- **Reprise à chaud de Spark.** Redémarrer le job de streaming avec un
  checkpoint **non vide** reste bloqué sur l'environnement Docker Desktop /
  WSL2 utilisé pour le développement, y compris après avoir déplacé le
  checkpoint sur un volume Docker natif et corrigé sa propriété. La reprise à
  **froid** (checkpoint vidé) fonctionne et est rapide, avec un résultat
  strictement correct (idempotence démontrée). Cause racine non confirmée
  avec certitude — probablement liée à la restauration du state store Spark
  pour la jointure stream-stream. Non reproduite dans le cluster Kubernetes
  à ce stade (le pod Spark n'y a pas encore été redémarré avec un checkpoint
  non vide).
- Catalogue produits chargé une seule fois en batch par Spark (pas de
  rafraîchissement à chaud) : un produit ajouté après coup ne sera pris en
  compte qu'au redémarrage du job.
- `order_simulator.py` lit ses référentiels depuis Kafka plutôt que
  PostgreSQL (choix explicitement permis par le cahier des charges, voir
  3.4).
- La table `orders` n'est alimentée que pour les commandes dont le paiement a
  réussi ; aucun suivi des commandes en attente, échouées ou annulées dans
  cette table (uniquement dans les topics Kafka bruts).
- Facteur de réplication Kafka = 1 : aucune tolérance à la perte du broker,
  assumé pour un cluster à un seul nœud.

## 10. Conclusion

Le parcours de bout en bout exigé par le critère global de réussite du
cahier des charges est démontré : une commande simulée traverse Kafka et
Spark, est persistée dans PostgreSQL et devient visible sur le tableau de
bord sans intervention manuelle. Les paiements échoués ne sont pas
comptabilisés, les doublons sont maîtrisés, les agrégats sont persistés de
façon idempotente, et le déploiement Kubernetes réel (pas seulement des
manifestes écrits) a été vérifié avec des données réelles traversant tout le
pipeline. Les limites rencontrées — notamment la reprise à chaud de Spark —
sont documentées avec leur diagnostic plutôt que masquées, conformément à
l'esprit du cahier des charges qui valorise l'analyse honnête des
limitations autant que la quantité de fonctionnalités.

---

## Annexe — Structure du dépôt

```
tp-kafka-python-json/
├── README.md                 Démarrage rapide, architecture
├── PROJET_RETAILPULSE.md     Journal de bord détaillé (chronologie)
├── RAPPORT.md                 Ce document
├── collector.py, order_simulator.py, reference_loader.py
├── docker-compose.yml
├── postgres/init.sql
├── streaming/streaming_job.py
├── dashboard/                 Tableau de bord Streamlit
├── k8s/                       Manifestes Kubernetes + README.md dédié
└── docs/
    ├── tp-kafka-base.md       TP Kafka initial (point de départ)
    └── screenshots/           Captures d'écran (dashboard, kubectl, tests)
```
