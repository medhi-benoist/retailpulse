# RetailPulse — Déploiement Kubernetes

Namespace dédié `retailpulse`. Images construites localement (pas de registre) :
`retailpulse-app:latest` (collector / reference-loader / order-simulator) et
`retailpulse-dashboard:latest`, utilisables directement par le Kubernetes intégré
à Docker Desktop (même démon Docker). **Pré-requis** : activer Kubernetes dans
Docker Desktop (Settings → Kubernetes → Enable Kubernetes), puis construire les
images :

```bash
docker build -t retailpulse-app:latest .
docker build -t retailpulse-dashboard:latest ./dashboard
```

## Ordre de déploiement

L'ordre compte : Kafka/PostgreSQL doivent être prêts avant les jobs/déploiements
qui en dépendent, et `collector` doit avoir terminé avant `reference-loader`.

```bash
kubectl apply -f namespace/namespace.yaml
kubectl apply -f config/configmap.yaml -f config/secret.yaml

# Infra avec etat
kubectl apply -f kafka/kafka.yaml
kubectl apply -f postgres/configmap-init.yaml -f postgres/postgres.yaml

# Attendre que les deux soient prets
kubectl -n retailpulse rollout status statefulset/kafka
kubectl -n retailpulse rollout status statefulset/postgres

# Referentiels : collecteur puis reference-loader (dans cet ordre)
kubectl apply -f collector/job.yaml
kubectl -n retailpulse wait --for=condition=complete job/collector --timeout=120s
kubectl apply -f reference-loader/job.yaml
kubectl -n retailpulse wait --for=condition=complete job/reference-loader --timeout=120s

# Flux applicatif
kubectl apply -f order-simulator/deployment.yaml
kubectl apply -f spark/configmap-job.yaml -f spark/deployment.yaml
kubectl apply -f dashboard/deployment.yaml
```

## Vérification

```bash
kubectl -n retailpulse get pods,statefulsets,deployments,jobs,pvc,svc
kubectl -n retailpulse logs -f deployment/spark
kubectl -n retailpulse logs -f deployment/order-simulator
```

Tableau de bord accessible sur `http://localhost:30851` (NodePort).

## Nettoyage

```bash
kubectl delete namespace retailpulse
```

(supprime aussi les PVC/PV associés — données perdues, normal pour ce cluster
pédagogique).
