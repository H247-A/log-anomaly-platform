# Kubernetes Deployment

Manifests for running the platform on any K8s cluster (tested with minikube and kind).

## Layout

```
k8s/
├── base/              # core app manifests — namespace, services, deployments, HPA
└── dev/               # local-only extras: single-node Kafka for minikube/kind
```

## Local cluster (minikube or kind)

Assumes you have a local K8s cluster up (`minikube start` or `kind create cluster`).

```bash
# 1. Create namespace + app resources
kubectl apply -f k8s/base/

# 2. Deploy single-node Kafka (dev only — for production use Strimzi or MSK)
kubectl apply -f k8s/dev/

# 3. Wait for pods to be ready
kubectl -n log-anomaly get pods -w

# 4. Port-forward to inspect
kubectl -n log-anomaly port-forward svc/detector 8000:8000
# open http://localhost:8000/metrics
```

## Production notes

- The `dev/kafka-dev.yaml` manifest is a dev-only single-broker StatefulSet. For production, use [Strimzi](https://strimzi.io/), Confluent Platform, or a managed service like AWS MSK and point the app services at that broker via `KAFKA_BOOTSTRAP`.
- The detector `HorizontalPodAutoscaler` scales on CPU. A more correct scaling signal is Kafka consumer lag — switch to [KEDA](https://keda.sh/) with the `kafka` scaler in production.
- Secrets (webhook URLs, credentials) should come from a `Secret`, not the ConfigMap. The ConfigMap shown here is for non-sensitive config only.
- Images in the manifests use `:latest` for demo purposes. Pin to immutable tags in production.

## Helm

A Helm chart covering the same resources with configurable values lives in `helm/log-anomaly/`. To install:

```bash
helm install la helm/log-anomaly --namespace log-anomaly --create-namespace
```
