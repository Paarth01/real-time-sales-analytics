# Kubernetes Deployment

An alternative to `docker-compose up` for running the full stack — same services, deployed as Kubernetes manifests against a local cluster (k3d or minikube). This is the stretch goal from the original build brief ("Deploy via Kubernetes (k3d/minikube) instead of plain Docker Compose").

**Scope note upfront:** this is hand-written manifests for a portfolio-scale demo, not a production Kafka-on-Kubernetes deployment. A real production setup would use the [Strimzi operator](https://strimzi.io/) to manage Kafka/Zookeeper/Schema Registry as custom resources (handles broker scaling, rolling upgrades, and TLS far better than raw Deployments), Helm charts instead of raw `kubectl apply -f`, resource requests/limits tuned from real load rather than guessed, `NetworkPolicies` restricting pod-to-pod traffic, and a real container registry instead of `k3d image import`/`minikube image load`. Those are called out explicitly rather than pretended away — see "What's simplified" at the bottom.

## Prerequisites

- `kubectl`
- One of: [k3d](https://k3d.io/) or [minikube](https://minikube.sigs.k8s.io/)
- Docker (for building the producer/consumer images)

## Setup

**1. Start a local cluster**

```bash
# k3d
k3d cluster create sales-analytics

# or minikube
minikube start
```

**2. Build and load the producer/consumer images**

Kubernetes doesn't build images — these need to exist in the cluster's local image store before the Deployments can start:

```bash
./k8s/build-and-load.sh k3d          # or: ./k8s/build-and-load.sh minikube
```

**3. Create the namespace, config, and secrets**

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml

cp k8s/secret.example.yaml k8s/secret.yaml
# edit k8s/secret.yaml with real values (or leave alerting fields blank to disable alerting)
kubectl apply -f k8s/secret.yaml
```

**4. Create the Postgres init-schema ConfigMap from the single source of truth (`db/init.sql`)**

```bash
kubectl create configmap postgres-init-sql \
  --namespace sales-analytics \
  --from-file=init.sql=db/init.sql
```

Re-run this (delete + recreate, ConfigMaps aren't updated in place by `create`) any time `db/init.sql` changes.

**5. Deploy everything else**

```bash
kubectl apply -f k8s/zookeeper.yaml
kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/schema-registry.yaml
kubectl apply -f k8s/postgres.yaml
kubectl apply -f k8s/producer.yaml
kubectl apply -f k8s/consumer.yaml
```

**6. Watch it come up**

```bash
kubectl get pods -n sales-analytics -w
```

Startup order matters here the same way it does in `docker-compose.yml`, but Kubernetes has no `depends_on` equivalent — Zookeeper/Kafka/Schema Registry pods will show `CrashLoopBackOff` or `Error` a few times while they wait on each other, which is expected, not a bug. Recovery relies on: (a) Kubernetes automatically restarting crashed containers, and (b) the producer/consumer's own retry logic (`wait_for_db()` in `consume_and_aggregate.py`, `librdkafka`'s internal broker-reconnect handling for Kafka) rather than anything Kubernetes-native. A production Strimzi deployment handles broker startup ordering natively; this doesn't, and that's a real gap, not an oversight — see "What's simplified" below.

**7. Connect Power BI**

Kubernetes services aren't reachable from your host by default — port-forward Postgres:

```bash
kubectl port-forward svc/postgres 5432:5432 -n sales-analytics
```

Then connect Power BI to `localhost:5432` exactly as described in the main README's Power BI section. Leave the `kubectl port-forward` command running in its own terminal while Power BI is connected.

**8. Smoke test**

```bash
python scripts/smoke_test.py --port 5432   # with the port-forward from step 7 still running
```

## Teardown

```bash
kubectl delete namespace sales-analytics
k3d cluster delete sales-analytics   # or: minikube delete
```

Deleting the namespace removes everything in it, including the `postgres-pvc` PersistentVolumeClaim — all data is lost. That's intentional for a demo/portfolio cluster; don't reuse this pattern for anything you'd mind losing.

## What's Simplified (vs. a Real Production Deployment)

- **No Strimzi/Kafka operator** — Zookeeper, Kafka, and Schema Registry are raw Deployments with a single replica each, no automated failover, no rolling-upgrade support, no TLS between brokers.
- **No Helm chart** — manifests are applied individually with `kubectl apply -f`, no templating, no `values.yaml` for environment-specific overrides (dev/staging/prod).
- **No image registry** — images are built locally and loaded directly into the cluster's container runtime (`k3d image import` / `minikube image load`), which only works for a single-node local cluster. A multi-node or cloud cluster needs a real registry (ECR, GCR, Docker Hub) and `imagePullPolicy: Always` instead of `Never`.
- **No autoscaling** — no `HorizontalPodAutoscaler`; replica counts are fixed at 1 throughout, same single-consumer-instance limitation already called out in the main README's "Horizontal scaling" note.
- **No NetworkPolicies** — every pod in the namespace can reach every other pod; nothing restricts, say, the producer from talking directly to Postgres even though it has no reason to.
- **Resource requests/limits are guessed, not measured** — reasonable starting points for a laptop-scale cluster, not the product of actual load testing.
