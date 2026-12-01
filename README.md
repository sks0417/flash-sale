# Flash Sale: Kafka + KEDA on Kubernetes

CSE 4207 final project. A flash-sale ticketing backend: the gateway reserves stock atomically in Redis, publishes orders to Kafka, and consumers write them to Postgres.

Current stage: **Kubernetes with KEDA**: the Docker Compose stack (gateway, Kafka, 3 consumers, Redis, Postgres) runs end to end, and the same system runs on minikube, where KEDA scales the consumers on Kafka consumer lag (see [Run on Kubernetes](#run-on-kubernetes)), with a live Grafana dashboard of the whole flash sale (see [Watch the dashboard](#watch-the-dashboard)).

## Prerequisites

- Docker Desktop (Windows: WSL 2 backend), with at least 4 GB of memory under *Settings → Resources*
- Nothing else: Kafka, Redis and Postgres all run as containers

## Start the infrastructure

```powershell
docker compose up -d
docker compose ps
```

The first run downloads the images (about 1 GB). `kafka`, `redis` and `postgres` should show `healthy`, and `kafka-init` should show `Exited (0)`.

Stop and wipe all data (nothing is persisted, so every start is a clean state):

```powershell
docker compose down
```

## Run the demo

Needs Python 3 on the host (standard library only, nothing to install). With the stack up:

```powershell
python scripts/demo.py
```

This runs three steps, which also work on their own:

| Script | What it does |
|---|---|
| `python scripts/reset.py` | Puts `STOCK` tickets back on sale and empties the `orders` table |
| `docker compose run --rm k6` | 500 users buy at the same moment; the first 20 try twice (`loadtest/flash-sale.js`) |
| `python scripts/verify.py` | Waits until Kafka is drained, then checks no overselling, no duplicate buyers, every reservation persisted; prints PASS or FAIL |

Change the crowd size with `docker compose run --rm -e BUYERS=2000 k6`, or the ticket count with `STOCK` in `.env`. `-e MODE=sustained` switches k6 to the steady load used on Kubernetes: `RATE` new buyers per second (default 100) for `DURATION` (default `60s`), each buying once.

## Place an order by hand

```powershell
# Put 3 tickets on sale
docker compose exec redis redis-cli SET stock:ticket-1 3

# Order one (202 with an order_id)
Invoke-RestMethod -Method Post -Uri http://localhost:8000/orders -ContentType "application/json" -Body '{"user_id": "alice", "item_id": "ticket-1"}'

# The consumers wrote it to Postgres
docker compose exec postgres psql -U app -d flashsale -c "SELECT * FROM orders"

# Which consumer wrote which partitions
docker compose logs consumer
```

After code changes, rebuild with `docker compose up -d --build`.

## Check the infrastructure

Run in PowerShell from the project folder:

```powershell
# Kafka: topic "orders" exists with 10 partitions
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

# Kafka: send one message and read it back
"hello" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 1

# Postgres: the orders table exists
docker compose exec postgres psql -U app -d flashsale -c "\d orders"

# Redis: replies PONG
docker compose exec redis redis-cli ping
```

Run `docker compose down` afterwards so the test message does not stay in the topic.

## Connection settings

| Service | From another container | From the host (local dev) |
|---|---|---|
| Kafka | `kafka:9092` | `localhost:29092` |
| Redis | `redis://redis:6379/0` | `redis://localhost:6379/0` |
| Postgres | `postgresql://app:app@postgres:5432/flashsale` | `postgresql://app:app@localhost:5432/flashsale` |

Services read these from environment variables: `KAFKA_BOOTSTRAP`, `REDIS_URL`, `DATABASE_URL`.

## Interface contract

**Gateway API**

`POST /orders` with body `{"user_id": "...", "item_id": "ticket-1"}`

| Result | Status | Body |
|---|---|---|
| Accepted | `202` | `{"order_id": "<uuid>"}` |
| Sold out | `409` | `{"error": "sold_out"}` |
| Already bought | `409` | `{"error": "duplicate"}` |

**Redis keys**

| Key | Type | Meaning |
|---|---|---|
| `stock:{item_id}` | string (int) | Remaining stock |
| `buyers:{item_id}` | set | User IDs that already bought |

The check-duplicate, check-stock, decrement and add-buyer steps run in one Lua script so they are atomic.

**Kafka**

- Topic `orders`, 10 partitions (the upper bound on parallel consumers)
- Key: `order_id`
- Value (JSON): `{"order_id": "<uuid>", "user_id": "...", "item_id": "...", "created_at": "<ISO 8601>"}`
- Consumer group: `order-consumers`

**Postgres**

Table `orders(order_id UUID PRIMARY KEY, user_id, item_id, created_at)`. Consumers insert with `ON CONFLICT (order_id) DO NOTHING` and commit the Kafka offset only after the insert succeeds, so redelivered messages are harmless.

## Configuration

All tunable values live in `.env` (`ITEM_ID`, `STOCK`, `K8S_STOCK`, topic name and partition count, Postgres credentials).

## Run on Kubernetes

The same system on a local minikube cluster. Kafka runs under the [Strimzi](https://strimzi.io) operator (a single KRaft node with ephemeral storage), and [KEDA](https://keda.sh) scales the consumers on the lag of the `order-consumers` group, from 0 up to one per partition. Run everything in PowerShell from the project folder.

What differs from Docker Compose:

| | Docker Compose | Kubernetes |
|---|---|---|
| Consumers | 3, fixed | 0 to 10, scaled by KEDA (`k8s/consumer-scaledobject.yaml`) |
| Consumer speed | as fast as Postgres allows | `PROCESS_DELAY_MS=20`, a simulated slow database: about 50 orders/s per consumer |
| k6 load | flash sale: 500 buyers at once for `STOCK` = 100 tickets | sustained: 100 new buyers per second for 60 s for `K8S_STOCK` = 5000 tickets |

### Set up the cluster

Needs Docker Desktop, [minikube](https://minikube.sigs.k8s.io) and kubectl (Docker Desktop ships one). The profile below takes 4 CPUs and 8 GB, so Docker must report more than 8 GB of memory:

```powershell
docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes RAM'
minikube start -p flash-sale --driver=docker --container-runtime=containerd --cpus=4 --memory=8192 --kubernetes-version=v1.37.0
kubectl config use-context flash-sale
```

Install the two operators from their pinned release YAML: Strimzi 1.3.1 into the `flash-sale` namespace (`k8s/strimzi` moves it there from the release's default namespace) and KEDA 2.21.1 into its own `keda` namespace. Both need server-side apply, because their CRDs are too large for client-side apply.

```powershell
kubectl apply -f k8s/namespace.yaml
kubectl apply --server-side -k k8s/strimzi
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.21.1/keda-2.21.1.yaml
kubectl rollout status -n flash-sale deployment/strimzi-cluster-operator --timeout=300s
kubectl wait -n keda --for=condition=Available deployment --all --timeout=300s
```

### Deploy

Build the gateway and consumer images straight into minikube (no registry: the manifests use `imagePullPolicy: Never`), then apply everything in `k8s/`: Kafka and the `orders` topic, Redis, Postgres, the gateway, the consumers and their ScaledObject.

```powershell
minikube -p flash-sale image build -t flash-sale-gateway:local gateway
minikube -p flash-sale image build -t flash-sale-consumer:local consumer
kubectl apply -k k8s/
kubectl wait -n flash-sale kafka/flash-sale --for=condition=Ready --timeout=600s
kubectl wait -n flash-sale kafkatopic/orders --for=condition=Ready --timeout=300s
kubectl rollout status -n flash-sale deployment/gateway --timeout=300s
kubectl get pods -n flash-sale
```

The gateway restarts a few times on the first deploy, until Kafka is up. No consumer pod is running: with nothing waiting in Kafka, KEDA keeps them at 0. `db/init.sql` and `loadtest/flash-sale.js` reach the cluster as ConfigMaps, generated by the small `kustomization.yaml` next to each file. After changing the code, rebuild the image and run `kubectl rollout restart -n flash-sale deployment/gateway deployment/consumer`.

Check the topic from inside the broker pod; it should show `PartitionCount: 10` and `ReplicationFactor: 1`:

```powershell
kubectl exec -n flash-sale flash-sale-dual-role-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

`kubectl get kafka -n flash-sale` shows `WARNINGS True`: Strimzi warns that a single node with ephemeral storage loses its data on restart, which is fine for the demo (the compose broker does the same).

### Run the demo

The same scripts work against the cluster when `FLASH_SALE_TARGET` is `k8s`. They exec into the Redis, Postgres and Kafka broker pods, use `K8S_STOCK` instead of `STOCK`, and run k6 as the Job in `k8s/k6-job.yaml`, streaming its output:

```powershell
$env:FLASH_SALE_TARGET = 'k8s'
python scripts/demo.py
```

On the first run kubectl prints `waiting to start: ContainerCreating` a few times while minikube pulls the k6 image. k6 then sends 100 new buyers per second for 60 s. The first 5000 get a ticket and the rest get `sold_out`, then `verify.py` waits for Kafka to drain and prints PASS. `reset.py` and `verify.py` follow the same variable. Switch back to Docker Compose with `Remove-Item Env:FLASH_SALE_TARGET`.

### Watch the autoscaling

While the demo runs, watch the consumer pods in a second PowerShell window:

```powershell
kubectl get pods -n flash-sale -l app=consumer -w
```

and the lag KEDA feeds to the Horizontal Pod Autoscaler in a third:

```powershell
kubectl get hpa -n flash-sale -w
```

Orders arrive at 100/s, but each consumer writes only about 50/s, so lag builds up. KEDA checks the lag every 5 s and starts the first consumer as soon as any order is waiting. From there the HPA it created (`keda-hpa-consumer`) targets 50 waiting orders per consumer. In test runs it went 0 → 1 → 4 → 8 → 10 consumers (one per partition) in under a minute. `TARGETS` is the lag per consumer (`120250m/50 (avg)` means 120 waiting orders each). Right after the 0 → 1 step it can show a meaningless `-9223372036854775808m` for one sample. Once the 5000 tickets are sold, about 50 s in, no new orders reach Kafka and the lag drops to `0/50`. KEDA waits the 30 s cooldown, then scales the consumers straight from 10 to 0; each pod finishes its batch and shows `Completed`. The HPA shows `MINPODS 1` and `<unknown>` while at 0 because KEDA handles the 0 ↔ 1 step itself. `kubectl get events -n flash-sale --sort-by=.lastTimestamp` lists every scaling step.

The trigger uses `offsetResetPolicy: earliest` to match the consumer's `auto_offset_reset`. On a fresh cluster the group has no committed offsets yet, and KEDA then counts every message still in the topic as lag, so the very first orders also wake the consumers from 0. `kubectl get scaledobject -n flash-sale` shows whether the trigger is `ACTIVE`.

### Watch the dashboard

One Grafana dashboard shows the whole demo on one time axis (the last 5 minutes, refreshed every 5 s). It runs on the [kube-prometheus-stack](https://github.com/prometheus-community/helm-charts/tree/main/charts/kube-prometheus-stack) Helm chart 94.4.0 (Prometheus, Grafana and kube-state-metrics) in the `monitoring` namespace, trimmed for the 8 GB cluster: no Alertmanager, node-exporter, alert rules or control-plane metrics, a 5 s scrape interval, 6 h retention and nothing persisted (`k8s/monitoring/values.yaml`). Where the numbers come from:

- Gateway: `/metrics` from [prometheus-fastapi-instrumentator](https://github.com/trallnag/prometheus-fastapi-instrumentator), scraped through `k8s/monitoring/gateway-servicemonitor.yaml`
- Kafka: Strimzi's Kafka Exporter (`kafkaExporter` in `k8s/kafka.yaml`, deployed by `kubectl apply -k k8s/`) reports the offsets of `orders` and the lag of `order-consumers`, scraped through `k8s/monitoring/kafka-exporter-podmonitor.yaml`
- Consumer pods: kube-state-metrics, from the chart

The dashboard is `k8s/monitoring/flash-sale.json`. `k8s/monitoring/kustomization.yaml` turns it into a ConfigMap labelled `grafana_dashboard: "1"`, which Grafana's sidecar loads by itself; after editing the JSON, apply `k8s/monitoring` again and reload the page.

Install [Helm](https://helm.sh) once, then open a new PowerShell window so `helm` is on the PATH:

```powershell
winget install --id Helm.Helm --version 4.3.2 --exact
```

Install the chart (a few minutes the first time, while minikube pulls the images), then the two monitors and the dashboard. The chart creates the PodMonitor/ServiceMonitor CRDs, so this order matters:

```powershell
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update prometheus-community
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack --version 94.4.0 --namespace monitoring --create-namespace --values k8s/monitoring/values.yaml --wait --timeout 10m
kubectl apply -k k8s/monitoring
```

On a cluster deployed before the dashboard existed, redo [Deploy](#deploy) first: rebuild the gateway image, `kubectl apply -k k8s/` and `kubectl rollout restart -n flash-sale deployment/gateway`, so the gateway serves `/metrics` and the Kafka Exporter runs.

Open Grafana through a port-forward in its own PowerShell window and leave it running:

```powershell
kubectl port-forward -n monitoring svc/kube-prometheus-stack-grafana 3000:80
```

Then open <http://localhost:3000/d/flash-sale?kiosk>. No login is needed: visitors are anonymous viewers, and plain <http://localhost:3000> opens on this dashboard too. To edit, sign in as `admin` / `flash-sale` (local demo credentials). `?kiosk` hides Grafana's menus for the projector (Esc leaves it); add `&theme=light` in a bright room, and zoom the browser (Ctrl +) if the back row can't read it.

Start the demo as in [Run the demo](#run-the-demo). What the panels show (numbers from a test run):

| Panel | What it shows | During the demo |
|---|---|---|
| ① Gateway requests per second | `POST /orders` answers per second, stacked by status: 202 accepted (blue), 409 rejected (red) | climbs to 100/s; blue until the 5000 tickets are gone about 50 s in, then red until k6 stops at 60 s |
| ② Orders per second into vs out of Kafka | produced into `orders` (blue) vs consumed and committed by `order-consumers` (aqua) | produced holds 100/s; consumed starts about 15 s late, overtakes it (up to about 150/s) while the consumers catch up, then the two run together and drop to 0 |
| ③ Consumer lag | orders waiting in Kafka for `order-consumers`, all 10 partitions | rises to about 1200 in the first 15 s, down to a handful about 40 s in, 0 once the sale ends |
| ④ Consumer pods | replicas KEDA/HPA set on deployment `consumer` (dashed yellow) vs pods ready (aqua) | 0 → 1 → 4 → 8 → 10 within 45 s, back to 0 about 30 s after the lag hits 0 |

Rates are averaged over the last 20 s (four scrapes), so the curves trail the real changes by a few seconds; in panel ① the blue band hands over to red gradually while the top edge stays at about 100/s. Hovering a panel shows the same moment in all four. On a fresh cluster the very first run shows no lag in panel ③ until the first consumer has committed, because before that the group has no offsets for the exporter to compare (KEDA computes its own lag, so scaling is not affected). For the raw numbers, `kubectl port-forward -n monitoring svc/kube-prometheus-stack-prometheus 9090:9090` opens Prometheus on <http://localhost:9090>.

### Teardown

Delete the profile with everything in it:

```powershell
minikube delete -p flash-sale
```

To remove only the monitoring stack: `kubectl delete -k k8s/monitoring`, then `helm uninstall kube-prometheus-stack -n monitoring`.
