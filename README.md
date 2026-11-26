# Flash Sale: Kafka + KEDA on Kubernetes

CSE 4207 final project. A flash-sale ticketing backend: the gateway reserves stock atomically in Redis, publishes orders to Kafka, and consumers write them to Postgres.

Current stage: **Docker Compose MVP**: gateway, Kafka, consumers (3 replicas), Redis and Postgres run end to end.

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

Change the crowd size with `docker compose run --rm -e BUYERS=2000 k6`, or the ticket count with `STOCK` in `.env`.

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

All tunable values live in `.env` (`ITEM_ID`, `STOCK`, topic name and partition count, Postgres credentials).

## Run on Kubernetes

The same system on a local minikube cluster, with Kafka run by the [Strimzi](https://strimzi.io) operator (single KRaft node, ephemeral storage). Run everything in PowerShell from the project folder.

### Set up the cluster

Needs Docker Desktop, [minikube](https://minikube.sigs.k8s.io) and kubectl (Docker Desktop ships one). The profile below takes 4 CPUs and 8 GB, so Docker must report more than 8 GB of memory:

```powershell
docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes RAM'
minikube start -p flash-sale --driver=docker --container-runtime=containerd --cpus=4 --memory=8192 --kubernetes-version=v1.37.0
kubectl config use-context flash-sale
```

Install the Strimzi 1.3.1 operator into the `flash-sale` namespace (`k8s/strimzi` pulls the pinned release YAML; server-side apply because its CRDs are too large for client-side apply), then start Kafka and the `orders` topic:

```powershell
kubectl apply -f k8s/namespace.yaml
kubectl apply --server-side -k k8s/strimzi
kubectl rollout status -n flash-sale deployment/strimzi-cluster-operator --timeout=300s
kubectl apply -k k8s/
kubectl wait -n flash-sale kafka/flash-sale --for=condition=Ready --timeout=600s
kubectl wait -n flash-sale kafkatopic/orders --for=condition=Ready --timeout=300s
```

Check the topic from inside the broker pod; it should show `PartitionCount: 10` and `ReplicationFactor: 1`:

```powershell
kubectl exec -n flash-sale flash-sale-dual-role-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

`kubectl get kafka -n flash-sale` shows `WARNINGS True`: Strimzi warns that a single node with ephemeral storage loses its data on restart, which is fine for the demo (the compose broker does the same).

### Deploy the app

Build the gateway and consumer images straight into minikube (no registry; the manifests use `imagePullPolicy: Never`), then deploy Redis, Postgres, the gateway and 3 consumers next to Kafka:

```powershell
minikube -p flash-sale image build -t flash-sale-gateway:local gateway
minikube -p flash-sale image build -t flash-sale-consumer:local consumer
kubectl apply -k k8s/
kubectl rollout status -n flash-sale deployment/gateway --timeout=300s
kubectl rollout status -n flash-sale deployment/consumer --timeout=300s
kubectl get pods -n flash-sale
```

The consumers restart a few times on the first deploy until Postgres accepts connections. `db/init.sql` and `loadtest/flash-sale.js` reach the cluster as ConfigMaps, generated by the small `kustomization.yaml` next to each file. After changing the code, rebuild the image and run `kubectl rollout restart -n flash-sale deployment/gateway deployment/consumer`.

### Run the demo on Kubernetes

The same scripts work against the cluster when `FLASH_SALE_TARGET` is `k8s`: they exec into the Redis, Postgres and Kafka broker pods, and run k6 as the Job in `k8s/k6-job.yaml`, streaming its output:

```powershell
$env:FLASH_SALE_TARGET = 'k8s'
python scripts/demo.py
```

`reset.py` and `verify.py` follow the same variable. Switch back to Docker Compose with `Remove-Item Env:FLASH_SALE_TARGET`.

### Teardown

Delete the profile with everything in it:

```powershell
minikube delete -p flash-sale
```
