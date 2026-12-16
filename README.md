# Workforce Sync: from batch to events

A reference implementation of moving an HR/workforce integration (employees, schedules, time punches)
off a nightly polling batch job and onto Kafka events, without losing or double-applying a single change.

It shows the patterns that make event-driven integration safe in practice:

- **Transactional outbox**: the business change and its event commit together. No dual writes.
- **Ordered, keyed events**: every event is keyed by employee, so one person's changes stay in order.
- **Idempotent consumers**: a dedup table plus an aggregate-version guard make redelivery and replay harmless.
- **Dead-letter topic and replay**: poison messages are parked instead of blocking the partition, and can be replayed once fixed.
- **Before and after**: a deliberately naive polling job lives next to the event-driven version, so the
  improvement is measured, not claimed.

> Status: **v0.4**. Employees, shifts and punches flow end to end, with dead-letter replay,
> retention jobs, a Debezium CDC option, chaos and load tests, a measured before/after comparison,
> Prometheus metrics with a Grafana dashboard, container images and a Helm chart.

## Architecture

```mermaid
flowchart LR
    subgraph Source["hr-source-service (system of record)"]
        API[REST API] --> TX{{one DB transaction}}
        TX --> EMP[(employee)]
        TX --> OUT[(outbox_event)]
        OUT --> RELAY[Outbox relay<br/>SKIP LOCKED poller]
    end

    RELAY -->|key = employeeId| K1[[workforce.employee.v1]]
    RELAY --> K2[[workforce.schedule.v1]]
    RELAY --> K3[[workforce.punch.v1]]

    subgraph Consumer["sync-consumer-service (payroll / timekeeping side)"]
        L[Listener] --> DEDUP{event-id seen?}
        DEDUP -->|no| PROJ[(employee_projection<br/>version-guarded upsert)]
        DEDUP -->|yes| SKIP[skip]
    end

    K1 --> L
    L -.->|retries exhausted / poison| DLT[[workforce.employee.v1.DLT]]
    DLT -.->|operator replay| K1

    LEGACY[legacy-batch-sync<br/>polls updated_at] -.->|the 'before'| EMP
```

## Modules

| Module | What it is |
|---|---|
| `events-contract` | Sealed `WorkforceEvent` interface and record types, topic names, header names. Plain Java. |
| `hr-source-service` | Spring Boot app standing in for the HR system. REST API for employees, shifts and punches; each command writes its event to the outbox in the same transaction. Batched relay, outbox retention, backlog gauge. |
| `sync-consumer-service` | Spring Boot app standing in for payroll or timekeeping. One exhaustive listener for all topics, dedup table plus version guard, retry with backoff, dead-letter topics, replay endpoints, dedup retention. |
| `e2e-tests` | Runs both services side by side against shared containers: end-to-end flow, chaos drills, punch burst load test, before/after benchmark, and the Debezium CDC path. |
| `infra`, `docker`, `deploy` | Compose add-ons (Debezium, Prometheus, Grafana), the service runtime image, and the Helm chart. |
| `legacy-batch-sync` | The nightly job being replaced: a watermark scan on `updated_at` that writes a CSV extract. Its tests pin down what it misses. |
| `docs/adr` | Architecture decision records: why outbox, why a polling relay first, how idempotency works. |

## Tech stack

Java 21 (records, sealed interfaces, pattern-matching `switch`, virtual threads in the load test) · Spring Boot 4.2 · Spring for Apache Kafka · Debezium 3.7 ·
Apache Kafka 4.1 (KRaft, no ZooKeeper) · PostgreSQL 17 · Flyway · Testcontainers 2 · Docker Compose · GitHub Actions

## Run it locally

```bash
docker compose up -d                      # Postgres, Kafka, Kafka UI on :8080
./gradlew :hr-source-service:bootRun      # :8081
./gradlew :sync-consumer-service:bootRun  # :8082

curl -X POST localhost:8081/api/employees -H 'Content-Type: application/json' -d '{
  "employeeId":"E100","firstName":"Ana","lastName":"Diaz","email":"ana@example.com",
  "departmentCode":"OPS","jobCode":"AGT","hireDate":"2026-03-01"}'

curl -X POST localhost:8081/api/shifts -H 'Content-Type: application/json' -d '{
  "shiftId":"S1","employeeId":"E100","start":"2026-12-01T13:00:00Z","end":"2026-12-01T21:00:00Z","locationCode":"MIA"}'

curl -X POST localhost:8081/api/punches -H 'Content-Type: application/json' -d '{
  "punchId":"KIOSK7-000123","employeeId":"E100","punchedAt":"2026-12-01T12:58:00Z","type":"IN","deviceId":"KIOSK-7"}'
```

Then open Kafka UI at http://localhost:8080 to watch the events arrive, and query `employee_projection`,
`shift_projection` and `punch_record` in the `sync_consumer` database.

### Optional: Debezium instead of the polling relay

```bash
docker compose --profile cdc up -d --build
curl -X PUT localhost:8083/connectors/workforce-outbox/config \
     -H 'Content-Type: application/json' -d @infra/debezium/outbox-connector.json
./gradlew :hr-source-service:bootRun --args='--workforce-sync.outbox.relay=cdc'
```

Debezium streams the outbox table from the Postgres write-ahead log and routes each row to the same
topic, key and headers the polling relay uses, so the consumer does not change ([ADR 2](docs/adr/0002-outbox-relay.md)).

### Optional: metrics and dashboard

```bash
docker compose --profile observability up -d   # Prometheus on :9090, Grafana on :3000
```

Both services expose `/actuator/prometheus`. The provisioned **Workforce Sync** dashboard shows dead
letters waiting, outbox backlog, consumer lag, events applied per second by type, p95 apply time,
duplicates skipped, relay throughput and API traffic. Alert rules in
[`infra/observability/alerts.yml`](infra/observability/alerts.yml) fire on dead letters, a growing
outbox backlog and high consumer lag.

### Kubernetes

```bash
./gradlew bootJar
docker build -f docker/Dockerfile --build-arg MODULE=hr-source-service -t workforce-sync/hr-source-service .
docker build -f docker/Dockerfile --build-arg MODULE=sync-consumer-service -t workforce-sync/sync-consumer-service .

helm install workforce-sync deploy/helm/workforce-sync \
  --set kafka.bootstrapServers=my-kafka:9092 \
  --set source.database.existingSecret=hr-source-db \
  --set consumer.database.existingSecret=sync-consumer-db
```

The images are layered, run as a non-root user and work with a read-only root filesystem. The chart
sets startup, liveness and readiness probes on the actuator health groups, graceful shutdown, pod
disruption budgets, an optional ServiceMonitor, and a consumer autoscaler capped at
partitions ÷ listener threads, since pods beyond that would sit idle. Kafka and Postgres are expected
to exist already. CI lints the chart and validates the rendered manifests against the Kubernetes schemas.

### API

| Service | Endpoint | Notes |
|---|---|---|
| source :8081 | `POST /api/employees`, `GET/PUT /api/employees/{id}`, `POST /api/employees/{id}/termination` | Termination also cancels the employee's later shifts, in the same transaction |
| source :8081 | `POST /api/shifts`, `GET/PUT /api/shifts/{id}`, `POST /api/shifts/{id}/cancellation` | Rejects overlapping shifts and shifts over 16 hours |
| source :8081 | `POST /api/punches` | Idempotent on `punchId`: 201 when new, 200 when a device retries |
| consumer :8082 | `GET /admin/dead-letters/{topic}` | Dead letters waiting for replay |
| consumer :8082 | `POST /admin/dead-letters/{topic}/replay?limit=100` | Republishes dead letters to the original topic once the cause is fixed |

Errors use RFC 9457 problem responses: 400 invalid input, 404 unknown id, 409 state conflict.

## Tests

```bash
./gradlew build            # unit tests, no Docker needed
./gradlew integrationTest  # Testcontainers: real Postgres, Kafka and Kafka Connect, needs Docker
./gradlew :e2e-tests:integrationTest -Pload.punches=50000   # the full punch burst
```

What the integration tests prove, against real infrastructure:

- Commands publish events in order, keyed by employee, with increasing aggregate versions.
- An outbox row rolls back with its business transaction, and every committed row gets published.
- A redelivered event is applied once; an older version arriving late never overwrites newer data.
- Poison records go to the dead-letter topic with the failure reason, and the partition keeps flowing.
- A record that fails until a schema fix is retried, parked, then replayed once and applied.
- **Chaos:** a Kafka outage, a frozen database and a consumer restart mid-stream all end in the same
  state as a clean run, with nothing lost, duplicated or dead-lettered.
- **CDC:** with Debezium in place of the polling relay, the consumer receives identical records.
- **Contract:** the build fails on a breaking change to any event ([ADR 4](docs/adr/0004-schema-evolution.md)).

## Results

Measured with the e2e tests on a 4-vCPU, 16 GB cloud VM, with Postgres, Kafka and both services on
the same machine. Absolute numbers depend on hardware; the comparisons are the point.

### Before and after: 200 employees, each moved to FIN and back (400 changes)

| | Nightly polling extract | Events (outbox + Kafka) |
|---|---|---|
| Changes that reached downstream | 200 of 400 (final states only) | 400 of 400 |
| Intermediate states lost | 200 | 0 |
| Order of changes per employee | lost | kept (keyed by employee) |
| Time from change to downstream | until the next run: up to 24 h, about 12 h on average | p50 86 ms, p95 139 ms, max 161 ms |

### Punch burst: 50,000 punches from 100 employees, 32 concurrent clients

| Metric | Value |
|---|---|
| Device retries (same punch id) | 2,500, all answered 200 with no new event |
| API accepted all punches in | 97.9 s (510 punches/s) |
| Downstream had all punches after | 127.9 s (391 punches/s end to end) |
| End-to-end latency p50 / p95 / max | 2.7 s / 27.2 s / 29.9 s |
| Lost / duplicated / dead-lettered | 0 / 0 / 0 |

The p95 shows the consumer falling behind during the burst and catching up afterwards, which is the
behavior a queue is there to give: the API never slowed down for downstream. Running one listener
thread per partition cut the p50 for a 5,000-punch burst from 21 s to 2.3 s.

## Roadmap

| Milestone | Status |
|---|---|
| Employee flow with outbox, idempotent consumer and dead letters | ✅ |
| Shifts and punches | ✅ |
| Dead-letter replay, retention jobs, backlog gauge | ✅ |
| Chaos tests and punch burst load test | ✅ |
| Before/after benchmark against the polling extract | ✅ |
| Debezium CDC relay option | ✅ |
| Schema evolution policy and contract check | ✅ |
| Prometheus metrics, Grafana dashboard and alert rules | ✅ |
| Container images and Helm chart | ✅ |

## Design decisions

- [ADR 1: Outbox over dual write](docs/adr/0001-outbox-over-dual-write.md)
- [ADR 2: Polling relay first, Debezium as an option](docs/adr/0002-outbox-relay.md)
- [ADR 3: Idempotent consumers](docs/adr/0003-idempotent-consumers.md)
- [ADR 4: Schema evolution and topic versioning](docs/adr/0004-schema-evolution.md)

## License

[MIT](LICENSE)
