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

> Status: **v0.2**. Employees, shifts and punches flow end to end with dead-letter replay and
> retention jobs, covered by Testcontainers integration tests. The before/after benchmark and the
> Debezium profile are next (see the roadmap).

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
| `legacy-batch-sync` | The nightly job being replaced: a watermark scan on `updated_at` that writes a CSV extract. Its tests pin down what it misses. |
| `docs/adr` | Architecture decision records: why outbox, why a polling relay first, how idempotency works. |

## Tech stack

Java 21 (records, sealed interfaces, pattern-matching `switch`) · Spring Boot 4.2 · Spring for Apache Kafka ·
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
./gradlew integrationTest  # Testcontainers: real Postgres + Kafka, needs Docker
```

What the integration tests prove, against real Kafka and Postgres:

- Commands publish events in order, keyed by employee, with increasing aggregate versions.
- An outbox row rolls back with its business transaction, and every committed row gets published.
- A redelivered event is applied once; an older version arriving late never overwrites newer data.
- Poison records go to the dead-letter topic with the failure reason, and the partition keeps flowing.
- A record that fails until a schema fix is retried, parked, then replayed once and applied.
- The legacy extract misses a change that is made and reverted between runs.

## Roadmap

| Milestone | Scope | Done when |
|---|---|---|
| **0. Scaffold** ✅ | Modules, contract, employee outbox flow, idempotent consumer, DLT config, compose, CI | `./gradlew build` is green |
| **1. Employee flow, proven** ✅ | Hire, update, terminate reach the projection; duplicate delivery is a no-op; out-of-order old version is ignored | Integration tests green |
| **2. Schedules and punches** ✅ | Shift and punch commands, outbox events, consumer projections, batched relay | Integration tests green |
| **2b. Punch burst load test** | Load generator for a shift-change burst (50k punches at 7 AM) | No loss or duplicates, throughput recorded here |
| **3. Failure handling** ✅ | DLT replay endpoints, outbox and dedup retention jobs, poison and retry-then-replay tests, outbox backlog gauge | Integration tests green |
| **3b. Chaos tests** | Kill the consumer mid-batch, restart Postgres, Kafka outage during relay | Same final state as a clean run |
| **4. Before vs after** | Polling extract job ✅; benchmark sync lag, source DB load and missed changes against the event version | Results table in this README |
| **5. Production notes** | Debezium CDC profile for the outbox, schema evolution (Avro or JSON Schema + compatibility checks), observability dashboard | ADRs 4 to 6 written |

## Design decisions

- [ADR 1: Outbox over dual write](docs/adr/0001-outbox-over-dual-write.md)
- [ADR 2: Polling relay first, Debezium later](docs/adr/0002-outbox-relay.md)
- [ADR 3: Idempotent consumers](docs/adr/0003-idempotent-consumers.md)
