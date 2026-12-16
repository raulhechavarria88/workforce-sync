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

> Status: **scaffold (v0.1)**. The employee flow is wired end to end in code. Schedules, punches,
> DLT replay, the legacy job and the benchmarks are planned below.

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
    DLT -.->|replay, Milestone 3| K1

    LEGACY[legacy-batch-sync<br/>polls updated_at] -.->|the 'before'| EMP
```

## Modules

| Module | What it is |
|---|---|
| `events-contract` | Sealed `WorkforceEvent` interface and record types, topic names, header names. Plain Java. |
| `hr-source-service` | Spring Boot app standing in for the HR system. REST commands, Flyway schema, outbox writer and relay. |
| `sync-consumer-service` | Spring Boot app standing in for a downstream system. Idempotent listener, projection, retry and DLT config. |
| `legacy-batch-sync` | The polling job being replaced. Placeholder until Milestone 4. |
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
```

Then open Kafka UI at http://localhost:8080 to watch the event arrive, and query `employee_projection`
in the `sync_consumer` database.

## Tests

```bash
./gradlew build            # unit tests, no Docker needed
./gradlew integrationTest  # Testcontainers: real Postgres + Kafka, needs Docker
```

## Roadmap

| Milestone | Scope | Done when |
|---|---|---|
| **0. Scaffold** ✅ | Modules, contract, employee outbox flow, idempotent consumer, DLT config, compose, CI | `./gradlew build` is green |
| **1. Employee flow, proven** | End-to-end Testcontainers test: hire, update, terminate reach the projection; duplicate delivery is a no-op; out-of-order old version is ignored | Integration tests green in CI |
| **2. Schedules and punches** | Shift and punch commands, outbox events, consumer projections; a load generator for punch bursts (shift change at 7 AM) | Punch burst of 50k events processed with no loss or duplicates |
| **3. Failure handling** | DLT replay endpoint, outbox and dedup retention jobs, poison-message and DB-outage tests, metrics on lag and DLT depth | Chaos tests: kill consumer mid-batch, Postgres restart, bad payload |
| **4. Before vs after** | Implement the polling batch job; benchmark sync lag, source DB load, and missed changes against the event version | Results table in this README |
| **5. Production notes** | Debezium CDC profile for the outbox, schema evolution (Avro or JSON Schema + compatibility checks), observability dashboard | ADRs 4 to 6 written |

## Design decisions

- [ADR 1: Outbox over dual write](docs/adr/0001-outbox-over-dual-write.md)
- [ADR 2: Polling relay first, Debezium later](docs/adr/0002-outbox-relay.md)
- [ADR 3: Idempotent consumers](docs/adr/0003-idempotent-consumers.md)
