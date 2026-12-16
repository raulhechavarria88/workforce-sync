# 2. Polling relay first, CDC (Debezium) as the documented upgrade

Status: accepted for the demo

## Context
Two common ways to move outbox rows to Kafka: poll the table, or stream the Postgres WAL with Debezium.

## Decision
Start with a polling relay using `SELECT ... FOR UPDATE SKIP LOCKED`, so the stack is only Postgres and
Kafka and the whole flow is readable Java. On a publish failure the batch stops, to keep per-employee order.

## Consequences
- Adds up to one poll interval (500 ms default) of latency, and steady light load on the source DB.
- Milestone 5 adds a Debezium profile and compares the two.
