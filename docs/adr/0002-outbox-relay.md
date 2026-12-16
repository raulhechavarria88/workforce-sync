# 2. Polling relay first, CDC (Debezium) as the documented upgrade

Status: accepted for the demo

## Context
Two common ways to move outbox rows to Kafka: poll the table, or stream the Postgres WAL with Debezium.

## Decision
Start with a polling relay using `SELECT ... FOR UPDATE SKIP LOCKED`, so the stack is only Postgres and
Kafka and the whole flow is readable Java. A batch is sent without waiting record by record (the
idempotent producer keeps per-partition order), then acknowledged in outbox order. Rows are marked
published only up to the first failure; the rest are retried on the next poll. A full batch triggers
the next one immediately, so a backlog drains without waiting a poll interval per batch.

## Consequences
- Adds up to one poll interval (500 ms default) of latency, and steady light load on the source DB.
- After a partial failure, rows already sent are sent again. Consumers absorb that (ADR 3).
- With several relay instances, two can hold rows for the same employee at once, so topic order is
  only guaranteed with a single relay. The consumer's version guard keeps the projection correct either way.
- The CDC alternative is implemented: set `workforce-sync.outbox.relay=cdc`, start the `cdc` Compose
  profile and register `infra/debezium/outbox-connector.json`. Debezium's outbox EventRouter maps the
  outbox columns to the same topic, key and headers, so consumers cannot tell the two apart
  (`CdcRelayIT` proves it). In CDC mode the outbox retention job deletes rows by age, since
  `published_at` is never set.
