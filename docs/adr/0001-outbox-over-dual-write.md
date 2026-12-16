# 1. Use the transactional outbox instead of writing to the DB and Kafka separately

Status: accepted

## Context
The HR source must save an employee change and tell downstream systems about it. Doing
`repository.save()` and then `kafkaTemplate.send()` is a dual write: if the process dies between the
two, the database and every consumer disagree, and nothing notices until a reconciliation report.

## Decision
Write the event into an `outbox_event` table in the same database transaction as the business
change. A relay publishes unpublished rows to Kafka and marks them published.

## Consequences
- Change and event commit atomically. No lost events.
- Delivery becomes at-least-once, so every consumer must be idempotent (see ADR 3).
- One more table to keep small: published rows need a retention job (Milestone 3).
