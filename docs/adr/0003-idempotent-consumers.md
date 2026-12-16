# 3. Idempotent consumers: dedup table plus version guard

Status: accepted

## Context
At-least-once delivery, consumer rebalances, and DLT replays all mean a consumer will see some events
more than once, and sometimes out of date.

## Decision
- Each event carries an `event-id` header. The consumer inserts it into `processed_event` in the same
  transaction as its projection change; a duplicate insert means "already applied, skip".
- Each event also carries the aggregate version. Projection writes only apply when the incoming version is
  newer than the stored one, so a replayed old event cannot overwrite fresh data.

## Consequences
- Replaying from the dead-letter topic is safe by construction.
- `processed_event` grows; it needs a retention window longer than the longest possible replay (Milestone 3).
