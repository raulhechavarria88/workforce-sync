# 4. Schema evolution: additive changes in place, breaking changes on a new topic

Status: accepted

## Context
Producers and consumers deploy independently. For a while after any release, old consumers read new
events and new consumers read old events (including ones replayed from a dead-letter topic). There is
no schema registry in this setup.

## Decision
- **Compatible changes stay on the `.v1` topic**: adding an event type or adding a field. Consumers are
  tolerant readers: unknown JSON fields are ignored (`fail-on-unknown-properties: false`), and a field a
  consumer expects but an older event lacks arrives as `null`, so new fields must be optional for consumers.
- **Breaking changes go to a new topic** (`workforce.employee.v2`): removing, renaming or retyping a
  field, or changing an enum. The producer writes both versions during the migration window and old
  consumers move over at their own pace.
- **Enums count as breaking in both directions.** Removing a value breaks events already stored; adding
  one breaks consumers that do not know it yet (they would dead-letter the record).
- **The contract is checked in the build.** `ContractCompatibilityTest` compares the sealed event
  hierarchy with a committed snapshot of every field and enum value. Breaking diffs fail with a pointer
  to this ADR; additive diffs fail until the snapshot is regenerated, so each change is a reviewed diff.

## Consequences
- No registry to run, and the check works offline in CI.
- The check covers the Java contract module only. Producers in other languages would need a real
  schema (JSON Schema or Avro) and a registry with compatibility mode `BACKWARD_TRANSITIVE`; that is
  the next step if the contract ever leaves this repository.
