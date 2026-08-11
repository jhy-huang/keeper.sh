# Source deletion recovery

## Behaviour

`event_mappings.eventStateId` is nullable by design. A source event deletion sets
that foreign key to `NULL` (`ON DELETE SET NULL`) while retaining the destination
UID, delete identifier, and materialized sync-event identity. This row is a
source-delete tombstone, not an expired mapping.

Destination reconciliation treats a tombstone as an explicit delete candidate:

- a complete destination snapshot may issue the recorded delete;
- an incomplete or ambiguous snapshot issues no destructive operation;
- a failed delete leaves the tombstone and remote identity intact for the next
  controlled run;
- only the successful delete flush removes the mapping, so a later run cannot
  recreate the event from a merely planned or failed delete.

Automatic expiry pruning never removes tombstones. Legacy mappings backfill
`syncEventId` before the nullable foreign key is installed by migration
`0077_retain_deleted_event_mappings.sql`.

## Controlled recovery run

1. Confirm the destination provider can return a complete, unambiguous listing.
2. Run one destination sync and inspect the delete result.
3. If deletion fails or the snapshot is incomplete, do not manually remove the
   mapping; retry after the provider is healthy and the listing is complete.
4. Verify that a successful delete flush removes the tombstone and that the next
   run reports no add or delete for that event.
