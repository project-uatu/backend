# Backup inventory and expiration

Migration 022 tracks full-installation recovery points in PostgreSQL under
[ADR 0019](adr/0019-privacy-recovery.md). Keep the authoritative database and
inventory on independently recoverable, lossless storage. The inventory
inside a restored backup is stale by definition. Restrict writes to backup
operators; the API and collector do not need access to these tables.

## Register a backup

1. Fence writers, including privacy operations. Record the installation UUID,
   revision and `clock_timestamp()` from `privacy_installation` before capture.
   Keep the fence until registration commits on the recovery source. A failed
   registration leaves the object quarantined; dispose of it or repeat capture.
2. Make the backup, verify it, and compute SHA-256 over the exact stored file.
   Keep credentials, storage paths and personal data out of the inventory.
3. Register each object with a unique UUID. For a root use its own UUID as
   `chain_id`. Use that root ID for every replica and dependent archive.
   Supply the original capture time for copies. Bind the following values
   using the operator's PostgreSQL client:

   ```sql
   INSERT INTO privacy_backups
     (backup_id, chain_id, installation_id, revision, captured_at, sha256)
   VALUES ($1, $2, $3, $4, $5, $6);
   ```

   Register copies during the same fenced capture. Never start a new chain
   for a copy of an older object. Confirm that all required objects are
   available and match the storage provider's inventory before restoring.

## Expire every copy

Run this query at least daily and before any restore on the current source:

```sql
SELECT backup_id, chain_id, expires_at, status, receipt, chain_destroyed
FROM privacy_backup_inventory ORDER BY expires_at, backup_id;
```

The deadline is the root capture time plus the shortest applicable policy
in 24-hour days, capped at 35 days. Later tightening applies to older chains;
relaxation cannot extend them. Preserve held evidence separately under access
control before destroying a backup. A hold does not extend a whole chain.

Reject unregistered, expired, destroyed, incomplete or checksum-mismatched
recovery points. `available` describes one object's age and receipt status;
it cannot establish completeness or freshness. The operator must remove
expired objects from storage, including replicas and dependent archives.
After verifying actual destruction, record the external receipt UUID:

```sql
INSERT INTO privacy_backup_destructions (backup_id, receipt) VALUES ($1, $2);
```

`chain_destroyed` requires a receipt for every registered member. Retain the
receipts and suppression history. Never reopen a restored database based on
the inventory alone. Reconciliation and explicit operator approval are required.
The [disposable restore drill](restore.md#disposable-drill) covers expired
copies, destroyed chains and receipt replay after reconciliation.
