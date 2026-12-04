# Experimental single-session cut-over

`--cut-over=single-session` requires **MySQL 8.0.13 or newer** and InnoDB tables. Older versions, MariaDB and unparseable versions fail validation before migration artifacts are changed. There is no automatic fallback. The default remains `--cut-over=atomic`.

MySQL [permits RENAME on tables held with WRITE locks](https://dev.mysql.com/doc/refman/8.0/en/rename-table.html) starting in 8.0.13. [COMMIT keeps explicit table locks; START TRANSACTION releases them](https://dev.mysql.com/doc/refman/8.4/en/lock-tables.html).

## Example: migrating `locations`

| Step | Existing `atomic` | `single-session` |
| --- | --- | --- |
| Starting tables | `locations` and `_locations_gho` | Same |
| Prepare | Create empty `_locations_del` placeholder, the magic table | No placeholder |
| Lock | Session A locks `locations` and `_locations_del` | Session A locks `locations` and `_locations_gho` |
| Final catch-up | Normal applier writes to `_locations_gho` | Session A writes to `_locations_gho` and commits, keeping locks |
| Rename | Session B issues RENAME and waits | Session A renames while holding locks |
| Release | A drops the placeholder, confirms B is waiting on original, then unlocks so B can finish | A unlocks after RENAME finishes |
| Final tables | `locations` has the new schema; `_locations_del` holds old data | Same |

Both use:

```sql
RENAME TABLE locations TO _locations_del, _locations_gho TO locations;
```

The new mode removes the cross-session unlock/RENAME handoff. It still blocks application reads and writes during cut-over. A ghost-table reader can delay acquisition of the initial locks.

## Use

```sh
gh-ost --host=HOST --user=USER --password=PASSWORD \
  --allow-on-master --database=DB --table=locations \
  --alter='ADD COLUMN example INT' \
  --cut-over=single-session --checkpoint --execute
```

This experimental path supports primary migrations, inspection through a replica, `--test-on-replica`, `--migrate-on-replica`, checkpoints, resume and revert. With `--discard-foreign-keys`, the original may have outgoing foreign keys; the ghost must have none. `--include-triggers` copies source triggers after final replay on the lock-owning connection. Non-InnoDB tables, incoming foreign keys and foreign keys on the ghost remain unsupported. The destination must be trigger-free before replay, including a retained table used for revert, because replay would otherwise fire its triggers again. `--skip-foreign-key-checks` does not bypass these cut-over checks. Concurrent DDL on migration artifacts is unsupported. Metadata-lock instrumentation is not required.

Replica testing follows atomic mode: stop replication, perform the cut-over, swap tables back, then leave replication stopped so the test runner can compare contents. A known pre-rename failure restarts replication before retrying. A failed or uncertain final COMMIT also leaves original table names intact, so replication can restart while gh-ost aborts the failed migration. An uncertain RENAME or failed swap-back retains the guard and leaves replication stopped for reconciliation; swap-back never falls back to separate renames.

## Implementation

The existing writer finishes its current batch and handles an exclusive cut-over request. It locks original and ghost on a reserved connection, injects a post-lock changelog barrier, and drains its FIFO binlog queue through that barrier. Real DML builders, conversions and warning checks are shared with the normal applier.

Final batches execute on the lock-owning connection. Each COMMIT precedes progress acknowledgment. No BEGIN/BeginTx is allowed while locked. RENAME runs on the same connection; the writer stops before consuming further events after a successful swap. Cleanup releases locks and discards the connection before normal processing can resume. A failed rollback must not be followed by UNLOCK, which could commit partial work.

## Failures and recovery

- A lock failure can retry without consuming source events.
- A known server RENAME rejection leaves names unchanged. Already committed ghost changes remain; they are not replayed. With checkpoints, committed progress is persisted before clearing the recovery guard for retry.
- After trigger installation starts, a CREATE TRIGGER or RENAME failure is terminal. Normal replay cannot resume with triggers installed on the ghost, because that would repeat their effects. Original names remain intact after a known failure, so replica-test cleanup can restart replication.
- A consumed batch failure or uncertain COMMIT/RENAME is terminal. The migration does not drop failed events and continue, or retry a possibly completed rename.
- A durable `single-session-cutover` changelog hint protects restart after uncertain progress or process death. An unresolved guard blocks startup across cut-over modes, including fresh runs with initial-drop flags. It remains through successful RENAME until final cleanup.

Recovery from an unresolved guard is operator-driven:

1. Stop further attempts and establish whether the old owner/server operation has finished.
2. Inspect the original, ghost and old table identities, schemas and contents, plus the changelog hint and last checkpoint. Use the actual names from the logs.
3. If the swap completed, the new original is live: do not repeat the ALTER or replay pre-swap changes into it.
4. If it did not, reconcile committed ghost changes with a safe replay boundary, or rebuild the migration after preserving evidence. A previous checkpoint alone may precede committed ghost changes.
5. Clear the guard only after reconciliation and choosing a recovery procedure. There is no force-clear flag.

`--cut-over-lock-timeout-seconds` limits metadata-lock waits and the final drain budget. It is not a hard end-to-end outage bound. No automatic crash recovery, failover certification or production-load benchmark is claimed.

## Tests

```sh
go test -short ./...
GH_OST_SINGLE_SESSION_TEST=1 go test -race -v ./go/logic \
  -run '^TestSingleSession.*Integration$' -count=1 -timeout=10m
```

The integrated suites use disposable MySQL 8.0.42 and 8.4 containers. They cover real row copy and streaming DML, a queued application writer across final COMMIT and RENAME, trigger installation without duplicate effects, trigger/rename failure after installation starts, GTID/strict-warning mode, checkpoint resume, lock-timeout retry with intervening writes, final replay rollback, server-rejected RENAME retry, and a successful RENAME whose response is replaced with a transport error. The last case also checks refusal to bypass the recovery guard. Response loss is deterministic injection after a real swap, not a network-proxy or power-loss test.

The replica suite uses real primary/replica pairs to check restored table names, replication state, failure cleanup, migration on a replica and revert. Existing schema/type fixtures can also run through this protocol with `./script/docker-gh-ost-replica-tests run -c single-session`; see [local tests](local-tests.md).
