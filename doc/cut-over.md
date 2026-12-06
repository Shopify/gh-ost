# Cut-over step

The cut-over is the final major step of the migration: it's the moment where your original table is pushed aside, and the ghost table (the one we secretly altered and operated on throughout the process) takes its place.

MySQL poses some limitations on how the table swap can take place. While it supports an atomic swap, it does not allow a connection to swap tables it holds under lock.

The [facebook OSC](https://www.facebook.com/notes/mysql-at-facebook/online-schema-change-for-mysql/430801045932/) tool documents this nicely. Look for **"Cut-over phase"**. The Facebook solution uses a non-atomic swap: the original table is first renamed and pushed aside, then the ghost table is renamed to take its place. In between the two renames there's a brief period of time where your table just does not exist, and queries will fail.

`gh-ost` solves this by using an atomic, two-step blocking swap: while one connection holds the lock, another attempts the atomic `RENAME`. The `RENAME` is guaranteed to not be executed prematurely by positioning a sentry table which blocks the `RENAME` operation until `gh-ost` is satisfied all is in order.

This solution either:
- executes successfully, in which case the tables are swapped atomically and pending connections are blocked for a brief period of time, proceeding to operate on the newly migrated table
- or fails, due to timeout or death of some connection, in which case we are naturally returning to pre-cut-over phase, where the original table is still in place and accessible. This releases the pending connections, which are able again to write to the table, and `gh-ost` is then able to make another attempt at the cut-over.

Also note:
- With `--migrate-on-replica` the cut-over is executed in exactly the same way as on master.
- With `--test-on-replica` the replication is first stopped; then the cut-over is executed just as on master, but then reverted (tables rename forth then back again).

Internals of the atomic cut-over are discussed in [Issue #82](https://github.com/github/gh-ost/issues/82).

At this time the command-line argument `--cut-over` is supported, and defaults to the atomic cut-over algorithm described above. Also supported is `--cut-over=two-step`, which uses the FB non-atomic algorithm. We recommend using the default cut-over that has been battle tested in our production environments.

### Single-session atomic cut-over (MySQL 8.0.13+)

Since MySQL 8.0.13, a session may `RENAME` tables it holds under `LOCK TABLES ... WRITE`. This lifts the limitation above, and `--cut-over=single-session-atomic` uses it to swap the tables from a single session, without a sentry table or a second, blocked `RENAME` session:

1. Lock the original and ghost tables, and a small marker table `gh-ost` creates for this purpose, `_original_ghm`: `LOCK TABLES original WRITE, ghost WRITE, _original_ghm WRITE`. Queries on the original table now block.
2. Apply the remaining binlog backlog to the ghost table, through the session that holds the locks. That session also writes a marker row to `_original_ghm`. Once `gh-ost` reads the marker back from the binlog, it knows the backlog has been applied.
3. Create the ghost triggers, if `--include-triggers` is set, and `RENAME TABLE original TO _original_del, ghost TO original`.
4. `UNLOCK TABLES`. Blocked queries proceed on the newly migrated table.

As with the atomic cut-over, pending connections either all see the old table or all see the new table, and the table never disappears. If anything fails before the `RENAME`, including the backlog not being applied within `--cut-over-lock-timeout-seconds`, `gh-ost` rolls back what the session left uncommitted and unlocks the tables without swapping them, and the original table is in place for the next cut-over attempt. The same goes for a `RENAME` that MySQL rejects, and the ghost triggers are dropped before unlocking, so they never fire on rows applied before the next attempt. If they can't be dropped, `gh-ost` aborts. If the `gh-ost` session dies while holding the locks, MySQL releases them, with the same outcome.

If the response to the `RENAME` is lost, `gh-ost` ends the session and checks which tables exist. The `RENAME` is atomic, so either both tables were renamed or neither was, and `gh-ost` carries on accordingly. If it can't tell, it aborts rather than retrying, and you should check whether `_original_gho` or `_original_del` exists before running it again.

Every step between locking and unlocking runs on that one session, so the cut-over needs no other connection while queries are blocked. The changelog table isn't locked, so `gh-ost`'s heartbeat, status and throttle writes carry on as usual.

`gh-ost` creates `_original_ghm` on startup and drops it when the migration completes. Like the changelog table, it's left behind if `gh-ost` fails or is killed, and the next run replaces it.

`gh-ost` checks the MySQL version on startup and refuses `--cut-over=single-session-atomic` on servers older than 8.0.13. MariaDB and servers whose version it can't parse, such as Aurora, are refused too.
