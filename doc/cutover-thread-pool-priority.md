# Thread pool priority during atomic cutover

gh-ost sets `thread_pool_high_prio_mode = 'statements'` on the atomic cutover lock, rename, check, kill, and binlog apply sessions. It first checks that the server exposes the variable and reports `thread_handling = 'pool-of-threads'`. gh-ost skips the priority setting on unsupported servers and when thread pooling is disabled.

These dedicated sessions get priority when reserved, before the original table is locked. The check session writes the changelog marker and verifies the rename and lock handoff. The apply worker switches to its reserved connection between batches before the original table is locked. The marker write and binlog drain share the cutover lock timeout.

If the drain fails, gh-ost unlocks the original table. As soon as MySQL acknowledges the unlock, gh-ost allows up to two more seconds for an in-flight apply COMMIT to return, even if lock-session cleanup stalls. A successful acknowledgment lets the serial apply worker continue and the cutover retry. If the response is lost or the grace period expires, gh-ost stops the migration to avoid replaying a batch that may have committed.

gh-ost restores the original priority value before each connection returns to its pool and discards the connection if restoration fails. A probe or assignment error fails the attempt before locking the table.

Row copying, binlog streaming, `ANALYZE TABLE`, and legacy two-step cutover are unchanged. No global variable changes are made. The database user must be allowed to read and set the session variables. Statement priority does not bypass metadata locks or replace cutover timeouts.

## Validation and rollout

Test atomic cutover on Percona with thread pooling enabled and disabled, and on a server without the priority variable. Check cutover duration, retry rates, and application query latency under load before broad rollout.

To roll back, use the previous gh-ost binary for new migrations. Running migrations retain their current executable. No global database settings need to be reverted.
