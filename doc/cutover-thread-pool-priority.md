# Thread pool priority during atomic cutover

gh-ost sets `thread_pool_high_prio_mode = 'statements'` on the atomic cutover lock, rename, check, and kill sessions. It first checks that the server exposes the variable and reports `thread_handling = 'pool-of-threads'`. Unsupported servers and servers without thread pooling keep their current behavior.

These dedicated sessions get priority when reserved, before the original table is locked. The check session uses it to verify the rename and the lock handoff. The kill session uses it to stop a rename on abort. gh-ost restores the original value before each connection returns to its pool and discards the connection if restoration fails. A probe or assignment error fails the attempt before locking the table.

Row copying, binlog streaming, `ANALYZE TABLE`, and legacy two-step cutover are unchanged. No global variable changes are made. The database user must be allowed to read and set the session variables. Statement priority does not bypass metadata locks or replace cutover timeouts.

## Validation and rollout

Test atomic cutover on Percona with thread pooling enabled and disabled, and on a server without the priority variable. Check cutover duration, retry rates, and application query latency under load before broad rollout.

To roll back, use the previous gh-ost binary for new migrations. Running migrations retain their current executable. No global database settings need to be reverted.
