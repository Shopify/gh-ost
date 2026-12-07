package logic

import (
	"context"
	dbSQL "database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/sql"
	mysqlDriver "github.com/go-sql-driver/mysql"
)

const singleSessionRecoveryHint = "single-session-cutover"

// An unknown COMMIT cannot change table names; an unknown RENAME can. Replica
// cleanup must distinguish them before deciding whether it can restart safely.
var errSingleSessionRenameIndeterminate = errors.New("single-session rename outcome is indeterminate")

func (mgtr *Migrator) handleSingleSessionCutOverResult(cutOverError error) error {
	if !mgtr.migrationContext.TestOnReplica {
		return nil
	}
	if errors.Is(cutOverError, errSingleSessionRenameIndeterminate) {
		// The durable guard and abort retain artifacts for manual resolution.
		// Neither blindly swapping back nor restarting replication is safe.
		return nil
	}
	if atomic.LoadInt64(&mgtr.migrationContext.CutOverCompleteFlag) != 0 {
		ctx, cancel := context.WithTimeout(context.Background(), singleSessionCleanupTimeout)
		defer cancel()
		if err := mgtr.applier.renameTablesRollback(ctx); err != nil {
			err = mgtr.singleSessionRecoveryError(fmt.Errorf("replica swapback failed; replication remains stopped: %w", err))
			mgtr.abort(err)
			return err
		}
	}
	if cutOverError == nil {
		// Match atomic test-on-replica: restored names, replication still stopped
		// so the runner can compare original and ghost contents.
		return nil
	}
	// A rejected or unattempted RENAME leaves the source names untouched. Even
	// an unknown COMMIT only affects the ghost; restart source replication while
	// the migration remains aborted to prevent replay of consumed events.
	if err := mgtr.hooksExecutor.OnStartReplication(); err != nil {
		mgtr.abort(err)
		return err
	}
	if mgtr.migrationContext.TestOnReplicaSkipReplicaStop {
		mgtr.migrationContext.Log.Warningf("--test-on-replica-skip-replica-stop enabled, we are not starting replication.")
		return nil
	}
	// Preserve restart retries, but do not use retryOperation: it refuses to
	// run after abort. Bound cleanup independently of the migration context.
	ctx, cancel := context.WithTimeout(context.Background(), singleSessionCleanupTimeout)
	defer cancel()
	var restartErr error
restart:
	for attempt := int64(0); attempt < mgtr.migrationContext.MaxRetries(); attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				restartErr = errors.Join(restartErr, ctx.Err())
				break restart
			case <-time.After(time.Second):
			}
		}
		if restartErr = mgtr.applier.startReplication(ctx); restartErr == nil {
			return nil
		}
	}
	restartErr = fmt.Errorf("restarting replication after single-session cut-over failure: %w", restartErr)
	mgtr.abort(restartErr)
	return restartErr
}

// Test hooks execute on the exclusive writer, including failed after lock cleanup
// and before normal queue processing resumes. Production leaves these nil.
type singleSessionMigratorHooks struct {
	beforeLock func()
	failed     func(error)
}

func (mgtr *Migrator) singleSessionRecoveryError(err error) error {
	return fmt.Errorf("single-session cut-over stopped; migration artifacts and any last safe checkpoint retained: %w. Do not resume, replay, rerun, or use --initially-drop-* automatically. Inspect the original, ghost and old table identities and reconcile committed binlog events before recovery; the changelog %q guard must only be cleared after manual verification", err, singleSessionRecoveryHint)
}

// The guard is durable before the first locked DML commit. It protects against
// process crashes as well as lost COMMIT/RENAME responses. Check it regardless of
// the newly selected cut-over mode so changing flags cannot bypass it.
func (mgtr *Migrator) checkSingleSessionRecoveryGuard() error {
	query := fmt.Sprintf("select value from %s.%s where hint = ?", sql.EscapeName(mgtr.migrationContext.DatabaseName), sql.EscapeName(mgtr.migrationContext.GetChangelogTableName()))
	var value string
	err := mgtr.applier.db.QueryRowContext(mgtr.migrationContext.GetContext(), query, singleSessionRecoveryHint).Scan(&value)
	if errors.Is(err, dbSQL.ErrNoRows) {
		return nil
	}
	var mysqlErr *mysqlDriver.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1146 {
		// Successful cleanup removes the changelog; normal revert still works.
		return nil
	}
	if err != nil {
		return fmt.Errorf("checking single-session recovery guard: %w", err)
	}
	if value != "safe-to-retry" {
		return mgtr.singleSessionRecoveryError(fmt.Errorf("unresolved durable cut-over guard: %q", value))
	}
	return nil
}

// singleSessionCutOver hands execution to the real writer. No SQL batch can be
// outstanding on another applier connection when that writer acquires the locks.
func (mgtr *Migrator) singleSessionCutOver() error {
	result := make(chan error, 1)
	ctx := mgtr.migrationContext.GetContext()
	select {
	case mgtr.singleSessionRequests <- result:
	case <-ctx.Done():
		return mgtr.checkAbort()
	}
	// Once accepted, wait for bounded owner cleanup even after cancellation.
	// Returning early would let Migrate tear down pools while the writer still
	// owns locks or is resolving the outcome of COMMIT/RENAME.
	return <-result
}

func (mgtr *Migrator) runSingleSessionCutOver() (err error) {
	atomic.StoreInt64(&mgtr.migrationContext.InCutOverCriticalSectionFlag, 1)
	defer atomic.StoreInt64(&mgtr.migrationContext.InCutOverCriticalSectionFlag, 0)
	atomic.StoreInt64(&mgtr.migrationContext.AllEventsUpToLockProcessedInjectedFlag, 0)
	if hooks := mgtr.singleSessionHooks; hooks != nil && hooks.beforeLock != nil {
		hooks.beforeLock()
	}
	// Cancellation during a hook must not acquire locks or start a new attempt.
	if err := mgtr.checkAbort(); err != nil {
		return err
	}
	ctx := mgtr.migrationContext.GetContext()
	session, err := mgtr.applier.ReserveSingleSessionCutOver(ctx)
	if err != nil {
		return err
	}
	guardWritten := false
	terminal := false
	defer func() {
		// Close releases locks before the writer can return to normal work.
		if closeErr := session.Close(); closeErr != nil {
			terminal = true
			err = errors.Join(err, fmt.Errorf("single-session owner cleanup: %w", closeErr))
		}
		if err == nil {
			return // Retain the successful cut-over guard until final cleanup.
		}
		if guardWritten && !terminal {
			// A known RENAME rejection is retryable only after the committed
			// drain is resumable. Without checkpoints, retain the guard even
			// across retries in this process which consume no further DML.
			if mgtr.singleSessionGuardNeedsRecovery && mgtr.migrationContext.Checkpoint {
				if checkpointErr := mgtr.checkpointSingleSessionProgress(true); checkpointErr != nil {
					terminal = true
					err = fmt.Errorf("could not checkpoint committed cut-over drain: %w", checkpointErr)
				} else {
					mgtr.singleSessionGuardNeedsRecovery = false
				}
			}
			if !mgtr.singleSessionGuardNeedsRecovery {
				if _, guardErr := mgtr.applier.WriteChangelog(singleSessionRecoveryHint, "safe-to-retry"); guardErr != nil {
					terminal = true
					err = fmt.Errorf("could not clear cut-over guard: %w", guardErr)
				}
			}
		}
		if terminal {
			err = mgtr.singleSessionRecoveryError(err)
			mgtr.abort(err) // synchronous: the outer cut-over retrier must not replay
		}
		if mgtr.singleSessionHooks != nil && mgtr.singleSessionHooks.failed != nil {
			mgtr.singleSessionHooks.failed(err)
		}
	}()
	if mgtr.migrationContext.Checkpoint {
		if err = mgtr.checkpointSingleSessionProgress(false); err != nil {
			return err
		}
	}
	if _, err = mgtr.applier.WriteChangelog(singleSessionRecoveryHint, "in-progress"); err != nil {
		// An uncertain guard write is harmless: no source event was consumed.
		return err
	}
	guardWritten = true
	if err = session.Lock(ctx); err != nil {
		return err
	}
	mgtr.migrationContext.Log.Infof("Single-session cut-over owns source and ghost locks on connection %d", session.ConnectionID())

	// The lock prevents any new source write. The binlog marker is written only
	// after acquisition, so its FIFO position covers every preceding source commit.
	challenge := fmt.Sprintf("%s:%d", AllEventsUpToLockProcessed, time.Now().UnixNano())
	if _, err = mgtr.applier.WriteChangelogState(challenge); err != nil {
		return err
	}
	atomic.StoreInt64(&mgtr.migrationContext.AllEventsUpToLockProcessedInjectedFlag, 1)
	drainCtx, cancel := context.WithTimeout(ctx, time.Duration(mgtr.migrationContext.CutOverLockTimeoutSeconds)*time.Second)
	defer cancel()
	if err = mgtr.drainSingleSessionEvents(drainCtx, challenge, func(events []*binlog.BinlogDMLEvent) error {
		mgtr.singleSessionGuardNeedsRecovery = true
		if err := session.ApplyDMLEventQueries(drainCtx, events); err != nil {
			// The batch has already been consumed. Even a known rollback cannot
			// resume the normal queue without losing those events. Never retry it.
			terminal = true
			return err
		}
		return nil
	}); err != nil {
		// With checkpoints a deadline may leave a partially applied source
		// transaction. Retain the guard rather than permit replay from an older
		// transaction boundary. Without checkpoints, committed batches are safe
		// to continue in this same process; a failed apply is always terminal.
		terminal = terminal || (mgtr.singleSessionGuardNeedsRecovery && mgtr.migrationContext.Checkpoint) || mgtr.checkAbort() != nil
		return err
	}
	if mgtr.migrationContext.IncludeTriggers && len(mgtr.migrationContext.Triggers) > 0 {
		// CREATE TRIGGER may partially succeed or lose its response. Once it is
		// attempted, never resume replay through a possibly trigger-bearing ghost.
		terminal = true
		if err = session.CreateTriggers(ctx); err != nil {
			return err
		}
	}
	mgtr.migrationContext.RenameTablesStartTime = time.Now()
	err = session.Rename(ctx)
	mgtr.migrationContext.RenameTablesEndTime = time.Now()
	if err != nil {
		if errors.Is(err, ErrSingleSessionIndeterminate) {
			terminal = true
			err = errors.Join(errSingleSessionRenameIndeterminate, err)
		}
		return err
	}
	// Stop the writer before releasing ownership, not later on the orchestration
	// goroutine: queued events must never be applied to a potentially renamed table.
	atomic.StoreInt64(&mgtr.migrationContext.CutOverCompleteFlag, 1)
	return nil
}

// checkpointSingleSessionProgress runs on the paused writer. Unlike Checkpoint,
// it must not wait for reader progress which this same goroutine would have to
// apply. Persist only the already acknowledged transaction boundary.
func (mgtr *Migrator) checkpointSingleSessionProgress(required bool) error {
	mgtr.applier.CurrentCoordinatesMutex.Lock()
	defer mgtr.applier.CurrentCoordinatesMutex.Unlock()
	coords := mgtr.applier.AppliedTransactionCoordinates
	mgtr.applier.LastIterationRangeMutex.Lock()
	defer mgtr.applier.LastIterationRangeMutex.Unlock()
	if coords == nil || coords.IsEmpty() || mgtr.applier.LastIterationRangeMinValues == nil || mgtr.applier.LastIterationRangeMaxValues == nil {
		if required {
			return errors.New("no complete transaction/range available for a safe cut-over retry checkpoint")
		}
		return nil
	}
	chk := &Checkpoint{
		LastTrxCoords:     coords.Clone(),
		Iteration:         mgtr.migrationContext.GetIteration(),
		IterationRangeMin: mgtr.applier.LastIterationRangeMinValues.Clone(),
		IterationRangeMax: mgtr.applier.LastIterationRangeMaxValues.Clone(),
		RowsCopied:        atomic.LoadInt64(&mgtr.migrationContext.TotalRowsCopied),
		DMLApplied:        atomic.LoadInt64(&mgtr.migrationContext.TotalDMLEventsApplied),
	}
	ctx, cancel := context.WithTimeout(mgtr.migrationContext.GetContext(), checkpointTimeout)
	defer cancel()
	_, err := mgtr.applier.WriteCheckpoint(ctx, chk)
	return err
}

func (mgtr *Migrator) drainSingleSessionEvents(ctx context.Context, challenge string, applyDML func([]*binlog.BinlogDMLEvent) error) error {
	for {
		if mgtr.lastLockProcessed != nil && mgtr.lastLockProcessed.state == challenge {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event := <-mgtr.applyEventsQueue:
			if event.lockProcessed != nil {
				mgtr.lastLockProcessed = event.lockProcessed
				continue
			}
			//nolint:contextcheck // applyDML carries ctx; non-DML writeFunc callbacks use MigrationContext's parent context.
			if err := mgtr.onApplyEventStructWithApplier(event, applyDML); err != nil {
				return err
			}
		}
	}
}
