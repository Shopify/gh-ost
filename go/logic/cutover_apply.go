package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/binlog"
)

var errCutOverApplyCommitUnknown = errors.New("cut-over binlog batch commit outcome is unknown")

const cutOverApplyCommitGrace = 2 * time.Second

type cutOverApplyCommit struct {
	done   chan struct{}
	cancel context.CancelFunc
}

// cutOverApply owns the reserved session while the serial apply worker uses it.
// Cancellation is independent of the migration context so cleanup can unlock first.
type cutOverApply struct {
	ctx    context.Context //nolint:containedctx // The worker and cut-over cleanup share this attempt lifetime.
	cancel context.CancelFunc
	conn   *gosql.Conn
	marker atomic.Pointer[string]
	failed chan error
	mu     sync.Mutex
	err    error

	commitMu   sync.Mutex
	committing *cutOverApplyCommit
}

// The worker refreshes the connections between batches, then takes ownership
// of the apply connection. No DML can race the refresh or precede the handoff.
func (mgtr *Migrator) startCutOverApply(ctx context.Context, apply *cutOverApply, refresh func(context.Context) error) error {
	ready := make(chan error, 1)
	handoff := tableWriteFunc(func() error {
		apply.mu.Lock()
		defer apply.mu.Unlock()
		err := ctx.Err()
		if err == nil {
			err = refresh(ctx)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			mgtr.cutOverApply.Store(apply)
		}
		ready <- err
		return nil
	})
	select {
	case mgtr.applyEventsQueue <- newApplyEventStructByFunc(&handoff):
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ready:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (mgtr *Migrator) stopCutOverApply(apply *cutOverApply) error {
	// The lock session has finished. Stop pre-COMMIT work immediately, but
	// give a COMMIT already in flight time to return on the same connection.
	apply.commitMu.Lock()
	apply.cancel()
	committing := apply.committing
	apply.commitMu.Unlock()
	if committing != nil {
		timer := time.NewTimer(cutOverApplyCommitGrace)
		select {
		case <-committing.done:
		case <-timer.C:
			committing.cancel()
		}
		timer.Stop()
	}

	apply.mu.Lock()
	defer apply.mu.Unlock()
	mgtr.cutOverApply.CompareAndSwap(apply, nil)
	return apply.err
}

func (mgtr *Migrator) applyDMLEventBatch(events []*binlog.BinlogDMLEvent) error {
	if apply := mgtr.cutOverApply.Load(); apply != nil {
		apply.mu.Lock()
		if apply.ctx.Err() == nil {
			err := mgtr.applier.applyDMLEventQueries(apply.ctx, apply.conn, events, apply)
			if errors.Is(err, errCutOverApplyCommitUnknown) {
				apply.err = err
				mgtr.abort(err)
				apply.mu.Unlock()
				return err
			}
			if err != nil && apply.ctx.Err() == nil && retireDeadApplyConnection(apply.conn) {
				apply.failed <- fmt.Errorf("reserved cut-over apply connection failed before COMMIT: %w", err)
				apply.mu.Unlock()
				// Keep the batch on the worker until the lock session unlocks.
				// The next retry can then check out a fresh shared connection.
				<-apply.ctx.Done()
				return err
			}
			apply.mu.Unlock()
			return err
		}
		apply.mu.Unlock()
	}
	return mgtr.applier.ApplyDMLEventQueries(events)
}

// A driver can invalidate its socket without database/sql having discarded the
// connection yet. Raw checks that state locally and discards it if necessary.
func retireDeadApplyConnection(conn *gosql.Conn) bool {
	err := conn.Raw(func(raw any) error {
		if validator, ok := raw.(driver.Validator); ok && !validator.IsValid() {
			return driver.ErrBadConn
		}
		return nil
	})
	return errors.Is(err, gosql.ErrConnDone) || errors.Is(err, driver.ErrBadConn)
}

// Tests can simulate the server committing but the client losing the response.
var execCutOverCommit = func(ctx context.Context, conn *gosql.Conn) error {
	_, err := conn.ExecContext(ctx, "COMMIT")
	return err
}

func (apply *cutOverApply) commit(ctx context.Context) error {
	apply.commitMu.Lock()
	if err := ctx.Err(); err != nil {
		apply.commitMu.Unlock()
		return err
	}
	commitCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	committing := &cutOverApplyCommit{done: make(chan struct{}), cancel: cancel}
	apply.committing = committing
	apply.commitMu.Unlock()
	defer func() {
		cancel()
		apply.commitMu.Lock()
		apply.committing = nil
		close(committing.done)
		apply.commitMu.Unlock()
	}()

	// Once COMMIT is attempted, an I/O error cannot prove it rolled back.
	if err := execCutOverCommit(commitCtx, apply.conn); err != nil {
		return fmt.Errorf("%w: %w", errCutOverApplyCommitUnknown, err)
	}
	return nil
}

// Only the reserved connection needs cancellable transaction finalization.
// database/sql has no CommitContext or RollbackContext.
func beginDMLBatch(ctx context.Context, conn *gosql.Conn, apply *cutOverApply) (dmlBatchQuerier, func() error, func(), error) {
	if apply == nil {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return nil, nil, nil, err
		}
		return tx, tx.Commit, func() { _ = tx.Rollback() }, nil
	}

	discard := func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }) }
	if _, err := conn.ExecContext(ctx, "START TRANSACTION"); err != nil {
		discard()
		return nil, nil, nil, err
	}
	finished := false
	commit := func() error {
		err := apply.commit(ctx)
		if errors.Is(err, errCutOverApplyCommitUnknown) {
			discard()
		} else if err != nil {
			// Cleanup won the race to stop the worker before COMMIT began.
			// Leave rollback responsible for retiring the transaction.
			return err
		}
		finished = true
		return err
	}
	rollback := func() {
		if !finished {
			if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
				discard()
			}
		}
	}
	return conn, commit, rollback, nil
}
