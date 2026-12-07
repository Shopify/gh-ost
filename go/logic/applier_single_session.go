/*
   Copyright 2025 GitHub Inc.
   See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/sql"
	drivermysql "github.com/go-sql-driver/mysql"
)

// ErrSingleSessionIndeterminate means a COMMIT or RENAME was sent without a
// definitive server response. Do not replay the batch or retry the cutover;
// reconcile the tables and replay coordinates externally first.
var ErrSingleSessionIndeterminate = errors.New("single-session cutover outcome is indeterminate")

type singleSessionApplierHooks struct {
	afterLock    func(context.Context, *gosql.Conn) error
	beforeCommit func(context.Context, *gosql.Conn) error
	renameResult func(error) error
}

// singleSessionCutOver owns one connection for Lock, ApplyDMLEventQueries, then
// Rename. The writer must stop on any error and defer Close after reservation.
// Earlier committed batches remain committed if a later operation fails.
type singleSessionCutOver struct {
	applier      *Applier
	db           *gosql.DB
	conn         *gosql.Conn
	connectionID int64
	renamed      bool
}

const singleSessionCleanupTimeout = 5 * time.Second

// ReserveSingleSessionCutOver opens a dedicated pool rather than competing with
// ordinary applier workers for connections. It does not lock any tables.
func (apl *Applier) ReserveSingleSessionCutOver(ctx context.Context) (_ *singleSessionCutOver, err error) {
	uri := apl.connectionConfig.GetDBUri(apl.migrationContext.DatabaseName) + "&multiStatements=true"
	db, err := gosql.Open("mysql", uri)
	if err != nil {
		return nil, fmt.Errorf("single-session reserve: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	owner := &singleSessionCutOver{applier: apl, db: db}
	//nolint:contextcheck // Close intentionally uses an independent bounded cleanup context so teardown runs even if ctx is canceled.
	defer func() {
		if err != nil {
			err = errors.Join(err, owner.Close())
		}
	}()
	owner.conn, err = db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("single-session reserve: %w", err)
	}
	if err = owner.conn.QueryRowContext(ctx, "SELECT /* gh-ost */ CONNECTION_ID()").Scan(&owner.connectionID); err != nil {
		return nil, fmt.Errorf("single-session identify: %w", err)
	}
	// Binlog DML uses UTC, matching ApplyDMLEventQueries, regardless of the
	// bulk-copy timezone. Never issue BEGIN after LOCK TABLES: it unlocks.
	query := fmt.Sprintf("SET /* gh-ost */ SESSION time_zone = '+00:00', %s, autocommit = 0, lock_wait_timeout = %d",
		apl.generateSqlModeQuery(), apl.migrationContext.CutOverLockTimeoutSeconds)
	if _, err = owner.conn.ExecContext(ctx, query); err != nil {
		return nil, fmt.Errorf("single-session configure: %w", err)
	}
	return owner, nil
}

// ConnectionID is the MySQL owner session, available before acquiring locks.
func (owner *singleSessionCutOver) ConnectionID() int64 { return owner.connectionID }

func (owner *singleSessionCutOver) table(name string) string {
	return sql.EscapeName(owner.applier.migrationContext.DatabaseName) + "." + sql.EscapeName(name)
}

// Lock excludes writers and readers of both original and ghost. lock_wait_timeout
// bounds server metadata-lock waits, not total lock duration or network delays.
func (owner *singleSessionCutOver) Lock(ctx context.Context) error {
	mctx := owner.applier.migrationContext
	query := "LOCK /* gh-ost */ TABLES " + owner.table(mctx.OriginalTableName) + " WRITE, " + owner.table(mctx.GetGhostTableName()) + " WRITE"
	mctx.LockTablesStartTime = time.Now()
	if _, err := owner.conn.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("single-session lock: %w", err)
	}
	if hooks := owner.applier.singleSessionHooks; hooks != nil && hooks.afterLock != nil {
		return hooks.afterLock(ctx, owner.conn)
	}
	return nil
}

// ApplyDMLEventQueries uses the real DML builders and executes on the lock owner.
// COMMIT preserves explicit LOCK TABLES locks. Counters are published only after
// acknowledgment; the caller may advance replay coordinates only after success.
// On failure, Close rolls back the batch before releasing locks.
func (owner *singleSessionCutOver) ApplyDMLEventQueries(ctx context.Context, events []*binlog.BinlogDMLEvent) error {
	if len(events) == 0 {
		return nil
	}
	delta, err := owner.applier.executeDMLEventBatch(ctx, owner.conn, owner.conn, events)
	if err == nil {
		if hooks := owner.applier.singleSessionHooks; hooks != nil && hooks.beforeCommit != nil {
			err = hooks.beforeCommit(ctx, owner.conn)
		}
	}
	if err != nil {
		return fmt.Errorf("single-session apply: %w", err)
	}
	// A context cancelled before the attempt cannot have committed this batch.
	if err = ctx.Err(); err != nil {
		return fmt.Errorf("single-session commit: %w", err)
	}
	if _, err = owner.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return singleSessionOutcomeError("commit", err)
	}
	mctx := owner.applier.migrationContext
	atomic.AddInt64(&mctx.TotalDMLEventsApplied, int64(len(events)))
	if mctx.CountTableRows {
		atomic.AddInt64(&mctx.RowsDeltaEstimate, delta)
	}
	return nil
}

// CreateTriggers installs the original trigger definitions on the lock owner.
// It must run after the final DML drain: replay must never fire ghost triggers.
func (owner *singleSessionCutOver) CreateTriggers(ctx context.Context) error {
	return owner.applier.createTriggers(ctx, owner.applier.migrationContext.GetGhostTableName(), owner.conn.ExecContext)
}

// Rename swaps the tables on the lock-owning connection.
func (owner *singleSessionCutOver) Rename(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("single-session rename: %w", err)
	}
	mctx := owner.applier.migrationContext
	query := "RENAME /* gh-ost */ TABLE " + owner.table(mctx.OriginalTableName) + " TO " + owner.table(mctx.GetOldTableName()) + ", " +
		owner.table(mctx.GetGhostTableName()) + " TO " + owner.table(mctx.OriginalTableName)
	_, err := owner.conn.ExecContext(ctx, query)
	if hooks := owner.applier.singleSessionHooks; hooks != nil && hooks.renameResult != nil {
		err = hooks.renameResult(err)
	}
	if err != nil {
		return singleSessionOutcomeError("rename", err)
	}
	owner.renamed = true
	return nil
}

func singleSessionOutcomeError(phase string, err error) error {
	wrapped := fmt.Errorf("single-session %s: %w", phase, err)
	var serverErr *drivermysql.MySQLError
	if errors.As(err, &serverErr) {
		return wrapped
	}
	return errors.Join(ErrSingleSessionIndeterminate, wrapped)
}

// Close uses an independent bounded cleanup context even after cancellation.
// UNLOCK can implicitly commit, so failed ROLLBACK must never be followed by
// UNLOCK. The physical connection is discarded on every path, not pooled.
func (owner *singleSessionCutOver) Close() error {
	var closeErr error
	if owner.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), singleSessionCleanupTimeout)
		defer cancel()
		if !owner.renamed {
			if _, err := owner.conn.ExecContext(ctx, "ROLLBACK"); err != nil {
				closeErr = fmt.Errorf("single-session cleanup rollback: %w", err)
			}
		}
		if closeErr == nil {
			if _, err := owner.conn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
				closeErr = fmt.Errorf("single-session cleanup unlock: %w", err)
			}
		}
		if err := owner.conn.Raw(func(any) error { return driver.ErrBadConn }); err != nil && !errors.Is(err, driver.ErrBadConn) && !errors.Is(err, gosql.ErrConnDone) {
			closeErr = errors.Join(closeErr, fmt.Errorf("single-session discard: %w", err))
		}
		if err := owner.conn.Close(); err != nil && !errors.Is(err, gosql.ErrConnDone) {
			closeErr = errors.Join(closeErr, fmt.Errorf("single-session close: %w", err))
		}
		owner.conn = nil
	}
	if owner.db != nil {
		closeErr = errors.Join(closeErr, owner.db.Close())
		owner.db = nil
	}
	return closeErr
}
