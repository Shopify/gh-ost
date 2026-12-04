package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"strings"
	"time"
)

// A dedicated connection keeps the priority change and its restoration on the
// same session. Returning an elevated session to the pool would affect row copy.
func (apl *Applier) beginCutOverTransaction() (*gosql.Tx, func(), error) {
	ctx := apl.migrationContext.GetContext()
	conn, err := apl.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	restore, err := apl.setCutOverThreadPoolPriority(ctx, conn)
	if err != nil {
		conn.Raw(func(any) error { return driver.ErrBadConn })
		conn.Close()
		return nil, nil, err
	}
	cleanupConnection := func() {
		if err := restore(); err != nil {
			apl.migrationContext.Log.Errorf("Failed to restore cut-over thread pool priority: %v", err)
			// Discard the session rather than leaking elevated priority into the pool.
			conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		conn.Close()
	}
	// Keep the existing cut-over transaction lifetime: cancellation must not
	// roll it back before the lock/unlock handshake has finished.
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		cleanupConnection()
		return nil, nil, err
	}
	return tx, func() { tx.Rollback(); cleanupConnection() }, nil
}

func (apl *Applier) setCutOverThreadPoolPriority(ctx context.Context, conn *gosql.Conn) (func() error, error) {
	noop := func() error { return nil }
	rows, err := conn.QueryContext(ctx, "SHOW SESSION VARIABLES WHERE Variable_name IN ('thread_handling', 'thread_pool_high_prio_mode')")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	variables := make(map[string]string)
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, err
		}
		variables[strings.ToLower(name)] = value
	}
	err = rows.Err()
	closeErr := rows.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	mode, supported := variables["thread_pool_high_prio_mode"]
	if !supported || !strings.EqualFold(variables["thread_handling"], "pool-of-threads") || strings.EqualFold(mode, "statements") {
		return noop, nil
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION thread_pool_high_prio_mode = 'statements'"); err != nil {
		return nil, err
	}
	apl.migrationContext.Log.Infof("Enabled thread_pool_high_prio_mode=statements for atomic cut-over session (previous value: %s)", mode)
	return func() error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := conn.ExecContext(ctx, "SET SESSION thread_pool_high_prio_mode = ?", mode)
		return err
	}, nil
}
