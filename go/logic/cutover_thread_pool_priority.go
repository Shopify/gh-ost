package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"strings"
)

// prepareCutOverThreadPoolPriority adds thread pool priority restoration to the reserved session's cleanup.
func (apl *Applier) prepareCutOverThreadPoolPriority(ctx context.Context, conn *gosql.Conn, restoreIdleTimeout func(context.Context)) (func(context.Context), error) {
	restorePriority, err := apl.setCutOverThreadPoolPriority(ctx, conn)
	if err != nil {
		// A failed SET may have reached the server.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return nil, err
	}
	return func(ctx context.Context) {
		if err := restorePriority(ctx); err != nil {
			// The session may have been killed or discarded during the handoff.
			if !errors.Is(err, gosql.ErrConnDone) && !errors.Is(err, driver.ErrBadConn) {
				apl.migrationContext.Log.Errorf("Failed to restore cut-over thread pool priority: %v", err)
			}
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			return
		}
		restoreIdleTimeout(ctx)
	}, nil
}

func (apl *Applier) setCutOverThreadPoolPriority(ctx context.Context, conn *gosql.Conn) (func(context.Context) error, error) {
	noop := func(context.Context) error { return nil }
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
	return func(ctx context.Context) error {
		_, err := conn.ExecContext(ctx, "SET SESSION thread_pool_high_prio_mode = ?", mode)
		return err
	}, nil
}
