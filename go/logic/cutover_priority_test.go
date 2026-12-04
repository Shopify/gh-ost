package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/stretchr/testify/require"
)

type cutOverPriorityLogger struct {
	base.Logger
	messages []string
}

func (l *cutOverPriorityLogger) Infof(format string, args ...interface{}) {
	l.messages = append(l.messages, fmt.Sprintf(format, args...))
}

type cutOverPriorityConnector struct {
	variables                              map[string]string
	connections                            []*cutOverPriorityConn
	queryErr, setErr, restoreErr, beginErr error
}

func (c *cutOverPriorityConnector) Driver() driver.Driver { return cutOverPriorityDriver{} }
func (c *cutOverPriorityConnector) Connect(context.Context) (driver.Conn, error) {
	conn := &cutOverPriorityConn{owner: c}
	c.connections = append(c.connections, conn)
	return conn, nil
}

type cutOverPriorityDriver struct{}

func (cutOverPriorityDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type cutOverPriorityConn struct {
	owner              *cutOverPriorityConnector
	statements         []string
	args               [][]driver.NamedValue
	closed, rolledBack bool
}

func (c *cutOverPriorityConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *cutOverPriorityConn) Close() error                        { c.closed = true; return nil }
func (c *cutOverPriorityConn) Begin() (driver.Tx, error)           { return c, c.owner.beginErr }
func (c *cutOverPriorityConn) Commit() error                       { return nil }
func (c *cutOverPriorityConn) Rollback() error                     { c.rolledBack = true; return nil }
func (c *cutOverPriorityConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.statements = append(c.statements, q)
	c.args = append(c.args, args)
	if len(args) > 0 {
		return nil, c.owner.restoreErr
	}
	return driver.RowsAffected(0), c.owner.setErr
}
func (c *cutOverPriorityConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.owner.queryErr != nil {
		return nil, c.owner.queryErr
	}
	rows := &cutOverPriorityRows{}
	for k, v := range c.owner.variables {
		rows.values = append(rows.values, []driver.Value{[]byte(k), []byte(v)})
	}
	return rows, nil
}

type cutOverPriorityRows struct {
	values [][]driver.Value
	index  int
}

func (*cutOverPriorityRows) Columns() []string { return []string{"Variable_name", "Value"} }
func (*cutOverPriorityRows) Close() error      { return nil }
func (r *cutOverPriorityRows) Next(dest []driver.Value) error {
	if r.index == len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

func TestCutOverThreadPoolPriorityAndRestoration(t *testing.T) {
	for _, tc := range []struct {
		name, handling, mode string
		wantSet              bool
	}{
		{"unsupported", "one-thread-per-connection", "", false},
		{"pool without priority support", "pool-of-threads", "", false},
		{"thread pool disabled", "one-thread-per-connection", "transactions", false},
		{"transactions", "pool-of-threads", "transactions", true},
		{"none", "pool-of-threads", "none", true},
		{"already statements", "pool-of-threads", "statements", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connector := &cutOverPriorityConnector{variables: map[string]string{"thread_handling": tc.handling}}
			if tc.mode != "" {
				connector.variables["thread_pool_high_prio_mode"] = tc.mode
			}
			db := gosql.OpenDB(connector)
			defer db.Close()
			db.SetMaxOpenConns(1)
			apl := NewApplier(newTestMigrationContext())
			apl.db = db
			logger := &cutOverPriorityLogger{Logger: apl.migrationContext.Log}
			apl.migrationContext.Log = logger
			for attempt := 0; attempt < 2; attempt++ {
				tx, cleanup, err := apl.beginCutOverTransaction()
				require.NoError(t, err)
				require.NotNil(t, tx)
				session := connector.connections[0]
				before := len(session.statements)
				cleanup()
				require.True(t, session.rolledBack)
				if tc.wantSet {
					require.Equal(t, "SET SESSION thread_pool_high_prio_mode = 'statements'", session.statements[before-1])
					require.Equal(t, "SET SESSION thread_pool_high_prio_mode = ?", session.statements[before])
					require.Equal(t, tc.mode, session.args[before][0].Value)
				} else {
					require.Empty(t, session.statements)
				}
			}
			if tc.wantSet {
				require.Equal(t, []string{
					"Enabled thread_pool_high_prio_mode=statements for atomic cut-over session (previous value: " + tc.mode + ")",
					"Enabled thread_pool_high_prio_mode=statements for atomic cut-over session (previous value: " + tc.mode + ")",
				}, logger.messages)
			} else {
				require.Empty(t, logger.messages)
			}
			require.Len(t, connector.connections, 1, "cleanup must release the connection back to the pool")
		})
	}
}

func TestCutOverPrioritySetupFailureSignalsWaiters(t *testing.T) {
	sentinel := errors.New("priority query failed")
	connector := &cutOverPriorityConnector{queryErr: sentinel}
	db := gosql.OpenDB(connector)
	defer db.Close()
	apl := NewApplier(newTestMigrationContext())
	apl.db = db
	sessionIDs := make(chan int64, 2)
	renamed := make(chan error, 2)
	require.ErrorIs(t, apl.AtomicCutoverRename(sessionIDs, renamed), sentinel)
	require.Len(t, sessionIDs, 1)
	require.Equal(t, int64(-1), <-sessionIDs)
	require.Len(t, renamed, 1)
	require.ErrorIs(t, <-renamed, sentinel)
	locked := make(chan error, 2)
	var renameID int64
	require.ErrorIs(t, apl.AtomicCutOverMagicLock(sessionIDs, locked, make(chan bool, 2), make(chan error, 2), &renameID), sentinel)
	require.Len(t, locked, 1)
	require.ErrorIs(t, <-locked, sentinel)
}

func TestCutOverPriorityErrors(t *testing.T) {
	sentinel := errors.New("priority setup failed")
	for _, failure := range []string{"query", "set", "begin", "restore"} {
		t.Run(failure, func(t *testing.T) {
			connector := &cutOverPriorityConnector{variables: map[string]string{"thread_handling": "pool-of-threads", "thread_pool_high_prio_mode": "transactions"}}
			switch failure {
			case "query":
				connector.queryErr = sentinel
			case "set":
				connector.setErr = sentinel
			case "begin":
				connector.beginErr = sentinel
			case "restore":
				connector.restoreErr = sentinel
			}
			db := gosql.OpenDB(connector)
			defer db.Close()
			apl := NewApplier(newTestMigrationContext())
			apl.db = db
			logger := &cutOverPriorityLogger{Logger: apl.migrationContext.Log}
			apl.migrationContext.Log = logger
			tx, cleanup, err := apl.beginCutOverTransaction()
			if failure == "restore" {
				require.NoError(t, err)
				cleanup()
			} else {
				require.ErrorIs(t, err, sentinel)
				require.Nil(t, tx)
				require.Nil(t, cleanup)
			}
			if failure == "query" || failure == "set" {
				require.Empty(t, logger.messages, "failed setup must not log enabled priority")
			}
			if failure != "begin" {
				require.True(t, connector.connections[0].closed, "failed initialization/restoration must discard the session")
			}
		})
	}
}
