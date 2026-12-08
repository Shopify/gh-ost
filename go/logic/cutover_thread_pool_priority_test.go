package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/stretchr/testify/require"
)

type cutOverThreadPoolPriorityLogger struct {
	base.Logger
	messages []string
}

func (l *cutOverThreadPoolPriorityLogger) Infof(format string, args ...interface{}) {
	l.messages = append(l.messages, fmt.Sprintf(format, args...))
}

type cutOverThreadPoolPriorityConnector struct {
	variables                    map[string]string
	connections                  []*cutOverThreadPoolPriorityConn
	queryErr, setErr, restoreErr error
	cancel                       context.CancelFunc
	failAt                       int
}

func (c *cutOverThreadPoolPriorityConnector) Driver() driver.Driver {
	return cutOverThreadPoolPriorityDriver{}
}
func (c *cutOverThreadPoolPriorityConnector) Connect(context.Context) (driver.Conn, error) {
	conn := &cutOverThreadPoolPriorityConn{owner: c, number: len(c.connections) + 1}
	c.connections = append(c.connections, conn)
	return conn, nil
}

type cutOverThreadPoolPriorityDriver struct{}

func (cutOverThreadPoolPriorityDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type cutOverThreadPoolPriorityConn struct {
	owner      *cutOverThreadPoolPriorityConnector
	statements []string
	args       [][]driver.NamedValue
	number     int
	closed     bool
}

func (c *cutOverThreadPoolPriorityConn) Prepare(string) (driver.Stmt, error) {
	return nil, driver.ErrSkip
}
func (c *cutOverThreadPoolPriorityConn) Close() error              { c.closed = true; return nil }
func (c *cutOverThreadPoolPriorityConn) Begin() (driver.Tx, error) { return nil, driver.ErrSkip }
func (c *cutOverThreadPoolPriorityConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.statements = append(c.statements, q)
	c.args = append(c.args, args)
	if len(args) > 0 {
		return nil, c.owner.restoreErr
	}
	if c.number == c.owner.failAt && c.owner.setErr != nil {
		return nil, c.owner.setErr
	}
	if c.number == c.owner.failAt && c.owner.cancel != nil {
		c.owner.cancel()
	}
	return driver.RowsAffected(0), nil
}
func (c *cutOverThreadPoolPriorityConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "@@session.wait_timeout") {
		return &cutOverThreadPoolPriorityRows{columns: []string{"wait_timeout"}, values: [][]driver.Value{{int64(100)}}}, nil
	}
	if c.number == c.owner.failAt && c.owner.queryErr != nil {
		return nil, c.owner.queryErr
	}
	rows := &cutOverThreadPoolPriorityRows{columns: []string{"Variable_name", "Value"}}
	for k, v := range c.owner.variables {
		rows.values = append(rows.values, []driver.Value{[]byte(k), []byte(v)})
	}
	return rows, nil
}

type cutOverThreadPoolPriorityRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r *cutOverThreadPoolPriorityRows) Columns() []string { return r.columns }
func (*cutOverThreadPoolPriorityRows) Close() error        { return nil }
func (r *cutOverThreadPoolPriorityRows) Next(dest []driver.Value) error {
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
			connector := &cutOverThreadPoolPriorityConnector{variables: map[string]string{"thread_handling": tc.handling}}
			if tc.mode != "" {
				connector.variables["thread_pool_high_prio_mode"] = tc.mode
			}
			db := gosql.OpenDB(connector)
			defer db.Close()
			db.SetMaxOpenConns(4)
			db.SetMaxIdleConns(4)
			apl := NewApplier(newTestMigrationContext())
			apl.cutOverDB = db
			apl.cutOverApplyDB = db
			logger := &cutOverThreadPoolPriorityLogger{Logger: apl.migrationContext.Log}
			apl.migrationContext.Log = logger
			for attempt := 0; attempt < 2; attempt++ {
				conns, err := apl.ReserveAtomicCutOverConns(context.Background())
				require.NoError(t, err)
				conns.Release()
			}
			require.Len(t, connector.connections, 4, "cleanup must release the connections back to the pool")
			for _, session := range connector.connections {
				if tc.wantSet {
					require.Equal(t, []string{
						"SET SESSION thread_pool_high_prio_mode = 'statements'",
						"SET SESSION thread_pool_high_prio_mode = ?",
						"SET SESSION thread_pool_high_prio_mode = 'statements'",
						"SET SESSION thread_pool_high_prio_mode = ?",
					}, session.statements)
					require.Equal(t, tc.mode, session.args[1][0].Value)
					require.Equal(t, tc.mode, session.args[3][0].Value)
				} else {
					require.Empty(t, session.statements)
				}
			}
			if tc.wantSet {
				require.Len(t, logger.messages, 8)
				for _, message := range logger.messages {
					require.Equal(t, "Enabled thread_pool_high_prio_mode=statements for atomic cut-over session (previous value: "+tc.mode+")", message)
				}
			} else {
				require.Empty(t, logger.messages)
			}
		})
	}
}

func TestCutOverThreadPoolPriorityErrors(t *testing.T) {
	sentinel := errors.New("priority setup failed")
	for _, failure := range []string{"query", "set", "restore"} {
		t.Run(failure, func(t *testing.T) {
			connector := &cutOverThreadPoolPriorityConnector{
				variables: map[string]string{"thread_handling": "pool-of-threads", "thread_pool_high_prio_mode": "transactions"},
				failAt:    2,
			}
			switch failure {
			case "query":
				connector.queryErr = sentinel
			case "set":
				connector.setErr = sentinel
			case "restore":
				connector.restoreErr = sentinel
			}
			db := gosql.OpenDB(connector)
			defer db.Close()
			apl := NewApplier(newTestMigrationContext())
			apl.cutOverDB = db
			apl.cutOverApplyDB = db
			logger := &cutOverThreadPoolPriorityLogger{Logger: apl.migrationContext.Log}
			apl.migrationContext.Log = logger

			conns, err := apl.ReserveAtomicCutOverConns(context.Background())
			if failure == "restore" {
				require.NoError(t, err)
				conns.Release()
				for _, session := range connector.connections {
					require.True(t, session.closed, "a connection whose priority could not be restored must be discarded")
				}
			} else {
				require.ErrorIs(t, err, sentinel)
				require.Nil(t, conns)
				require.Len(t, logger.messages, 1, "only the first session was enabled")
				require.Len(t, connector.connections, 2)
				first, failed := connector.connections[0], connector.connections[1]
				require.Equal(t, []string{
					"SET SESSION thread_pool_high_prio_mode = 'statements'",
					"SET SESSION thread_pool_high_prio_mode = ?",
				}, first.statements, "a partial reservation must restore earlier sessions")
				require.False(t, first.closed)
				require.True(t, failed.closed)
				require.Zero(t, db.Stats().InUse)
			}
		})
	}
}

func TestCutOverThreadPoolPriorityRestoredAfterReservationCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	connector := &cutOverThreadPoolPriorityConnector{
		variables: map[string]string{"thread_handling": "pool-of-threads", "thread_pool_high_prio_mode": "none"},
		failAt:    2,
		cancel:    cancel,
	}
	db := gosql.OpenDB(connector)
	defer db.Close()
	apl := NewApplier(newTestMigrationContext())
	apl.cutOverDB = db
	apl.cutOverApplyDB = db

	conns, err := apl.ReserveAtomicCutOverConns(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, conns)
	require.Len(t, connector.connections, 2)
	for _, session := range connector.connections {
		require.Equal(t, []string{
			"SET SESSION thread_pool_high_prio_mode = 'statements'",
			"SET SESSION thread_pool_high_prio_mode = ?",
		}, session.statements)
		require.Equal(t, "none", session.args[1][0].Value)
	}
	require.Zero(t, db.Stats().InUse)
}
