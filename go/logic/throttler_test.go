/*
   Copyright 2022 GitHub Inc.
         See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/github/gh-ost/go/base"
)

func newTestThrottler() *Throttler {
	migrationContext := base.NewMigrationContext()
	return NewThrottler(migrationContext, NewApplier(migrationContext), NewInspector(migrationContext), "test")
}

func TestThrottleReturnsWhenNotThrottled(t *testing.T) {
	thlr := newTestThrottler()
	// not throttled by default — should return immediately
	done := make(chan struct{})
	go func() {
		thlr.throttle(nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("throttle() did not return when not throttled")
	}
}

func TestThrottleBlocksWhileThrottled(t *testing.T) {
	thlr := newTestThrottler()
	thlr.migrationContext.SetThrottled(true, "test", base.NoThrottleReasonHint)

	done := make(chan struct{})
	go func() {
		thlr.throttle(nil)
		close(done)
	}()

	// should still be blocking after 300ms
	select {
	case <-done:
		t.Fatal("throttle() returned while still throttled")
	case <-time.After(300 * time.Millisecond):
	}

	// unthrottle — should unblock within the next 250ms sleep cycle
	thlr.migrationContext.SetThrottled(false, "", base.NoThrottleReasonHint)
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("throttle() did not return after unthrottling")
	}
}

func TestThrottleReturnsOnContextCancellation(t *testing.T) {
	thlr := newTestThrottler()
	thlr.migrationContext.SetThrottled(true, "test", base.NoThrottleReasonHint)

	done := make(chan struct{})
	go func() {
		thlr.throttle(nil)
		close(done)
	}()

	// should be blocked
	select {
	case <-done:
		t.Fatal("throttle() returned before context was cancelled")
	case <-time.After(300 * time.Millisecond):
	}

	thlr.migrationContext.CancelContext()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("throttle() did not return after context cancellation")
	}
}

func TestThrottleCallsOnThrottledCallback(t *testing.T) {
	thlr := newTestThrottler()
	thlr.migrationContext.SetThrottled(true, "test", base.NoThrottleReasonHint)

	var callCount atomic.Int32
	done := make(chan struct{})
	go func() {
		thlr.throttle(func() { callCount.Add(1) })
		close(done)
	}()

	// wait long enough for at least two callback invocations
	time.Sleep(700 * time.Millisecond)
	assert.GreaterOrEqual(t, callCount.Load(), int32(2))

	thlr.migrationContext.CancelContext()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("throttle() did not return after context cancellation")
	}
}

type throttleMetricsSpy struct {
	gaugeNames      []string
	gaugeValues     []float64
	histogramNames  []string
	histogramValues []float64
	countNames      []string
	countValues     []int64
	tags            [][]string
}

func (s *throttleMetricsSpy) Gauge(name string, value float64, tags ...string) {
	s.gaugeNames = append(s.gaugeNames, name)
	s.gaugeValues = append(s.gaugeValues, value)
	s.tags = append(s.tags, append([]string(nil), tags...))
}

func (s *throttleMetricsSpy) Count(name string, value int64, tags ...string) {
	s.countNames = append(s.countNames, name)
	s.countValues = append(s.countValues, value)
	s.tags = append(s.tags, append([]string(nil), tags...))
}

func (s *throttleMetricsSpy) Histogram(name string, value float64, tags ...string) {
	s.histogramNames = append(s.histogramNames, name)
	s.histogramValues = append(s.histogramValues, value)
	s.tags = append(s.tags, append([]string(nil), tags...))
}

func TestRecordThrottleMetricsEmitsOneIntervalMetricOnThrottleExit(t *testing.T) {
	thlr := newTestThrottler()
	spy := &throttleMetricsSpy{}
	thlr.migrationContext.Metrics = spy
	startedAt := time.Unix(100, 0)

	thlr.recordThrottleMetrics(false, true, "commanded by user", startedAt)
	thlr.recordThrottleMetrics(true, true, "commanded by user", startedAt.Add(500*time.Millisecond))
	thlr.recordThrottleMetrics(true, true, "commanded by user", startedAt.Add(1100*time.Millisecond))
	thlr.recordThrottleMetrics(true, false, "", startedAt.Add(2500*time.Millisecond))

	require.Equal(t, []string{"throttle.active", "throttle.active", "throttle.active"}, spy.gaugeNames)
	require.Equal(t, []float64{1, 1, 0}, spy.gaugeValues)
	require.Equal(t, []string{"throttle.duration_milliseconds"}, spy.histogramNames)
	require.Equal(t, []float64{2500}, spy.histogramValues)
	require.Equal(t, []string{"throttle.events_total"}, spy.countNames)
	require.Equal(t, []int64{1}, spy.countValues)
	require.Len(t, spy.tags, 5)
	assert.Equal(t, []string{"reason:commanded by user"}, spy.tags[3])
	assert.Equal(t, []string{"reason:commanded by user"}, spy.tags[4])
}

type throttleQueryConnector struct {
	queryFunc func(query string) (driver.Rows, error)
}

func (c *throttleQueryConnector) Driver() driver.Driver { return throttleQueryDriver{} }
func (c *throttleQueryConnector) Connect(context.Context) (driver.Conn, error) {
	return &throttleQueryConn{queryFunc: c.queryFunc}, nil
}

type throttleQueryDriver struct{}

func (throttleQueryDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type throttleQueryConn struct {
	queryFunc func(query string) (driver.Rows, error)
}

func (*throttleQueryConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (*throttleQueryConn) Close() error                        { return nil }
func (*throttleQueryConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }
func (c *throttleQueryConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	return c.queryFunc(query)
}

type throttleQueryRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r *throttleQueryRows) Columns() []string { return r.columns }
func (*throttleQueryRows) Close() error        { return nil }
func (r *throttleQueryRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

func TestCollectGeneralThrottleMetricsThrottleQuery(t *testing.T) {
	cases := []struct {
		name           string
		queryFunc      func(string) (driver.Rows, error)
		wantThrottled  bool
		wantReason     string
		wantReasonHint base.ThrottleReasonHint
	}{
		{
			name: "positive result throttles",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"res"}, values: [][]driver.Value{{int64(1)}}}, nil
			},
			wantThrottled:  true,
			wantReason:     "throttle-query",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "zero result does not throttle",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"res"}, values: [][]driver.Value{{int64(0)}}}, nil
			},
			wantThrottled:  false,
			wantReason:     "",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "negative result does not throttle",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"res"}, values: [][]driver.Value{{int64(-1)}}}, nil
			},
			wantThrottled:  false,
			wantReason:     "",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "query execution error fails closed",
			queryFunc: func(string) (driver.Rows, error) {
				return nil, errors.New("Error 1146: Table 'test.missing' doesn't exist")
			},
			wantThrottled:  true,
			wantReason:     "throttle-query error",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "no rows fails closed",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"res"}}, nil
			},
			wantThrottled:  true,
			wantReason:     "throttle-query error",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "NULL value fails closed",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"res"}, values: [][]driver.Value{{nil}}}, nil
			},
			wantThrottled:  true,
			wantReason:     "throttle-query error",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "non-integer value fails closed",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"res"}, values: [][]driver.Value{{"not-an-int"}}}, nil
			},
			wantThrottled:  true,
			wantReason:     "throttle-query error",
			wantReasonHint: base.NoThrottleReasonHint,
		},
		{
			name: "multiple columns fail closed",
			queryFunc: func(string) (driver.Rows, error) {
				return &throttleQueryRows{columns: []string{"a", "b"}, values: [][]driver.Value{{int64(0), int64(0)}}}, nil
			},
			wantThrottled:  true,
			wantReason:     "throttle-query error",
			wantReasonHint: base.NoThrottleReasonHint,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var seenQuery string
			db := gosql.OpenDB(&throttleQueryConnector{
				queryFunc: func(q string) (driver.Rows, error) {
					seenQuery = q
					return tc.queryFunc(q)
				},
			})
			defer db.Close()

			thlr := newTestThrottler()
			thlr.applier.db = db
			thlr.migrationContext.SetThrottleQuery("select 1")

			require.NoError(t, thlr.collectGeneralThrottleMetrics())
			assert.Equal(t, "select 1", seenQuery)

			throttled, reason, hint := thlr.shouldThrottle()
			assert.Equal(t, tc.wantThrottled, throttled)
			assert.Equal(t, tc.wantReason, reason)
			assert.Equal(t, tc.wantReasonHint, hint)
		})
	}
}

func TestCollectGeneralThrottleMetricsThrottleQueryRecovery(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)

	db := gosql.OpenDB(&throttleQueryConnector{
		queryFunc: func(string) (driver.Rows, error) {
			if fail.Load() {
				return nil, errors.New("connection reset")
			}
			return &throttleQueryRows{columns: []string{"res"}, values: [][]driver.Value{{int64(0)}}}, nil
		},
	})
	defer db.Close()

	thlr := newTestThrottler()
	thlr.applier.db = db
	thlr.migrationContext.SetThrottleQuery("select 0")

	// Initially fails closed.
	require.NoError(t, thlr.collectGeneralThrottleMetrics())
	throttled, reason, _ := thlr.shouldThrottle()
	require.True(t, throttled)
	require.Equal(t, "throttle-query error", reason)

	// Unthrottles once query succeeds with 0.
	fail.Store(false)
	require.NoError(t, thlr.collectGeneralThrottleMetrics())
	throttled, reason, _ = thlr.shouldThrottle()
	require.False(t, throttled)
	require.Empty(t, reason)

	// Fails closed again, then unthrottles when query is cleared.
	fail.Store(true)
	require.NoError(t, thlr.collectGeneralThrottleMetrics())
	throttled, reason, _ = thlr.shouldThrottle()
	require.True(t, throttled)
	require.Equal(t, "throttle-query error", reason)

	thlr.migrationContext.SetThrottleQuery("")
	require.NoError(t, thlr.collectGeneralThrottleMetrics())
	throttled, reason, _ = thlr.shouldThrottle()
	require.False(t, throttled)
	require.Empty(t, reason)
}
