package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/mysql"
	"github.com/github/gh-ost/go/sql"
	"github.com/stretchr/testify/require"
)

func newSingleSessionDrainMigrator(t *testing.T) *Migrator {
	t.Helper()
	c := base.NewMigrationContext()
	c.CutOverType = base.CutOverSingleSession
	c.DMLBatchSize = 10
	t.Cleanup(c.CancelContext)
	m := NewMigrator(c, "test")
	m.applier = NewApplier(c)
	return m
}

func TestSingleSessionDrainCommitsBeforeAcknowledgingTransactionAndBarrier(t *testing.T) {
	for _, batchSize := range []int64{1, 10} {
		t.Run(fmt.Sprintf("batch-%d", batchSize), func(t *testing.T) {
			m := newSingleSessionDrainMigrator(t)
			m.migrationContext.DMLBatchSize = batchSize
			old := mysql.NewFileBinlogCoordinates("binlog.000001", 4)
			committed := mysql.NewFileBinlogCoordinates("binlog.000001", 100)
			m.applier.AppliedTransactionCoordinates = old
			m.applyEventsQueue <- &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 10)}
			m.applyEventsQueue <- &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 20)}
			m.applyEventsQueue <- &applyEventStruct{transactionComplete: true, coords: committed}
			barrier := &lockProcessedStruct{state: "current", coords: mysql.NewFileBinlogCoordinates("binlog.000001", 150)}
			m.applyEventsQueue <- &applyEventStruct{lockProcessed: barrier}
			// Events beyond the barrier must remain unconsumed after cut-over.
			after := &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 200)}
			m.applyEventsQueue <- after
			calls, events := 0, 0
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := m.drainSingleSessionEvents(ctx, "current", func(batch []*binlog.BinlogDMLEvent) error {
				calls++
				events += len(batch)
				require.Equal(t, old, m.applier.AppliedTransactionCoordinates, "coordinates cannot advance before COMMIT succeeds")
				require.Nil(t, m.lastLockProcessed)
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, 2, events)
			if batchSize == 1 {
				require.Equal(t, 2, calls)
			} else {
				require.Equal(t, 1, calls)
			}
			require.Equal(t, committed, m.applier.AppliedTransactionCoordinates)
			require.Same(t, barrier, m.lastLockProcessed)
			require.Len(t, m.applyEventsQueue, 1)
			require.Same(t, after, <-m.applyEventsQueue)
		})
	}
}

func TestSingleSessionDrainFailureNeverAcknowledgesOrRetriesConsumedBatch(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	old := mysql.NewFileBinlogCoordinates("binlog.000001", 4)
	m.applier.AppliedTransactionCoordinates = old
	m.applier.CurrentCoordinates = old
	m.applyEventsQueue <- &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 10)}
	m.applyEventsQueue <- &applyEventStruct{transactionComplete: true, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 100)}
	m.applyEventsQueue <- &applyEventStruct{lockProcessed: &lockProcessedStruct{state: "current", coords: mysql.NewFileBinlogCoordinates("binlog.000001", 150)}}
	failure := errors.New("commit response lost")
	calls := 0
	err := m.drainSingleSessionEvents(context.Background(), "current", func([]*binlog.BinlogDMLEvent) error {
		calls++
		return failure
	})
	require.ErrorIs(t, err, failure)
	require.Equal(t, 1, calls)
	require.Equal(t, old, m.applier.AppliedTransactionCoordinates)
	require.Equal(t, old, m.applier.CurrentCoordinates)
	require.Nil(t, m.lastLockProcessed)
}

func TestSingleSessionDrainFailedLaterBatchRetainsLastCompleteTransaction(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	m.migrationContext.DMLBatchSize = 1
	committed := mysql.NewFileBinlogCoordinates("binlog.000001", 100)
	m.applyEventsQueue <- &applyEventStruct{transactionComplete: true, coords: committed}
	for _, pos := range []int64{110, 120} {
		m.applyEventsQueue <- &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}, coords: mysql.NewFileBinlogCoordinates("binlog.000001", pos)}
	}
	m.applyEventsQueue <- &applyEventStruct{transactionComplete: true, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 200)}
	m.applyEventsQueue <- &applyEventStruct{lockProcessed: &lockProcessedStruct{state: "current"}}
	failure := errors.New("second batch failed")
	calls := 0
	err := m.drainSingleSessionEvents(context.Background(), "current", func([]*binlog.BinlogDMLEvent) error {
		calls++
		require.Equal(t, committed, m.applier.AppliedTransactionCoordinates)
		if calls == 2 {
			return failure
		}
		return nil
	})
	require.ErrorIs(t, err, failure)
	require.Equal(t, 2, calls, "a consumed failed batch must not retry")
	require.Equal(t, committed, m.applier.AppliedTransactionCoordinates)
	require.Equal(t, mysql.NewFileBinlogCoordinates("binlog.000001", 110), m.applier.CurrentCoordinates)
	require.Nil(t, m.lastLockProcessed)
}

func TestSingleSessionRetryCheckpointRequiresCompleteProgress(t *testing.T) {
	for _, missing := range []string{"transaction", "empty-transaction", "range-min", "range-max"} {
		t.Run(missing, func(t *testing.T) {
			m := newSingleSessionDrainMigrator(t)
			m.applier.AppliedTransactionCoordinates = mysql.NewFileBinlogCoordinates("binlog.000001", 100)
			m.applier.LastIterationRangeMinValues = sql.ToColumnValues([]interface{}{1})
			m.applier.LastIterationRangeMaxValues = sql.ToColumnValues([]interface{}{10})
			switch missing {
			case "transaction":
				m.applier.AppliedTransactionCoordinates = nil
			case "empty-transaction":
				m.applier.AppliedTransactionCoordinates = mysql.NewFileBinlogCoordinates("", 0)
			case "range-min":
				m.applier.LastIterationRangeMinValues = nil
			case "range-max":
				m.applier.LastIterationRangeMaxValues = nil
			}
			require.NoError(t, m.checkpointSingleSessionProgress(false))
			require.ErrorContains(t, m.checkpointSingleSessionProgress(true), "no complete transaction/range")
		})
	}
}

func TestSingleSessionCheckpointPersistsCommittedBoundary(t *testing.T) {
	for _, writeErr := range []error{nil, errors.New("checkpoint write failed")} {
		m := newSingleSessionDrainMigrator(t)
		committed := mysql.NewFileBinlogCoordinates("binlog.000001", 100)
		m.applier.AppliedTransactionCoordinates = committed
		m.applier.CurrentCoordinates = mysql.NewFileBinlogCoordinates("binlog.000001", 120)
		m.applier.LastIterationRangeMinValues = sql.ToColumnValues([]interface{}{1})
		m.applier.LastIterationRangeMaxValues = sql.ToColumnValues([]interface{}{10})
		var err error
		columns := sql.NewColumnList([]string{"id"})
		m.applier.checkpointInsertQueryBuilder, err = sql.NewCheckpointQueryBuilder("testdb", "_items_ghk", columns)
		require.NoError(t, err)
		d := &singleSessionDriver{t: t, steps: []singleSessionStep{{
			contains: "_items_ghk", err: writeErr,
			check: func(_ context.Context, args []driver.NamedValue) {
				require.Equal(t, committed.String(), args[0].Value, "never persist the later partial transaction")
			},
		}}}
		m.applier.db = gosql.OpenDB(d)
		require.ErrorIs(t, m.checkpointSingleSessionProgress(true), writeErr)
		require.Empty(t, d.steps)
		require.NoError(t, m.applier.db.Close())
	}
}

func TestSingleSessionDrainIgnoresStaleBarrier(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	m.applyEventsQueue <- &applyEventStruct{lockProcessed: &lockProcessedStruct{state: "old"}}
	m.applyEventsQueue <- &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}, coords: mysql.NewFileBinlogCoordinates("binlog.000001", 10)}
	m.applyEventsQueue <- &applyEventStruct{lockProcessed: &lockProcessedStruct{state: "current"}}
	calls := 0
	require.NoError(t, m.drainSingleSessionEvents(context.Background(), "current", func([]*binlog.BinlogDMLEvent) error {
		calls++
		return nil
	}))
	require.Equal(t, 1, calls)
	require.Equal(t, "current", m.lastLockProcessed.state)
}

func TestSingleSessionWriterStopsImmediatelyAfterCutOver(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	m.applyEventsQueue <- &applyEventStruct{dmlEvent: &binlog.BinlogDMLEvent{}}
	atomic.StoreInt64(&m.migrationContext.CutOverCompleteFlag, 1)
	// No throttler/SQL connection exists: touching either would fail the test.
	require.NoError(t, m.executeWriteFuncs())
	require.Len(t, m.applyEventsQueue, 1)
	require.NoError(t, m.executeDMLWriteFuncs(), "Revert must stop its writer after the same cut-over flag")
	require.Len(t, m.applyEventsQueue, 1)
}

func TestSingleSessionRevertWriterAcceptsCutOverRequest(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	m.migrationContext.Revert = true
	m.singleSessionRequests = make(chan chan error, 1)
	result := make(chan error, 1)
	m.singleSessionRequests <- result
	failure := errors.New("abort before acquiring owner")
	m.singleSessionHooks = &singleSessionMigratorHooks{beforeLock: func() { m.abort(failure) }}
	// No SQL or throttler: the Revert writer must enter the cut-over handoff
	// before normal event processing, then exit when the attempt aborts.
	require.ErrorIs(t, m.executeDMLWriteFuncs(), failure)
	select {
	case err := <-result:
		require.ErrorIs(t, err, failure)
	default:
		t.Fatal("Revert writer did not return the cut-over result")
	}
}

func TestSingleSessionAcceptedHandoffWaitsForOwnerCleanupAfterCancellation(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	done := make(chan error, 1)
	go func() { done <- m.singleSessionCutOver() }()
	result := <-m.singleSessionRequests
	m.migrationContext.CancelContext()
	select {
	case err := <-done:
		t.Fatalf("returned before the owning writer completed cleanup: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	ownerResult := errors.New("owner cleanup complete")
	result <- ownerResult
	require.ErrorIs(t, <-done, ownerResult)
}

func TestSingleSessionHandoffCancellationDoesNotStartAnAttempt(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	m.migrationContext.CancelContext()
	require.ErrorIs(t, m.singleSessionCutOver(), context.Canceled)
}

func TestSingleSessionReplicaCutOverCleanup(t *testing.T) {
	failure := errors.New("known cut-over failure")
	swapbackFailure := errors.New("swapback response lost")
	startFailure := errors.New("start replication failed")
	for _, tc := range []struct {
		name       string
		cutOverErr error
		renamed    bool
		cancelled  bool
		skipStop   bool
		steps      []singleSessionStep
		cleanupErr error
		retries    int64
	}{
		{
			name: "success swaps back without restarting replication", renamed: true,
			steps: []singleSessionStep{{contains: "rename /* gh-ost */ table `testdb`.`items` to `testdb`.`_items_gho`, `testdb`.`_items_del` to `testdb`.`items`"}},
		},
		{
			name: "lock rejection restarts without renaming", cutOverErr: failure,
			steps: []singleSessionStep{{contains: "start /* gh-ost */ replica io_thread"}, {contains: "start /* gh-ost */ replica sql_thread"}},
		},
		{
			name: "unknown commit restarts even after abort", cutOverErr: errors.Join(ErrSingleSessionIndeterminate, failure), cancelled: true,
			steps: []singleSessionStep{{contains: "start /* gh-ost */ replica io_thread"}, {contains: "start /* gh-ost */ replica sql_thread"}},
		},
		{
			name: "unknown rename neither swaps nor restarts", cutOverErr: errors.Join(errSingleSessionRenameIndeterminate, ErrSingleSessionIndeterminate), cancelled: true,
		},
		{
			name: "confirmed rename with cleanup failure swaps then restarts", cutOverErr: failure, renamed: true, cancelled: true,
			steps: []singleSessionStep{{contains: "rename /* gh-ost */ table"}, {contains: "start /* gh-ost */ replica io_thread"}, {contains: "start /* gh-ost */ replica sql_thread"}},
		},
		{
			name: "swapback failure aborts without fallback or restart", renamed: true, cleanupErr: swapbackFailure,
			steps: []singleSessionStep{{contains: "rename /* gh-ost */ table", err: swapbackFailure}},
		},
		{
			name: "restart failure is returned", cutOverErr: failure, cleanupErr: startFailure,
			steps: []singleSessionStep{{contains: "start /* gh-ost */ replica io_thread", err: startFailure}},
		},
		{
			name: "skip replica stop also skips restart", cutOverErr: failure, skipStop: true,
		},
		{
			name: "transient restart error retries after abort", cutOverErr: failure, cancelled: true, retries: 2,
			steps: []singleSessionStep{{contains: "start /* gh-ost */ replica io_thread", err: startFailure}, {contains: "start /* gh-ost */ replica io_thread"}, {contains: "start /* gh-ost */ replica sql_thread"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSingleSessionDrainMigrator(t)
			c := m.migrationContext
			c.DatabaseName, c.OriginalTableName = "testdb", "items"
			c.ApplierMySQLVersion = "8.4.7"
			c.SetDefaultNumRetries(1)
			if tc.retries > 0 {
				c.SetDefaultNumRetries(tc.retries)
			}
			c.TestOnReplica = true
			c.TestOnReplicaSkipReplicaStop = tc.skipStop
			if tc.renamed {
				atomic.StoreInt64(&c.CutOverCompleteFlag, 1)
			}
			if tc.cancelled {
				m.abort(tc.cutOverErr)
			}
			for i := range tc.steps {
				tc.steps[i].check = func(ctx context.Context, _ []driver.NamedValue) {
					require.NoError(t, ctx.Err(), "cleanup must survive migration cancellation")
					_, bounded := ctx.Deadline()
					require.True(t, bounded, "cleanup SQL needs a deadline")
				}
			}
			d := &singleSessionDriver{t: t, steps: tc.steps}
			m.applier.db = gosql.OpenDB(d)
			t.Cleanup(func() { require.NoError(t, m.applier.db.Close()) })
			err := m.handleCutOverResult(tc.cutOverErr)
			require.ErrorIs(t, err, tc.cleanupErr)
			require.Empty(t, d.steps)
			if tc.cleanupErr != nil {
				require.ErrorIs(t, m.checkAbort(), tc.cleanupErr, "cleanup failure must not retry a completed cut-over")
			}
			if tc.cancelled && tc.cleanupErr == nil {
				require.ErrorIs(t, m.checkAbort(), tc.cutOverErr, "restarting replication must not revive the ghost writer")
			}
		})
	}
}

func TestSingleSessionMigrateOnReplicaDoesNotSwapBack(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	m.migrationContext.MigrateOnReplica = true
	atomic.StoreInt64(&m.migrationContext.CutOverCompleteFlag, 1)
	// No database: migrating on a replica uses the same completed swap as master.
	require.NoError(t, m.handleCutOverResult(nil))
}
