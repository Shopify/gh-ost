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
