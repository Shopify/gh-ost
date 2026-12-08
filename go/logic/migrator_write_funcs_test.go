package logic

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/github/gh-ost/go/base"
)

// startIdleWriteFuncs runs executeWriteFuncs with nothing queued, and returns once the loop
// has had time to find both queues empty and start waiting. The returned channel receives
// what executeWriteFuncs returned.
func startIdleWriteFuncs(t *testing.T) (*Migrator, <-chan error) {
	t.Helper()
	migrationContext := newTestMigrationContext()
	migrator := NewMigrator(migrationContext, "test")
	migrator.throttler = NewThrottler(migrationContext, NewApplier(migrationContext), NewInspector(migrationContext), "test")
	exited := make(chan error, 1)
	go func() { exited <- migrator.executeWriteFuncs() }()
	// Stop the loop if the test fails before it does.
	t.Cleanup(func() { atomic.StoreInt64(&migrator.finishedMigrating, 1) })
	time.Sleep(writeFuncsIdleWait / 10)
	return migrator, exited
}

// promptly is how soon queued work must run while executeWriteFuncs is idle. It is well below
// what is left of writeFuncsIdleWait once startIdleWriteFuncs returns, which is how long the
// work would wait if the loop slept instead.
const promptly = writeFuncsIdleWait / 2

func requireWriteFuncsExited(t *testing.T, exited <-chan error) {
	t.Helper()
	select {
	case err := <-exited:
		require.NoError(t, err)
	case <-time.After(2 * writeFuncsIdleWait):
		require.Fail(t, "executeWriteFuncs did not return")
	}
}

func TestExecuteWriteFuncsAppliesEventWhileIdle(t *testing.T) {
	migrator, exited := startIdleWriteFuncs(t)

	applied := make(chan struct{})
	var applyEventFunc tableWriteFunc = func() error {
		atomic.StoreInt64(&migrator.finishedMigrating, 1)
		close(applied)
		return nil
	}
	migrator.applyEventsQueue <- newApplyEventStructByFunc(&applyEventFunc)

	select {
	case <-applied:
	case <-time.After(promptly):
		require.Fail(t, "the event was not applied while executeWriteFuncs was idle")
	}
	requireWriteFuncsExited(t, exited)
}

func TestExecuteWriteFuncsCopiesRowsWhileIdle(t *testing.T) {
	migrator, exited := startIdleWriteFuncs(t)

	copied := make(chan struct{})
	var copyRowsFunc tableWriteFunc = func() error {
		atomic.StoreInt64(&migrator.finishedMigrating, 1)
		close(copied)
		return nil
	}
	// The row copy queue is unbuffered: sending returns once the loop takes the chunk.
	go func() { migrator.copyRowsQueue <- copyRowsFunc }()

	select {
	case <-copied:
	case <-time.After(promptly):
		require.Fail(t, "the chunk was not copied while executeWriteFuncs was idle")
	}
	requireWriteFuncsExited(t, exited)
}

func TestExecuteWriteFuncsThrottlesEventArrivingWhileIdle(t *testing.T) {
	migrator, exited := startIdleWriteFuncs(t)

	// Throttling starts after the loop checked for it, while it waits for work.
	migrator.migrationContext.SetThrottled(true, "test", base.NoThrottleReasonHint)
	applied := make(chan struct{})
	var applyEventFunc tableWriteFunc = func() error {
		atomic.StoreInt64(&migrator.finishedMigrating, 1)
		close(applied)
		return nil
	}
	migrator.applyEventsQueue <- newApplyEventStructByFunc(&applyEventFunc)

	select {
	case <-applied:
		require.Fail(t, "the event was applied while throttled")
	case <-time.After(promptly):
	}

	migrator.migrationContext.SetThrottled(false, "", base.NoThrottleReasonHint)
	select {
	case <-applied:
	case <-time.After(2 * writeFuncsIdleWait):
		require.Fail(t, "the event was not applied once throttling ended")
	}
	requireWriteFuncsExited(t, exited)
}

func TestExecuteWriteFuncsReturnsWhileIdle(t *testing.T) {
	migrator, exited := startIdleWriteFuncs(t)

	// Nothing is queued: the loop must still get back to checking whether the migration ended.
	atomic.StoreInt64(&migrator.finishedMigrating, 1)
	requireWriteFuncsExited(t, exited)
}
