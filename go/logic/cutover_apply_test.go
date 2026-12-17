package logic

import (
	"context"
	gosql "database/sql"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/github/gh-ost/go/base"
)

// Stop the first lock attempt after the apply worker has acknowledged the handoff.
type cutOverDrainTestLogger struct {
	base.Logger
	beforeLock    chan struct{}
	proceed       chan struct{}
	locked        chan struct{}
	beforeUnlock  func()
	onLockCleanup func()
	beforeOnce    sync.Once
	lockedOnce    sync.Once
}

func (l *cutOverDrainTestLogger) Infof(format string, args ...interface{}) {
	l.Logger.Infof(format, args...)
	if format == "Locking %s.%s, %s.%s" {
		l.beforeOnce.Do(func() {
			close(l.beforeLock)
			<-l.proceed
		})
	}
	if format == "Tables locked" {
		l.lockedOnce.Do(func() { close(l.locked) })
	}
	if format == "Releasing lock from %s.%s, %s.%s" && l.beforeUnlock != nil {
		l.beforeUnlock()
	}
	if format == "Reverting cut-over idle timeout to %d seconds" && l.onLockCleanup != nil {
		l.onLockCleanup()
	}
}

func (suite *MigratorTestSuite) TestCutOverUnlocksWhenMarkerWriteStalls() {
	suite.testCutOverDrain("marker")
}

func (suite *MigratorTestSuite) TestCutOverUnlocksWhenApplyBatchStalls() {
	suite.testCutOverDrain("batch")
}

func (suite *MigratorTestSuite) TestCutOverRetryRemovesOldMigrationKey() {
	suite.testCutOverDrain("key-change")
}

func (suite *MigratorTestSuite) TestCutOverRetriesAfterApplyDisconnectsBeforeCommit() {
	suite.testCutOverDrain("disconnect")
}

func (suite *MigratorTestSuite) TestCutOverStopsOnUnknownApplyCommit() {
	suite.testCutOverDrain("commit")
}

func (suite *MigratorTestSuite) TestCutOverRetriesAfterCommitAcknowledgedDuringGrace() {
	suite.testCutOverDrain("commit-delayed")
}

func (suite *MigratorTestSuite) TestCutOverRetriesAfterLockTimeoutWithCommitInFlight() {
	suite.testCutOverDrain("lock-timeout")
}

func (suite *MigratorTestSuite) TestCutOverStopsAfterCommitGraceExpires() {
	suite.testCutOverDrain("commit-expired")
}

func (suite *MigratorTestSuite) TestCutOverCommitGraceExpiresWhileLockCleanupStalls() {
	suite.testCutOverDrain("commit-cleanup-stalled")
}

func (suite *MigratorTestSuite) testCutOverDrain(fault string) {
	lockTimeout := fault == "lock-timeout"
	stallCleanup := fault == "commit-cleanup-stalled"
	expireCommit := fault == "commit-expired" || stallCleanup
	delayedCommit := fault == "commit-delayed" || expireCommit
	commitFault := fault == "commit" || delayedCommit || lockTimeout
	blockApply := fault != "marker"
	updatedID := 1
	if fault == "key-change" {
		updatedID = 3
	}
	commits := make(chan context.Context, 4)
	commitAck := make(chan struct{})
	commitCanceled := make(chan struct{}, 1)
	if commitFault {
		original := execCutOverCommit
		defer func() { execCutOverCommit = original }()
		execCutOverCommit = func(ctx context.Context, conn *gosql.Conn) error {
			if err := original(ctx, conn); err != nil {
				return err
			}
			commits <- ctx
			if delayedCommit || lockTimeout {
				select {
				case <-commitAck:
					return nil
				case <-ctx.Done():
					commitCanceled <- struct{}{}
					return ctx.Err()
				}
			}
			return io.ErrUnexpectedEOF
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	_, err := suite.db.ExecContext(ctx, "CREATE TABLE "+getTestTableName()+" (id INT PRIMARY KEY, value INT)")
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, "INSERT INTO "+getTestTableName()+" VALUES (1, 0), (2, 0)")
	suite.Require().NoError(err)

	config, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)
	migration := newTestMigrationContext()
	migration.ApplierConnectionConfig = config
	migration.InspectorConnectionConfig = config
	migration.SetConnectionConfig("innodb")
	migration.AllowSetupMetadataLockInstruments = true
	migration.AlterStatementOptions = "ADD COLUMN foobar INT"
	migration.CutOverLockTimeoutSeconds = 1
	if fault == "disconnect" {
		// Retrying a dead reservation would exhaust these retries before the
		// 3-second drain deadline gives cut-over a chance to release it.
		migration.SetDefaultNumRetries(2)
		migration.CutOverLockTimeoutSeconds = 3
	}
	migration.PanicOnWarnings = fault == "commit" // Exercise both batch execution paths.
	logger := &cutOverDrainTestLogger{Logger: migration.Log, beforeLock: make(chan struct{}), proceed: make(chan struct{}), locked: make(chan struct{})}
	migration.Log = logger
	migrator := NewMigrator(migration, "test")
	applyActiveOnUnlock := make(chan bool, 1)
	if fault == "batch" || fault == "disconnect" || fault == "key-change" {
		var captureUnlock sync.Once
		logger.beforeUnlock = func() {
			captureUnlock.Do(func() {
				apply := migrator.cutOverApply.Load()
				applyActiveOnUnlock <- apply != nil && apply.ctx.Err() == nil
			})
		}
	}
	cleanupStarted := make(chan struct{})
	cleanupProceed := make(chan struct{})
	var releaseCleanupGate sync.Once
	resumeCleanup := func() { releaseCleanupGate.Do(func() { close(cleanupProceed) }) }
	if stallCleanup || lockTimeout {
		logger.onLockCleanup = sync.OnceFunc(func() {
			close(cleanupStarted)
			<-cleanupProceed
		})
	}
	result := make(chan error, 1)
	go func() { result <- migrator.Migrate() }()
	var releaseLockGate sync.Once
	resumeLock := func() { releaseLockGate.Do(func() { close(logger.proceed) }) }
	defer func() {
		resumeLock()
		resumeCleanup()
		migration.CancelContext()
		select {
		case <-result:
		case <-ctx.Done():
		}
	}()

	select {
	case <-logger.beforeLock:
	case <-ctx.Done():
		suite.FailNow("cut-over never reached the lock")
	}

	blocker, err := suite.db.BeginTx(ctx, nil)
	suite.Require().NoError(err)
	defer blocker.Rollback()
	table := migration.GetChangelogTableName()
	blockedID := 2 // The changelog's fixed state row.
	if blockApply {
		table = migration.GetGhostTableName()
		blockedID = 1
	}
	var id int
	suite.Require().NoError(blocker.QueryRowContext(ctx,
		fmt.Sprintf("SELECT id FROM `%s`.`%s` WHERE id = ? FOR UPDATE", migration.DatabaseName, table), blockedID).Scan(&id))

	var applySession int64
	var apply *cutOverApply
	if blockApply {
		apply = migrator.cutOverApply.Load()
		suite.Require().NotNil(apply, "the apply worker must acknowledge handoff before locking")
		suite.Require().NoError(apply.conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&applySession))
		_, err := suite.db.ExecContext(ctx, "UPDATE "+getTestTableName()+" SET id = ?, value = 7 WHERE id = 1", updatedID)
		suite.Require().NoError(err)
		suite.waitForCutOverRowLock(ctx, table, applySession)
	}
	if lockTimeout {
		// Hold a source metadata lock while the reserved worker awaits COMMIT.
		reader, err := suite.db.BeginTx(ctx, nil)
		suite.Require().NoError(err)
		defer reader.Rollback()
		suite.Require().NoError(reader.QueryRowContext(ctx, "SELECT id FROM "+getTestTableName()+" WHERE id = 1").Scan(&id))
		suite.Require().NoError(blocker.Rollback())
		var commitCtx context.Context
		select {
		case commitCtx = <-commits:
		case <-ctx.Done():
			suite.FailNow("the reserved batch did not commit before LOCK TABLES")
		}
		resumeLock()
		select {
		case <-cleanupStarted:
		case <-logger.locked:
			suite.FailNow("LOCK TABLES succeeded while the reader held a metadata lock")
		case <-ctx.Done():
			suite.FailNow("the lock attempt did not time out")
		}
		select {
		case <-apply.ctx.Done():
		case <-time.After(time.Second):
			suite.FailNow("the lock failure did not stop apply before lock-session cleanup finished")
		}
		apply.commitMu.Lock()
		commitErr := commitCtx.Err()
		apply.commitMu.Unlock()
		suite.Require().NoError(commitErr, "the lock failure canceled an in-flight COMMIT immediately")
		close(commitAck)
		suite.Require().NoError(reader.Rollback())
		resumeCleanup()
	} else {
		resumeLock()
		select {
		case <-logger.locked:
		case <-ctx.Done():
			suite.FailNow("cut-over did not lock the original table")
		}
	}
	if !blockApply {
		suite.waitForCutOverRowLock(ctx, table, 0)
	}
	if fault == "disconnect" {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("KILL %d", applySession))
		suite.Require().NoError(err)
	}
	assertSourceSchemaUnchanged := func() {
		var sourceColumns int
		suite.Require().NoError(suite.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns
			WHERE table_schema = ? AND table_name = ? AND column_name = 'foobar'`, migration.DatabaseName, migration.OriginalTableName).Scan(&sourceColumns))
		suite.Require().Zero(sourceColumns)
	}
	if commitFault && !lockTimeout {
		// Let COMMIT reach MySQL while the source table is locked.
		suite.Require().NoError(blocker.Rollback())
	}
	if delayedCommit {
		select {
		case <-commits:
		case <-ctx.Done():
			suite.FailNow("the reserved batch did not commit")
		}
	}
	if fault == "commit" {
		select {
		case err := <-result:
			result <- err
			suite.Require().ErrorIs(err, errCutOverApplyCommitUnknown)
		case <-ctx.Done():
			suite.FailNow("migration did not stop after losing the COMMIT response")
		}
		suite.Require().Len(commits, 1)
		var applied int
		suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT value FROM "+getTestGhostTableName()+" WHERE id = 1").Scan(&applied))
		suite.Require().Equal(7, applied)
		assertSourceSchemaUnchanged()
		return
	}

	// The original table must become writable while the row lock or COMMIT
	// response is still withheld.
	writeCtx, cancelWrite := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancelWrite()
	_, err = suite.db.ExecContext(writeCtx, "UPDATE "+getTestTableName()+" SET value = 11 WHERE id = 2")
	suite.Require().NoError(err, "the original table stayed locked while cut-over SQL was blocked")
	if delayedCommit {
		assertSourceSchemaUnchanged()
		if expireCommit {
			if stallCleanup {
				select {
				case <-cleanupStarted:
				case <-ctx.Done():
					suite.FailNow("the lock session did not start post-unlock cleanup")
				}
			}
			select {
			case <-commitCanceled:
			case <-time.After(cutOverApplyCommitGrace + time.Second):
				suite.FailNow("the outstanding COMMIT was not canceled when grace expired")
			}
			resumeCleanup()
			select {
			case err := <-result:
				result <- err
				suite.Require().ErrorIs(err, errCutOverApplyCommitUnknown)
				suite.Require().ErrorIs(err, context.Canceled)
			case <-ctx.Done():
				suite.FailNow("migration did not abort when COMMIT grace expired")
			}
			suite.Require().Empty(commits)
			assertSourceSchemaUnchanged()
			return
		}
		close(commitAck)
	} else if blockApply && !lockTimeout {
		select {
		case stillActive := <-applyActiveOnUnlock:
			suite.Require().True(stillActive, "the apply connection was canceled before unlock")
		case <-ctx.Done():
			suite.FailNow("the lock session did not report unlock")
		}
		suite.Require().Eventually(func() bool {
			return migrator.cutOverApply.Load() == nil
		}, 2*time.Second, 10*time.Millisecond, "the stalled batch did not give back the reserved connection")
	}
	if !commitFault {
		suite.Require().NoError(blocker.Rollback())
	}

	select {
	case err := <-result:
		result <- err
		suite.Require().NoError(err)
	case <-ctx.Done():
		suite.FailNow("the migration did not retry after releasing the blocker")
	}
	var value int
	suite.Require().NoError(suite.db.QueryRow("SELECT value FROM " + getTestTableName() + " WHERE id = 2").Scan(&value))
	suite.Require().Equal(11, value)
	if blockApply {
		suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT value FROM "+getTestTableName()+" WHERE id = ?", updatedID).Scan(&value))
		suite.Require().Equal(7, value)
	}
	if updatedID != 1 {
		var oldRows int
		suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+getTestTableName()+" WHERE id = 1").Scan(&oldRows))
		suite.Require().Zero(oldRows, "the successful retry must delete the old key as well as insert the new one")
	}
}

func (suite *MigratorTestSuite) waitForCutOverRowLock(ctx context.Context, table string, sessionID int64) {
	suite.Require().Eventually(func() bool {
		var waiting int
		err := suite.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM performance_schema.data_lock_waits AS waits
			JOIN performance_schema.data_locks AS locks
			  ON locks.ENGINE_LOCK_ID = waits.REQUESTING_ENGINE_LOCK_ID
			 AND locks.ENGINE = waits.ENGINE
			JOIN performance_schema.threads AS threads ON threads.THREAD_ID = locks.THREAD_ID
			WHERE locks.OBJECT_SCHEMA = ? AND locks.OBJECT_NAME = ?
			  AND (? = 0 OR threads.PROCESSLIST_ID = ?)`,
			testMysqlDatabase, table, sessionID, sessionID).Scan(&waiting)
		return err == nil && waiting > 0
	}, 4*time.Second, 10*time.Millisecond, "no foreground query waited on the test row lock for %s", table)
}
