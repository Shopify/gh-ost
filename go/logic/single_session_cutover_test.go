/*
   Copyright 2026 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	gosql "database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/mysql"
	"github.com/github/gh-ost/go/sql"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func getTestChangelogTableName() string {
	return fmt.Sprintf("`%s`.`_%s_ghc`", testMysqlDatabase, testMysqlTableName)
}

func getTestCutOverMarkerTableName() string {
	return fmt.Sprintf("`%s`.`_%s_ghm`", testMysqlDatabase, testMysqlTableName)
}

// newSingleSessionCutOverApplier creates original, ghost, changelog and marker tables, and an applier for them
func (suite *ApplierTestSuite) newSingleSessionCutOverApplier(panicOnWarnings bool) *Applier {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, item_id INT)", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, item_id TINYINT, extra VARCHAR(16) DEFAULT 'ghost')", getTestGhostTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (1, 10)", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (1, 10)", getTestGhostTableName()))
	suite.Require().NoError(err)
	suite.T().Cleanup(func() {
		_, err := suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestOldTableName())
		suite.Assert().NoError(err)
	})

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.CutOverType = base.CutOverSingleSessionAtomic
	migrationContext.CutOverLockTimeoutSeconds = 5
	migrationContext.PanicOnWarnings = panicOnWarnings
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.CreateChangelogTable())
	suite.Require().NoError(applier.CreateCutOverMarkerTable())
	suite.T().Cleanup(func() {
		for _, table := range []string{getTestChangelogTableName(), getTestCutOverMarkerTableName()} {
			_, err := suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table)
			suite.Assert().NoError(err)
		}
	})
	return applier
}

func singleSessionTestInsertEvent(id, itemId int) *binlog.BinlogDMLEvent {
	return &binlog.BinlogDMLEvent{
		DatabaseName:    testMysqlDatabase,
		TableName:       testMysqlTableName,
		DML:             binlog.InsertDML,
		NewColumnValues: sql.ToColumnValues([]interface{}{id, itemId}),
	}
}

func singleSessionTestUpdateEvent(id, itemId, newItemId int) *binlog.BinlogDMLEvent {
	return &binlog.BinlogDMLEvent{
		DatabaseName:      testMysqlDatabase,
		TableName:         testMysqlTableName,
		DML:               binlog.UpdateDML,
		WhereColumnValues: sql.ToColumnValues([]interface{}{id, itemId}),
		NewColumnValues:   sql.ToColumnValues([]interface{}{id, newItemId}),
	}
}

func singleSessionTestDeleteEvent(id, itemId int) *binlog.BinlogDMLEvent {
	return &binlog.BinlogDMLEvent{
		DatabaseName:      testMysqlDatabase,
		TableName:         testMysqlTableName,
		DML:               binlog.DeleteDML,
		WhereColumnValues: sql.ToColumnValues([]interface{}{id, itemId}),
	}
}

// within runs f, failing the test if it blocks
func (suite *ApplierTestSuite) within(name string, f func() error) error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		suite.FailNow(name + " blocked")
		return nil
	}
}

func (suite *ApplierTestSuite) applyDMLWithin(applier *Applier, events ...*binlog.BinlogDMLEvent) error {
	return suite.within("ApplyDMLEventQueries", func() error { return applier.ApplyDMLEventQueries(events) })
}

func (suite *ApplierTestSuite) writeMarkerWithin(applier *Applier, value string) error {
	return suite.within("SingleSessionCutOverWriteMarker", func() error {
		_, err := applier.SingleSessionCutOverWriteMarker(value)
		return err
	})
}

func (suite *ApplierTestSuite) requireMarker(value string) {
	suite.Require().Equal([]string{"state:" + value}, suite.queryStrings("SELECT CONCAT(hint, ':', value) FROM "+getTestCutOverMarkerTableName()))
}

func (suite *ApplierTestSuite) queryStrings(query string) []string {
	rows, err := suite.db.Query(query)
	suite.Require().NoError(err)
	defer rows.Close()
	values := []string{}
	for rows.Next() {
		var value string
		suite.Require().NoError(rows.Scan(&value))
		values = append(values, value)
	}
	suite.Require().NoError(rows.Err())
	return values
}

func (suite *ApplierTestSuite) requireBlocked(query string) {
	ctx := context.Background()
	conn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "SET SESSION lock_wait_timeout = 1")
	suite.Require().NoError(err)
	_, err = conn.ExecContext(ctx, query)
	suite.Require().ErrorContains(err, "Lock wait timeout exceeded")
}

func (suite *ApplierTestSuite) requireWriteBlocked() {
	suite.requireBlocked(fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (99, 99)", getTestTableName()))
}

func (suite *ApplierTestSuite) requireMarkerBlocked() {
	suite.requireBlocked("SELECT * FROM " + getTestCutOverMarkerTableName())
}

func (suite *ApplierTestSuite) requireChangelogWritable(applier *Applier) {
	suite.Require().NoError(suite.within("changelog writes", func() error {
		if _, err := applier.WriteChangelog("heartbeat", time.Now().Format(time.RFC3339Nano)); err != nil {
			return err
		}
		if _, err := applier.WriteChangelogState("Migrating"); err != nil {
			return err
		}
		_, err := applier.WriteAndLogChangelog("throttle", "done throttling")
		return err
	}))
	suite.Require().Equal(
		[]string{"heartbeat", "state:Migrating", "throttle:done throttling"},
		suite.queryStrings("SELECT IF(hint = 'heartbeat', hint, CONCAT(hint, ':', value)) FROM "+getTestChangelogTableName()+" WHERE hint IN ('heartbeat', 'state', 'throttle') ORDER BY hint"),
	)
}

// startBlockedClientInsert issues a client INSERT that blocks on the cut-over lock
func (suite *ApplierTestSuite) startBlockedClientInsert() <-chan error {
	ctx := context.Background()
	conn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	done := make(chan error, 1)
	go func() {
		defer conn.Close()
		_, err := conn.ExecContext(ctx, fmt.Sprintf("INSERT /* blocked-client */ INTO %s (id, item_id) VALUES (3, 30)", getTestTableName()))
		done <- err
	}()
	suite.requireClientBlocked()
	return done
}

func (suite *ApplierTestSuite) requireClientBlocked() {
	suite.Require().Eventually(func() bool {
		var waiting int
		err := suite.db.QueryRow(`
			select count(*) from information_schema.processlist
			where state like '%metadata lock%' and info like '%blocked-client%'`,
		).Scan(&waiting)
		return err == nil && waiting == 1
	}, 10*time.Second, 50*time.Millisecond, "client INSERT isn't blocked on the cut-over lock")
}

func (suite *ApplierTestSuite) requireClientCompleted(done <-chan error) {
	select {
	case err := <-done:
		suite.Require().NoError(err)
	case <-time.After(10 * time.Second):
		suite.FailNow("blocked client INSERT didn't complete after unlock")
	}
}

func (suite *ApplierTestSuite) testSingleSessionCutOverSwapsTables(panicOnWarnings bool) {
	applier := suite.newSingleSessionCutOverApplier(panicOnWarnings)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	suite.requireWriteBlocked()
	suite.requireMarkerBlocked()
	// The changelog table isn't locked
	suite.requireChangelogWritable(applier)
	clientDone := suite.startBlockedClientInsert()

	// The marker and backlog go through the locked session
	suite.Require().NoError(suite.writeMarkerWithin(applier, "AllEventsUpToLockProcessed:1"))
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))

	suite.Require().NoError(applier.SingleSessionCutOverSwapTables())
	suite.requireClientBlocked()

	suite.Require().NoError(applier.SingleSessionCutOverRelease())
	suite.requireClientCompleted(clientDone)
	suite.requireMarker("AllEventsUpToLockProcessed:1")
	suite.Require().Equal([]string{"Migrating"}, suite.queryStrings("SELECT value FROM "+getTestChangelogTableName()+" WHERE hint = 'state'"))

	// The client's INSERT landed in the new table
	suite.Require().Equal(
		[]string{"1:10:ghost", "2:20:ghost", "3:30:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestTableName()+" ORDER BY id"),
	)
	suite.Require().Equal(
		[]string{"1:10"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id) FROM "+getTestOldTableName()+" ORDER BY id"),
	)
	suite.Require().Empty(suite.queryStrings("SHOW TABLES IN " + testMysqlDatabase + " LIKE '\\_testing\\_gho'"))
	suite.Require().Nil(applier.singleSessionCutOverConn)
	suite.Require().Nil(applier.dmlConnOverride)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverSwapsTables() {
	suite.testSingleSessionCutOverSwapsTables(false)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverSwapsTablesWithPanicOnWarnings() {
	suite.testSingleSessionCutOverSwapsTables(true)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReleaseWithoutSwapKeepsOriginalTable() {
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	clientDone := suite.startBlockedClientInsert()
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))

	// e.g. the backlog didn't drain within --cut-over-lock-timeout-seconds
	suite.Require().NoError(applier.SingleSessionCutOverRelease())
	suite.requireClientCompleted(clientDone)

	suite.Require().Equal(
		[]string{"1:10", "3:30"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id) FROM "+getTestTableName()+" ORDER BY id"),
	)
	suite.Require().Equal(
		[]string{"id", "item_id"},
		suite.queryStrings(fmt.Sprintf("SELECT column_name FROM information_schema.columns WHERE table_schema = '%s' AND table_name = '%s' ORDER BY ordinal_position", testMysqlDatabase, testMysqlTableName)),
	)

	// DML application is back on the pool
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(4, 40)))
	suite.Require().Equal(
		[]string{"1:10:ghost", "2:20:ghost", "4:40:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)
	// The marker table is unlocked too
	suite.Require().NoError(suite.within("SELECT from marker table", func() error {
		_, err := suite.db.Exec("SELECT * FROM " + getTestCutOverMarkerTableName())
		return err
	}))
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverNeedsNoPoolConnection() {
	ctx := context.Background()
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())

	// Exhaust the pool
	held := make([]*gosql.Conn, 0, mysql.MaxDBPoolConnections-1)
	for i := 0; i < cap(held); i++ {
		conn, err := applier.db.Conn(ctx)
		suite.Require().NoError(err)
		held = append(held, conn)
	}
	defer func() {
		for _, conn := range held {
			conn.Close()
		}
	}()
	suite.Require().Equal(mysql.MaxDBPoolConnections, applier.db.Stats().InUse)

	suite.Require().NoError(suite.writeMarkerWithin(applier, "AllEventsUpToLockProcessed:1"))
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))
	suite.Require().NoError(suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables))
	suite.Require().NoError(suite.within("SingleSessionCutOverRelease", applier.SingleSessionCutOverRelease))

	suite.requireMarker("AllEventsUpToLockProcessed:1")
	suite.Require().Equal(
		[]string{"1:10:ghost", "2:20:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestTableName()+" ORDER BY id"),
	)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReportsBatchFailureOnKilledSession() {
	ctx := context.Background()
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	failed := applier.SingleSessionCutOverDMLFailed()
	suite.Require().Empty(failed)

	// Kill the session holding the locks
	var sessionId int64
	suite.Require().NoError(applier.singleSessionCutOverConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&sessionId))
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("KILL %d", sessionId))
	suite.Require().NoError(err)
	suite.Require().Eventually(func() bool {
		var n int
		err := suite.db.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE id = ?", sessionId).Scan(&n)
		return err == nil && n == 0
	}, 10*time.Second, 10*time.Millisecond)
	suite.requireNotLocked()

	// The batch fails on the dead session, and the failure is reported
	suite.Require().Error(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))
	select {
	case err := <-failed:
		suite.Require().Error(err)
	default:
		suite.FailNow("the failed batch wasn't reported")
	}

	// Releasing hands DML application back to the pool, where the retry succeeds
	_ = applier.SingleSessionCutOverRelease()
	suite.Require().Nil(applier.singleSessionCutOverConn)
	suite.Require().Nil(applier.dmlConnOverride)
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))
	suite.Require().Equal(
		[]string{"1:10:ghost", "2:20:ghost", "5:50:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)

	// The next attempt starts with nothing reported
	suite.Require().NoError(applier.SingleSessionCutOverLock())
	suite.Require().Empty(applier.SingleSessionCutOverDMLFailed())
	suite.Require().NoError(applier.SingleSessionCutOverRelease())
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverFailedBatchRollsBackAndKeepsLocks() {
	// With PanicOnWarnings, an out of range value fails the batch
	applier := suite.newSingleSessionCutOverApplier(true)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())

	// The second event doesn't fit the ghost table's TINYINT column
	err := suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20), singleSessionTestInsertEvent(3, 1000))
	suite.Require().ErrorContains(err, "Out of range value")

	// The whole batch rolled back, and the tables are still locked
	suite.requireWriteBlocked()
	suite.Require().NoError(applier.SingleSessionCutOverRelease())
	suite.Require().Equal(
		[]string{"1:10:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReleaseRollsBackUncommittedWrites() {
	ctx := context.Background()
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())

	// e.g. a failed batch whose ROLLBACK failed too
	_, err := applier.singleSessionCutOverConn.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (2, 20)", getTestGhostTableName()))
	suite.Require().NoError(err)

	suite.Require().NoError(applier.SingleSessionCutOverRelease())
	suite.Require().Equal(
		[]string{"1:10"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)
}

// loseSingleSessionCommitResponse makes COMMITs on the locked session fail as if their response was lost, after committing
func loseSingleSessionCommitResponse(t *testing.T) {
	original := singleSessionCommit
	t.Cleanup(func() { singleSessionCommit = original })
	singleSessionCommit = func(ctx context.Context, conn *gosql.Conn) error {
		if err := original(ctx, conn); err != nil {
			return err
		}
		return drivermysql.ErrInvalidConn
	}
}

func (suite *ApplierTestSuite) testSingleSessionCutOverReplaysBatchWhenCommitResponseIsLost(panicOnWarnings bool) {
	applier := suite.newSingleSessionCutOverApplier(panicOnWarnings)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	failed := applier.SingleSessionCutOverDMLFailed()
	loseSingleSessionCommitResponse(suite.T())
	batch := []*binlog.BinlogDMLEvent{
		singleSessionTestInsertEvent(2, 20),
		singleSessionTestUpdateEvent(1, 10, 11),
		singleSessionTestDeleteEvent(2, 20),
		singleSessionTestInsertEvent(3, 30),
	}
	suite.Require().ErrorIs(suite.applyDMLWithin(applier, batch...), drivermysql.ErrInvalidConn)
	suite.Require().Len(failed, 1)

	// The batch was committed nonetheless
	suite.Require().NoError(applier.SingleSessionCutOverRelease())
	applied := []string{"1:11:ghost", "3:30:ghost"}
	suite.Require().Equal(applied, suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"))

	// Replaying it through the pool ends in the same state
	suite.Require().NoError(suite.applyDMLWithin(applier, batch...))
	suite.Require().Equal(applied, suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"))
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReplaysBatchWhenCommitResponseIsLost() {
	suite.testSingleSessionCutOverReplaysBatchWhenCommitResponseIsLost(false)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReplaysBatchWhenCommitResponseIsLostWithPanicOnWarnings() {
	suite.testSingleSessionCutOverReplaysBatchWhenCommitResponseIsLost(true)
}

// loseSingleSessionRenameResponse makes the cut-over RENAME fail as if its response was lost, after calling rename
func loseSingleSessionRenameResponse(t *testing.T, rename func(ctx context.Context, conn *gosql.Conn, query string) error) {
	original := singleSessionRename
	t.Cleanup(func() { singleSessionRename = original })
	singleSessionRename = func(ctx context.Context, conn *gosql.Conn, query string) error {
		if err := rename(ctx, conn, query); err != nil {
			return err
		}
		return drivermysql.ErrInvalidConn
	}
}

func runSingleSessionRename(ctx context.Context, conn *gosql.Conn, query string) error {
	_, err := conn.ExecContext(ctx, query)
	return err
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverSwapsTablesWhenRenameResponseIsLost() {
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()
	loseSingleSessionRenameResponse(suite.T(), runSingleSessionRename)

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	clientDone := suite.startBlockedClientInsert()
	suite.Require().NoError(suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables))

	// The session was killed to find out
	suite.Require().Error(applier.SingleSessionCutOverRelease())
	suite.requireClientCompleted(clientDone)
	suite.Require().Equal(
		[]string{"1:10:ghost", "3:30:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestTableName()+" ORDER BY id"),
	)
	suite.Require().Equal(
		[]string{"1:10"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id) FROM "+getTestOldTableName()+" ORDER BY id"),
	)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverRetriesWhenLostRenameDidNotGoThrough() {
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()
	loseSingleSessionRenameResponse(suite.T(), func(context.Context, *gosql.Conn, string) error { return nil })

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	clientDone := suite.startBlockedClientInsert()
	err := suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables)
	suite.Require().ErrorIs(err, drivermysql.ErrInvalidConn)
	suite.Require().NotErrorIs(err, errSingleSessionRenameOutcomeUnknown)

	_ = applier.SingleSessionCutOverRelease()
	suite.requireClientCompleted(clientDone)
	suite.Require().Equal(
		[]string{"1:10", "3:30"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id) FROM "+getTestTableName()+" ORDER BY id"),
	)
	suite.Require().Equal(
		[]string{"1:10:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReportsUnknownRenameOutcome() {
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()
	// No RENAME outcome leaves both the ghost and old tables
	loseSingleSessionRenameResponse(suite.T(), func(context.Context, *gosql.Conn, string) error {
		_, err := suite.db.Exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestOldTableName()))
		return err
	})

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	err := suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables)
	suite.Require().ErrorIs(err, errSingleSessionRenameOutcomeUnknown)
	_ = applier.SingleSessionCutOverRelease()
	suite.requireNotLocked()
}

// includeGhostTrigger has the cut-over create a trigger on the ghost table, which adds 1 to inserted item_ids
func (suite *ApplierTestSuite) includeGhostTrigger(applier *Applier) {
	applier.migrationContext.IncludeTriggers = true
	applier.migrationContext.TriggerSuffix = "_v2"
	applier.migrationContext.Triggers = []mysql.Trigger{
		{Name: "testing_bi", Timing: "BEFORE", Event: "INSERT", Statement: "SET NEW.item_id = NEW.item_id + 1"},
	}
}

func (suite *ApplierTestSuite) triggerTables() []string {
	return suite.queryStrings("SELECT event_object_table FROM information_schema.triggers WHERE trigger_schema = 'test' AND trigger_name = 'testing_bi_v2'")
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverDropsGhostTriggersWhenRenameFails() {
	ctx := context.Background()
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()
	suite.includeGhostTrigger(applier)

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	// Taking the old table name after the lock has MySQL reject the RENAME
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestOldTableName()))
	suite.Require().NoError(err)
	err = suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables)
	var mysqlErr *drivermysql.MySQLError
	suite.Require().ErrorAs(err, &mysqlErr)
	suite.Require().NotErrorIs(err, errSingleSessionGhostTriggersLeftBehind)

	// The trigger was dropped before unlocking
	suite.Require().Empty(suite.triggerTables())
	suite.requireWriteBlocked()
	suite.Require().NoError(applier.SingleSessionCutOverRelease())

	// Replayed rows don't fire it, and the next attempt creates it again
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))
	suite.Require().Equal(
		[]string{"1:10:ghost", "2:20:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)
	_, err = suite.db.ExecContext(ctx, "DROP TABLE "+getTestOldTableName())
	suite.Require().NoError(err)
	suite.Require().NoError(applier.SingleSessionCutOverLock())
	suite.Require().NoError(suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables))
	suite.Require().NoError(applier.SingleSessionCutOverRelease())
	suite.Require().Equal([]string{testMysqlTableName}, suite.triggerTables())
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverDropsGhostTriggersWhenLostRenameDidNotGoThrough() {
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()
	suite.includeGhostTrigger(applier)
	loseSingleSessionRenameResponse(suite.T(), func(context.Context, *gosql.Conn, string) error { return nil })

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	err := suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables)
	suite.Require().ErrorIs(err, drivermysql.ErrInvalidConn)
	suite.Require().NotErrorIs(err, errSingleSessionGhostTriggersLeftBehind)
	suite.Require().Empty(suite.triggerTables())

	_ = applier.SingleSessionCutOverRelease()
	suite.Require().NoError(suite.applyDMLWithin(applier, singleSessionTestInsertEvent(2, 20)))
	suite.Require().Equal(
		[]string{"1:10:ghost", "2:20:ghost"},
		suite.queryStrings("SELECT CONCAT_WS(':', id, item_id, extra) FROM "+getTestGhostTableName()+" ORDER BY id"),
	)
}

// rejectSingleSessionRenameOnDeadSession makes the cut-over RENAME fail with a MySQL error after ending its session
func rejectSingleSessionRenameOnDeadSession(t *testing.T, db *gosql.DB) {
	original := singleSessionRename
	t.Cleanup(func() { singleSessionRename = original })
	singleSessionRename = func(ctx context.Context, conn *gosql.Conn, query string) error {
		var sessionId int64
		if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&sessionId); err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf("KILL %d", sessionId)); err != nil {
			return err
		}
		for {
			var n int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.processlist WHERE id = ?", sessionId).Scan(&n); err != nil {
				return err
			}
			if n == 0 {
				return &drivermysql.MySQLError{Number: 1050, Message: "rejected by the test"}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverReportsGhostTriggersLeftBehind() {
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()
	suite.includeGhostTrigger(applier)
	rejectSingleSessionRenameOnDeadSession(suite.T(), suite.db)

	suite.Require().NoError(applier.SingleSessionCutOverLock())
	err := suite.within("SingleSessionCutOverSwapTables", applier.SingleSessionCutOverSwapTables)
	suite.Require().ErrorIs(err, errSingleSessionGhostTriggersLeftBehind)
	suite.Require().Equal([]string{"_testing_gho"}, suite.triggerTables())
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverLockFailsWhenOldTableExists() {
	ctx := context.Background()
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestOldTableName()))
	suite.Require().NoError(err)

	suite.Require().ErrorContains(applier.SingleSessionCutOverLock(), "expected magic comment")
	suite.Require().Nil(applier.singleSessionCutOverConn)
	suite.requireNotLocked()
}

func (suite *ApplierTestSuite) TestSingleSessionCutOverLockFailsWithoutMarkerTable() {
	ctx := context.Background()
	applier := suite.newSingleSessionCutOverApplier(false)
	defer applier.Teardown()
	defer applier.SingleSessionCutOverRelease()

	_, err := suite.db.ExecContext(ctx, "DROP TABLE "+getTestCutOverMarkerTableName())
	suite.Require().NoError(err)

	suite.Require().ErrorContains(applier.SingleSessionCutOverLock(), "doesn't exist")
	suite.Require().Nil(applier.singleSessionCutOverConn)
	suite.Require().Nil(applier.dmlConnOverride)
	suite.requireNotLocked()
}

// requireNotLocked asserts that other sessions can write to the original and ghost tables
func (suite *ApplierTestSuite) requireNotLocked() {
	ctx := context.Background()
	conn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "SET SESSION lock_wait_timeout = 1")
	suite.Require().NoError(err)
	_, err = conn.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (5, 50)", getTestTableName()))
	suite.Require().NoError(err)
	_, err = conn.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (5, 50)", getTestGhostTableName()))
	suite.Require().NoError(err)
}

// singleSessionTestWriters writes to the original table from several sessions,
// tracking what the table should hold. Writers are paced so they don't starve the row copy.
type singleSessionTestWriters struct {
	db       *gosql.DB
	stopping chan struct{}
	wg       sync.WaitGroup

	mu         sync.Mutex
	expected   map[int]int // id -> v
	writes     int
	inserts    int
	maxLatency time.Duration
	errs       []error
}

func startSingleSessionTestWriters(db *gosql.DB, initialRows map[int]int, numWriters int) *singleSessionTestWriters {
	w := &singleSessionTestWriters{db: db, stopping: make(chan struct{}), expected: initialRows}
	for i := 0; i < numWriters; i++ {
		w.wg.Add(1)
		go w.write(i)
	}
	return w
}

func (w *singleSessionTestWriters) write(writer int) {
	defer w.wg.Done()
	ctx := context.Background()
	exec := func(query string, onSuccess func()) bool {
		start := time.Now()
		_, err := w.db.ExecContext(ctx, query)
		latency := time.Since(start)
		if err != nil {
			w.mu.Lock()
			w.errs = append(w.errs, fmt.Errorf("%s: %w", query, err))
			w.mu.Unlock()
			return false
		}
		w.mu.Lock()
		w.writes++
		w.maxLatency = max(w.maxLatency, latency)
		onSuccess()
		w.mu.Unlock()
		return true
	}
	for i := 0; ; i++ {
		select {
		case <-w.stopping:
			return
		case <-time.After(10 * time.Millisecond):
		}
		id := 1_000_000*(writer+1) + i
		if !exec(fmt.Sprintf("INSERT INTO %s (id, v) VALUES (%d, %d)", getTestTableName(), id, id), func() { w.expected[id] = id; w.inserts++ }) {
			return
		}
		if i%3 == 0 {
			if !exec(fmt.Sprintf("DELETE FROM %s WHERE id = %d", getTestTableName(), id), func() { delete(w.expected, id) }) {
				return
			}
		}
		target := i % 100
		if !exec(fmt.Sprintf("UPDATE %s SET v = v + 1 WHERE id = %d", getTestTableName(), target), func() { w.expected[target]++ }) {
			return
		}
	}
}

func (w *singleSessionTestWriters) writeCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes
}

func (suite *MigratorTestSuite) requireWritesContinue(w *singleSessionTestWriters) {
	writes := w.writeCount()
	suite.Require().Eventually(func() bool { return w.writeCount() > writes+50 }, 10*time.Second, 10*time.Millisecond)
}

func (w *singleSessionTestWriters) stop() {
	close(w.stopping)
	w.wg.Wait()
}

func (suite *MigratorTestSuite) requireTableMatchesWrites(w *singleSessionTestWriters) {
	w.stop()
	suite.Require().Empty(w.errs, "client writes failed")

	actual, err := querySingleSessionTestRows(suite.db, getTestTableName())
	suite.Require().NoError(err)
	suite.Require().Equal(w.expected, actual)
	suite.T().Logf("%d client writes, %d rows, slowest write %s", w.writes, len(actual), w.maxLatency)
}

func querySingleSessionTestRows(db *gosql.DB, table string) (map[int]int, error) {
	rows, err := db.Query("SELECT id, v FROM " + table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	actual := map[int]int{}
	for rows.Next() {
		var id, v int
		if err := rows.Scan(&id, &v); err != nil {
			return nil, err
		}
		actual[id] = v
	}
	return actual, rows.Err()
}

func (suite *MigratorTestSuite) requireGhostTablesDropped() {
	var tables int
	suite.Require().NoError(suite.db.QueryRow(fmt.Sprintf(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '%s' AND table_name IN ('_%s_ghc', '_%s_ghm')", testMysqlDatabase, testMysqlTableName, testMysqlTableName,
	)).Scan(&tables))
	suite.Require().Zero(tables)
}

func (suite *MigratorTestSuite) createSingleSessionTestTable() map[int]int {
	rows, err := createSingleSessionTestTableOn(suite.db)
	suite.Require().NoError(err)
	return rows
}

func createSingleSessionTestTableOn(db *gosql.DB) (map[int]int, error) {
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, v INT)", getTestTableName())); err != nil {
		return nil, err
	}
	rows := map[int]int{}
	for id := 0; id < 1000; id++ {
		rows[id] = id
	}
	_, err := db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, v) SELECT n, n FROM (WITH RECURSIVE seq (n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < 999) SELECT n FROM seq) AS s", getTestTableName()))
	return rows, err
}

func (suite *MigratorTestSuite) newSingleSessionTestMigrationContext(alter string) *base.MigrationContext {
	connectionConfig, err := getTestConnectionConfig(context.Background(), suite.mysqlContainer)
	suite.Require().NoError(err)
	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.InspectorConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.CutOverType = base.CutOverSingleSessionAtomic
	migrationContext.AlterStatement = alter
	migrationContext.AlterStatementOptions = alter
	migrationContext.DropServeSocket = true
	migrationContext.InitiallyDropOldTable = true
	return migrationContext
}

func TestSingleSessionWriteFuncsApplyEventsWithoutSleeping(t *testing.T) {
	migrationContext := base.NewMigrationContext()
	migrationContext.CutOverType = base.CutOverSingleSessionAtomic
	migrator := NewMigrator(migrationContext, "0.0.0")
	migrator.throttler = NewThrottler(migrationContext, nil, nil, "0.0.0")
	idle := make(chan struct{}, 1)
	original := writeFuncsIdle
	t.Cleanup(func() { writeFuncsIdle = original })
	writeFuncsIdle = func() {
		select {
		case idle <- struct{}{}:
		default:
		}
	}

	stopped := make(chan error, 1)
	go func() { stopped <- migrator.executeWriteFuncs() }()
	defer func() {
		atomic.StoreInt64(&migrator.finishedMigrating, 1)
		require.NoError(t, <-stopped)
	}()

	// Both queues are empty, so the loop goes idle
	select {
	case <-idle:
	case <-time.After(5 * time.Second):
		t.Fatal("the write loop did not go idle")
	}
	applied := make(chan time.Duration, 1)
	queuedAt := time.Now()
	var applyEventFunc tableWriteFunc = func() error {
		applied <- time.Since(queuedAt)
		return nil
	}
	migrator.applyEventsQueue <- newApplyEventStructByFunc(&applyEventFunc)
	select {
	case latency := <-applied:
		require.Less(t, latency, 300*time.Millisecond)
	case <-time.After(5 * time.Second):
		t.Fatal("the event was not applied")
	}
}

func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOver() {
	initialRows := suite.createSingleSessionTestTable()

	// Clients write throughout the migration, without errors or lost writes
	writers := startSingleSessionTestWriters(suite.db, initialRows, 4)
	migrationContext := suite.newSingleSessionTestMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
	suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
	suite.requireWritesContinue(writers)
	suite.requireTableMatchesWrites(writers)
	suite.requireGhostTablesDropped()
	suite.T().Logf("tables locked for %s", migrationContext.RenameTablesEndTime.Sub(migrationContext.LockTablesStartTime))

	var oldColumns, newColumns, newDefaults int
	suite.Require().NoError(suite.db.QueryRow(
		"SELECT COUNT(*), SUM(foobar = 'new') FROM "+getTestTableName(),
	).Scan(&newColumns, &newDefaults))
	suite.Require().Equal(newColumns, newDefaults)
	suite.Require().NoError(suite.db.QueryRow(fmt.Sprintf(
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = '%s' AND table_name = '_%s_del'", testMysqlDatabase, testMysqlTableName,
	)).Scan(&oldColumns))
	suite.Require().Equal(2, oldColumns)
}

func (suite *MigratorTestSuite) testMigrateWithSingleSessionAtomicCutOverIncludeTriggers(rejectFirstRename bool) {
	ctx := context.Background()
	initialRows := suite.createSingleSessionTestTable()
	renames := 0
	if rejectFirstRename {
		original := singleSessionRename
		suite.T().Cleanup(func() { singleSessionRename = original })
		singleSessionRename = func(ctx context.Context, conn *gosql.Conn, query string) error {
			if renames++; renames == 1 {
				return &drivermysql.MySQLError{Number: 1050, Message: "rejected by the test"}
			}
			return original(ctx, conn, query)
		}
	}
	_, err := suite.db.ExecContext(ctx, "CREATE TABLE test.testing_audit (id INT)")
	suite.Require().NoError(err)
	suite.T().Cleanup(func() {
		_, err := suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS test.testing_audit")
		suite.Assert().NoError(err)
	})
	_, err = suite.db.ExecContext(ctx, "CREATE TRIGGER test.testing_ai AFTER INSERT ON test.testing FOR EACH ROW INSERT INTO test.testing_audit (id) VALUES (NEW.id)")
	suite.Require().NoError(err)

	writers := startSingleSessionTestWriters(suite.db, initialRows, 2)
	migrationContext := suite.newSingleSessionTestMigrationContext("ADD COLUMN foobar VARCHAR(255)")
	migrationContext.IncludeTriggers = true
	migrationContext.TriggerSuffix = "_v2"
	suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
	suite.requireWritesContinue(writers)
	suite.requireTableMatchesWrites(writers)

	var triggerTable string
	suite.Require().NoError(suite.db.QueryRow(
		"SELECT event_object_table FROM information_schema.triggers WHERE trigger_schema = 'test' AND trigger_name = 'testing_ai_v2'",
	).Scan(&triggerTable))
	suite.Require().Equal(testMysqlTableName, triggerTable)

	// Every client insert fired the trigger exactly once, and gh-ost's own writes fired none
	var audited int
	suite.Require().NoError(suite.db.QueryRow("SELECT COUNT(*) FROM test.testing_audit").Scan(&audited))
	suite.Require().Positive(writers.inserts)
	suite.Require().Equal(writers.inserts, audited)
	if rejectFirstRename {
		suite.Require().Equal(2, renames)
	}
}

func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOverIncludeTriggers() {
	suite.testMigrateWithSingleSessionAtomicCutOverIncludeTriggers(false)
}

// The triggers created for a rejected RENAME don't fire on the rows replayed before the next attempt
func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOverIncludeTriggersRetriesRejectedRename() {
	suite.testMigrateWithSingleSessionAtomicCutOverIncludeTriggers(true)
}

func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOverRetriesAfterSessionKilled() {
	ctx := context.Background()
	initialRows := suite.createSingleSessionTestTable()
	writers := startSingleSessionTestWriters(suite.db, initialRows, 2)

	migrationContext := suite.newSingleSessionTestMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
	// Fewer retries than the lock timeout lasts: waiting it out would abort the migration
	migrationContext.CutOverLockTimeoutSeconds = 10
	migrationContext.SetDefaultNumRetries(3)
	postponeFile := filepath.Join(suite.T().TempDir(), "postpone")
	suite.Require().NoError(os.WriteFile(postponeFile, nil, 0o644))
	migrationContext.PostponeCutOverFlagFile = postponeFile

	migrated := make(chan error, 1)
	go func() { migrated <- NewMigrator(migrationContext, "0.0.0").Migrate() }()

	// Leave a large backlog to apply under the lock
	suite.Require().Eventually(func() bool {
		return atomic.LoadInt64(&migrationContext.IsPostponingCutOver) == 1
	}, 2*time.Minute, 10*time.Millisecond)
	conn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer conn.Close()
	for _, query := range []string{
		"SET SESSION cte_max_recursion_depth = 100000",
		"BEGIN",
		fmt.Sprintf("INSERT INTO %s (id, v) SELECT n, n FROM (WITH RECURSIVE seq (n) AS (SELECT 10000000 UNION ALL SELECT n + 1 FROM seq WHERE n < 10029999) SELECT n FROM seq) AS s", getTestTableName()),
	} {
		_, err := conn.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}
	suite.Require().NoError(os.Remove(postponeFile))
	suite.Require().Eventually(func() bool {
		var n int
		err := suite.db.QueryRow(`SELECT COUNT(*) FROM information_schema.processlist
			WHERE info LIKE 'lock /* gh-ost */ tables%' AND state = 'Waiting for table metadata lock'`).Scan(&n)
		return err == nil && n > 0
	}, 30*time.Second, 5*time.Millisecond)
	_, err = conn.ExecContext(ctx, "COMMIT")
	suite.Require().NoError(err)
	writers.mu.Lock()
	for id := 10000000; id < 10030000; id++ {
		writers.expected[id] = id
	}
	writers.mu.Unlock()

	// Kill the session holding the lock while it applies the backlog
	var sessionId int64
	suite.Require().Eventually(func() bool {
		err := suite.db.QueryRow(`SELECT t.processlist_id FROM performance_schema.metadata_locks m
			JOIN performance_schema.threads t ON t.thread_id = m.owner_thread_id
			WHERE m.object_schema = 'test' AND m.object_name = 'testing'
			AND m.lock_type = 'SHARED_NO_READ_WRITE' AND m.lock_status = 'GRANTED'`).Scan(&sessionId)
		return err == nil
	}, 30*time.Second, 5*time.Millisecond)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("KILL %d", sessionId))
	suite.Require().NoError(err)

	select {
	case err := <-migrated:
		suite.Require().NoError(err)
	case <-time.After(3 * time.Minute):
		suite.FailNow("Migrate did not return")
	}
	suite.requireWritesContinue(writers)
	suite.requireTableMatchesWrites(writers)
	suite.requireGhostTablesDropped()
	var newColumns int
	suite.Require().NoError(suite.db.QueryRow(
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = 'test' AND table_name = 'testing' AND column_name = 'foobar'",
	).Scan(&newColumns))
	suite.Require().Equal(1, newColumns)
}

func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOverWhenRenameResponseIsLost() {
	ctx := context.Background()
	initialRows := suite.createSingleSessionTestTable()
	writers := startSingleSessionTestWriters(suite.db, initialRows, 2)
	loseSingleSessionRenameResponse(suite.T(), runSingleSessionRename)

	migrationContext := suite.newSingleSessionTestMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
	migrationContext.Checkpoint = true
	migrationContext.CheckpointIntervalSeconds = 10
	suite.T().Cleanup(func() {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`_%s_ghk`", testMysqlDatabase, testMysqlTableName))
		suite.Assert().NoError(err)
	})
	suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
	suite.requireWritesContinue(writers)
	suite.requireTableMatchesWrites(writers)
	suite.requireGhostTablesDropped()

	// --revert needs the checkpoint written after the cut-over
	var cutOverCheckpoints int
	suite.Require().NoError(suite.db.QueryRow(fmt.Sprintf(
		"SELECT COUNT(*) FROM `%s`.`_%s_ghk` WHERE gh_ost_is_cutover = 1", testMysqlDatabase, testMysqlTableName,
	)).Scan(&cutOverCheckpoints))
	suite.Require().Equal(1, cutOverCheckpoints)
}

func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOverAbortsOnUnknownRenameOutcome() {
	ctx := context.Background()
	suite.createSingleSessionTestTable()
	renames := 0
	loseSingleSessionRenameResponse(suite.T(), func(context.Context, *gosql.Conn, string) error {
		renames++
		_, err := suite.db.Exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestOldTableName()))
		return err
	})
	suite.T().Cleanup(func() {
		for _, table := range []string{"ghc", "ghm"} {
			_, err := suite.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`_%s_%s`", testMysqlDatabase, testMysqlTableName, table))
			suite.Assert().NoError(err)
		}
	})

	migrationContext := suite.newSingleSessionTestMigrationContext("ADD COLUMN foobar VARCHAR(255)")
	migrationContext.SetDefaultNumRetries(3)
	err := NewMigrator(migrationContext, "0.0.0").Migrate()
	suite.Require().ErrorIs(err, errSingleSessionRenameOutcomeUnknown)
	suite.Require().Equal(1, renames)
}

func (suite *MigratorTestSuite) TestMigrateWithSingleSessionAtomicCutOverAbortsOnGhostTriggersLeftBehind() {
	ctx := context.Background()
	suite.createSingleSessionTestTable()
	_, err := suite.db.ExecContext(ctx, "CREATE TRIGGER test.testing_bi BEFORE INSERT ON test.testing FOR EACH ROW SET NEW.v = NEW.v")
	suite.Require().NoError(err)
	rejectSingleSessionRenameOnDeadSession(suite.T(), suite.db)
	renames := 0
	rejectOnDeadSession := singleSessionRename
	singleSessionRename = func(ctx context.Context, conn *gosql.Conn, query string) error {
		renames++
		return rejectOnDeadSession(ctx, conn, query)
	}
	suite.T().Cleanup(func() {
		for _, table := range []string{"ghc", "ghm"} {
			_, err := suite.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`_%s_%s`", testMysqlDatabase, testMysqlTableName, table))
			suite.Assert().NoError(err)
		}
	})

	migrationContext := suite.newSingleSessionTestMigrationContext("ADD COLUMN foobar VARCHAR(255)")
	migrationContext.IncludeTriggers = true
	migrationContext.TriggerSuffix = "_v2"
	migrationContext.SetDefaultNumRetries(3)
	err = NewMigrator(migrationContext, "0.0.0").Migrate()
	suite.Require().ErrorIs(err, errSingleSessionGhostTriggersLeftBehind)
	suite.Require().Equal(1, renames)
}

func (suite *MigratorTestSuite) countTestTableIndexes(indexName string) int {
	var indexes int
	suite.Require().NoError(suite.db.QueryRow(fmt.Sprintf(
		"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = '%s' AND table_name = '%s' AND index_name = '%s'", testMysqlDatabase, testMysqlTableName, indexName,
	)).Scan(&indexes))
	return indexes
}

func (suite *MigratorTestSuite) TestRevertWithSingleSessionAtomicCutOver() {
	initialRows := suite.createSingleSessionTestTable()

	var oldTableName string
	{
		migrationContext := suite.newSingleSessionTestMigrationContext("ADD INDEX idx_v (v)")
		migrationContext.Checkpoint = true
		migrationContext.CheckpointIntervalSeconds = 10
		migrationContext.UseGTIDs = true
		suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
		oldTableName = migrationContext.GetOldTableName()
	}
	suite.Require().Equal(1, suite.countTestTableIndexes("idx_v"))

	// Writes after the migration must be carried back by the revert
	writers := startSingleSessionTestWriters(suite.db, initialRows, 2)
	{
		migrationContext := suite.newSingleSessionTestMigrationContext("")
		migrationContext.InitiallyDropOldTable = false
		migrationContext.UseGTIDs = true
		migrationContext.Revert = true
		migrationContext.OldTableName = oldTableName
		suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Revert())
		oldTableName = migrationContext.GetOldTableName()
	}
	suite.requireWritesContinue(writers)
	suite.requireTableMatchesWrites(writers)
	suite.requireGhostTablesDropped()

	suite.Require().Zero(suite.countTestTableIndexes("idx_v"), "the revert should have swapped the pre-migration table back in")
	_, err := suite.db.Exec(fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", testMysqlDatabase, oldTableName))
	suite.Require().NoError(err)
}
