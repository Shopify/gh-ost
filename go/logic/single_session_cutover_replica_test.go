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
	"sync/atomic"
	"testing"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/mysql"
	"github.com/stretchr/testify/suite"
	"github.com/testcontainers/testcontainers-go"
	testmysql "github.com/testcontainers/testcontainers-go/modules/mysql"
)

// SingleSessionReplicaTestSuite runs single-session cut-overs with --test-on-replica and --migrate-on-replica
type SingleSessionReplicaTestSuite struct {
	suite.Suite

	primaryContainer testcontainers.Container
	replicaContainer testcontainers.Container
	primary          *gosql.DB
	replica          *gosql.DB
	mysqlVersion     string
	initialRows      map[int]int
}

func (suite *SingleSessionReplicaTestSuite) runMysqlContainer(serverId int) (testcontainers.Container, *gosql.DB) {
	ctx := context.Background()
	container, err := testmysql.Run(ctx,
		testMysqlContainerImage,
		testmysql.WithDatabase(testMysqlDatabase),
		testmysql.WithUsername(testMysqlUser),
		testmysql.WithPassword(testMysqlPass),
		testmysql.WithConfigFile("my.cnf.test"),
		testcontainers.WithCmdArgs(fmt.Sprintf("--server-id=%d", serverId)),
	)
	suite.Require().NoError(err)
	dsn, err := container.ConnectionString(ctx)
	suite.Require().NoError(err)
	db, err := gosql.Open("mysql", dsn)
	suite.Require().NoError(err)
	return container, db
}

func (suite *SingleSessionReplicaTestSuite) SetupSuite() {
	suite.primaryContainer, suite.primary = suite.runMysqlContainer(1)
	suite.replicaContainer, suite.replica = suite.runMysqlContainer(2)
	suite.Require().NoError(suite.primary.QueryRow("SELECT @@version").Scan(&suite.mysqlVersion))
}

func (suite *SingleSessionReplicaTestSuite) TearDownSuite() {
	suite.Assert().NoError(suite.primary.Close())
	suite.Assert().NoError(suite.replica.Close())
	suite.Assert().NoError(testcontainers.TerminateContainer(suite.primaryContainer))
	suite.Assert().NoError(testcontainers.TerminateContainer(suite.replicaContainer))
}

// SetupTest starts each test with a new test table on the primary, replicated to the replica
func (suite *SingleSessionReplicaTestSuite) SetupTest() {
	ctx := context.Background()
	for _, query := range []string{"STOP REPLICA", "RESET REPLICA ALL", "DROP DATABASE IF EXISTS test", "CREATE DATABASE test"} {
		_, err := suite.replica.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}
	for _, query := range []string{"DROP DATABASE IF EXISTS test", "CREATE DATABASE test"} {
		_, err := suite.primary.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}
	primaryIP, err := suite.primaryContainer.ContainerIP(ctx)
	suite.Require().NoError(err)
	file, pos := suite.primaryBinlogPosition()
	for _, query := range []string{
		fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST = '%s', SOURCE_PORT = 3306, SOURCE_USER = '%s', SOURCE_PASSWORD = '%s', SOURCE_LOG_FILE = '%s', SOURCE_LOG_POS = %d, GET_SOURCE_PUBLIC_KEY = 1",
			primaryIP, testMysqlUser, testMysqlPass, file, pos),
		"START REPLICA",
	} {
		_, err := suite.replica.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}

	suite.initialRows, err = createSingleSessionTestTableOn(suite.primary)
	suite.Require().NoError(err)
	suite.waitForReplica()

	os.Remove(filepath.Join(os.TempDir(), "gh-ost.sock"))
}

func (suite *SingleSessionReplicaTestSuite) primaryBinlogPosition() (file string, pos int64) {
	var doDB, ignoreDB, gtidSet gosql.NullString
	suite.Require().NoError(suite.primary.QueryRow("SHOW "+mysql.ReplicaTermFor(suite.mysqlVersion, "master status")).Scan(&file, &pos, &doDB, &ignoreDB, &gtidSet))
	return file, pos
}

// waitForReplica waits for the replica to apply everything written to the primary so far
func (suite *SingleSessionReplicaTestSuite) waitForReplica() {
	file, pos := suite.primaryBinlogPosition()
	var result gosql.NullInt64
	suite.Require().NoError(suite.replica.QueryRow("SELECT SOURCE_POS_WAIT(?, ?, 60)", file, pos).Scan(&result))
	suite.Require().True(result.Valid && result.Int64 >= 0, "replica did not catch up: %+v", result)
}

func (suite *SingleSessionReplicaTestSuite) replicationState() (io, sql string) {
	suite.Require().NoError(suite.replica.QueryRow("SELECT service_state FROM performance_schema.replication_connection_status").Scan(&io))
	suite.Require().NoError(suite.replica.QueryRow("SELECT service_state FROM performance_schema.replication_applier_status").Scan(&sql))
	return io, sql
}

func (suite *SingleSessionReplicaTestSuite) requireReplicationRunning() {
	io, sql := suite.replicationState()
	suite.Require().Equal([]string{"ON", "ON"}, []string{io, sql})
}

func (suite *SingleSessionReplicaTestSuite) requireReplicationStopped() {
	io, sql := suite.replicationState()
	suite.Require().Equal([]string{"OFF", "OFF"}, []string{io, sql})
}

func (suite *SingleSessionReplicaTestSuite) countColumns(db *gosql.DB, table, column string) int {
	var columns int
	suite.Require().NoError(db.QueryRow(
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = ? AND table_name = ? AND column_name = ?", testMysqlDatabase, table, column,
	).Scan(&columns))
	return columns
}

func (suite *SingleSessionReplicaTestSuite) queryRows(db *gosql.DB, table string) map[int]int {
	rows, err := querySingleSessionTestRows(db, fmt.Sprintf("`%s`.`%s`", testMysqlDatabase, table))
	suite.Require().NoError(err)
	return rows
}

// requirePrimaryUntouched asserts that gh-ost left the primary alone
func (suite *SingleSessionReplicaTestSuite) requirePrimaryUntouched() {
	rows, err := suite.primary.Query("SELECT table_name FROM information_schema.tables WHERE table_schema = ?", testMysqlDatabase)
	suite.Require().NoError(err)
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var table string
		suite.Require().NoError(rows.Scan(&table))
		tables = append(tables, table)
	}
	suite.Require().NoError(rows.Err())
	suite.Require().Equal([]string{testMysqlTableName}, tables)
	suite.Require().Zero(suite.countColumns(suite.primary, testMysqlTableName, "foobar"))
}

func (suite *SingleSessionReplicaTestSuite) requireWritesSucceeded(w *singleSessionTestWriters) {
	w.stop()
	suite.Require().Empty(w.errs, "client writes failed")
	suite.Require().Positive(w.writeCount())
}

// replicationHooks counts how often gh-ost stops and starts replication
type replicationHooks struct {
	base.Hooks
	stops  atomic.Int64
	starts atomic.Int64
}

func (h *replicationHooks) OnStopReplication() error {
	h.stops.Add(1)
	return h.Hooks.OnStopReplication()
}

func (h *replicationHooks) OnStartReplication() error {
	h.starts.Add(1)
	return h.Hooks.OnStartReplication()
}

func (suite *SingleSessionReplicaTestSuite) newMigrationContext(alter string) (*base.MigrationContext, *replicationHooks) {
	ctx := context.Background()
	primaryConfig, err := getTestConnectionConfig(ctx, suite.primaryContainer)
	suite.Require().NoError(err)
	replicaConfig, err := getTestConnectionConfig(ctx, suite.replicaContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.InspectorConnectionConfig = replicaConfig
	// The replica knows the primary by its container IP, which isn't reachable from here
	migrationContext.AssumeMasterHostname = primaryConfig.Key.String()
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.CutOverType = base.CutOverSingleSessionAtomic
	migrationContext.AlterStatement = alter
	migrationContext.AlterStatementOptions = alter
	migrationContext.DropServeSocket = true
	migrationContext.InitiallyDropOldTable = true
	hooks := &replicationHooks{Hooks: NewHooksExecutor(migrationContext)}
	migrationContext.Hooks = hooks
	return migrationContext, hooks
}

// requireTestedOnReplica asserts that the replica has its original table back, next to the migrated
// ghost table, and that replication is stopped
func (suite *SingleSessionReplicaTestSuite) requireTestedOnReplica() {
	suite.requireReplicationStopped()
	suite.Require().Zero(suite.countColumns(suite.replica, testMysqlTableName, "foobar"))
	suite.Require().Equal(1, suite.countColumns(suite.replica, "_testing_gho", "foobar"))
	suite.Require().Equal(suite.queryRows(suite.replica, testMysqlTableName), suite.queryRows(suite.replica, "_testing_gho"))
	suite.requirePrimaryUntouched()
}

func (suite *SingleSessionReplicaTestSuite) TestTestOnReplica() {
	writers := startSingleSessionTestWriters(suite.primary, suite.initialRows, 2)
	migrationContext, hooks := suite.newMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
	migrationContext.TestOnReplica = true
	suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
	suite.requireWritesSucceeded(writers)

	suite.Require().Equal(int64(1), hooks.stops.Load())
	suite.Require().Zero(hooks.starts.Load())
	suite.requireTestedOnReplica()
}

func (suite *SingleSessionReplicaTestSuite) TestTestOnReplicaRetriesAfterLockTimeout() {
	ctx := context.Background()
	writers := startSingleSessionTestWriters(suite.primary, suite.initialRows, 2)

	// An open transaction on the replica keeps the cut-over from locking the table
	blocker, err := suite.replica.Conn(ctx)
	suite.Require().NoError(err)
	defer func() {
		blocker.ExecContext(ctx, "ROLLBACK")
		blocker.Close()
	}()
	for _, query := range []string{"BEGIN", "SELECT COUNT(*) FROM " + getTestTableName()} {
		_, err := blocker.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}

	migrationContext, hooks := suite.newMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
	migrationContext.TestOnReplica = true
	migrationContext.CutOverLockTimeoutSeconds = 1
	migrated := make(chan error, 1)
	go func() { migrated <- NewMigrator(migrationContext, "0.0.0").Migrate() }()

	// Let the first attempt time out on the lock
	lockWaits := func() int {
		var n int
		if err := suite.replica.QueryRow(`SELECT COUNT(*) FROM information_schema.processlist
			WHERE info LIKE 'lock /* gh-ost */ tables%' AND state = 'Waiting for table metadata lock'`).Scan(&n); err != nil {
			return -1
		}
		return n
	}
	suite.Require().Eventually(func() bool { return lockWaits() > 0 }, 2*time.Minute, 5*time.Millisecond)
	suite.Require().Eventually(func() bool { return lockWaits() == 0 }, 30*time.Second, 5*time.Millisecond)
	_, err = blocker.ExecContext(ctx, "COMMIT")
	suite.Require().NoError(err)

	select {
	case err := <-migrated:
		suite.Require().NoError(err)
	case <-time.After(2 * time.Minute):
		suite.FailNow("Migrate did not return")
	}
	suite.requireWritesSucceeded(writers)

	// The failed attempt started replication again, and the next one stopped it
	suite.Require().Positive(hooks.starts.Load())
	suite.Require().Equal(hooks.starts.Load()+1, hooks.stops.Load())
	suite.requireTestedOnReplica()
}

func (suite *SingleSessionReplicaTestSuite) TestTestOnReplicaWhenRenameResponseIsLost() {
	renames := 0
	loseSingleSessionRenameResponse(suite.T(), func(ctx context.Context, conn *gosql.Conn, query string) error {
		renames++
		return runSingleSessionRename(ctx, conn, query)
	})
	writers := startSingleSessionTestWriters(suite.primary, suite.initialRows, 2)
	migrationContext, hooks := suite.newMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
	migrationContext.TestOnReplica = true
	suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
	suite.requireWritesSucceeded(writers)

	suite.Require().Equal(1, renames)
	suite.Require().Equal(int64(1), hooks.stops.Load())
	suite.requireTestedOnReplica()
}

func (suite *SingleSessionReplicaTestSuite) TestMigrateOnReplicaAndRevert() {
	writers := startSingleSessionTestWriters(suite.primary, suite.initialRows, 2)

	var oldTableName string
	{
		migrationContext, hooks := suite.newMigrationContext("ADD COLUMN foobar VARCHAR(255) DEFAULT 'new'")
		migrationContext.MigrateOnReplica = true
		migrationContext.Checkpoint = true
		migrationContext.CheckpointIntervalSeconds = 10
		migrationContext.UseGTIDs = true
		suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Migrate())
		oldTableName = migrationContext.GetOldTableName()
		suite.Require().Zero(hooks.stops.Load())
	}
	suite.requireReplicationRunning()
	suite.Require().Equal(1, suite.countColumns(suite.replica, testMysqlTableName, "foobar"))

	// Writes to the primary keep replicating into the migrated table, and the revert carries them back
	{
		migrationContext, hooks := suite.newMigrationContext("")
		migrationContext.MigrateOnReplica = true
		migrationContext.InitiallyDropOldTable = false
		migrationContext.UseGTIDs = true
		migrationContext.Revert = true
		migrationContext.OldTableName = oldTableName
		suite.Require().NoError(NewMigrator(migrationContext, "0.0.0").Revert())
		suite.Require().Zero(hooks.stops.Load())
	}
	suite.requireReplicationRunning()
	suite.Require().Zero(suite.countColumns(suite.replica, testMysqlTableName, "foobar"))

	suite.requireWritesSucceeded(writers)
	suite.waitForReplica()
	suite.Require().Equal(writers.expected, suite.queryRows(suite.replica, testMysqlTableName))
	suite.Require().Equal(writers.expected, suite.queryRows(suite.primary, testMysqlTableName))
	suite.requirePrimaryUntouched()
}

func TestSingleSessionReplica(t *testing.T) {
	suite.Run(t, new(SingleSessionReplicaTestSuite))
}
