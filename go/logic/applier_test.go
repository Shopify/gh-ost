/*
   Copyright 2025 GitHub Inc.
         See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/testcontainers/testcontainers-go"
	testmysql "github.com/testcontainers/testcontainers-go/modules/mysql"

	"fmt"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/metrics"
	"github.com/github/gh-ost/go/mysql"
	"github.com/github/gh-ost/go/sql"
)

func TestApplierGenerateSqlModeQuery(t *testing.T) {
	migrationContext := base.NewMigrationContext()
	applier := NewApplier(migrationContext)

	{
		require.Equal(t,
			`sql_mode = CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO,STRICT_ALL_TABLES')`,
			applier.generateSqlModeQuery(),
		)
	}
	{
		migrationContext.SkipStrictMode = true
		migrationContext.AllowZeroInDate = false
		require.Equal(t,
			`sql_mode = CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO')`,
			applier.generateSqlModeQuery(),
		)
	}
	{
		migrationContext.SkipStrictMode = false
		migrationContext.AllowZeroInDate = true
		require.Equal(t,
			`sql_mode = REPLACE(REPLACE(CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO,STRICT_ALL_TABLES'), 'NO_ZERO_IN_DATE', ''), 'NO_ZERO_DATE', '')`,
			applier.generateSqlModeQuery(),
		)
	}
	{
		migrationContext.SkipStrictMode = true
		migrationContext.AllowZeroInDate = true
		require.Equal(t,
			`sql_mode = REPLACE(REPLACE(CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO'), 'NO_ZERO_IN_DATE', ''), 'NO_ZERO_DATE', '')`,
			applier.generateSqlModeQuery(),
		)
	}
}

func TestApplierUpdateModifiesUniqueKeyColumns(t *testing.T) {
	columns := sql.NewColumnList([]string{"id", "item_id", "item_text"})
	columnValues := sql.ToColumnValues([]interface{}{123456, 42, []uint8{116, 101, 115, 116}})

	migrationContext := base.NewMigrationContext()
	migrationContext.OriginalTableColumns = columns
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    t.Name(),
		Columns: *columns,
	}

	applier := NewApplier(migrationContext)

	t.Run("unmodified", func(t *testing.T) {
		modifiedColumn, isModified := applier.updateModifiesUniqueKeyColumns(&binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.UpdateDML,
			NewColumnValues:   columnValues,
			WhereColumnValues: columnValues,
		})
		require.Equal(t, "", modifiedColumn)
		require.False(t, isModified)
	})

	t.Run("modified", func(t *testing.T) {
		modifiedColumn, isModified := applier.updateModifiesUniqueKeyColumns(&binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.UpdateDML,
			NewColumnValues:   sql.ToColumnValues([]interface{}{123456, 24}),
			WhereColumnValues: columnValues,
		})
		require.Equal(t, "item_id", modifiedColumn)
		require.True(t, isModified)
	})
}

func TestApplierBuildDMLEventQuery(t *testing.T) {
	columns := sql.NewColumnList([]string{"id", "item_id"})
	columnValues := sql.ToColumnValues([]interface{}{123456, 42})

	migrationContext := base.NewMigrationContext()
	migrationContext.DatabaseName = "test"
	migrationContext.OriginalTableName = "test"
	migrationContext.OriginalTableColumns = columns
	migrationContext.SharedColumns = columns
	migrationContext.MappedSharedColumns = columns
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    t.Name(),
		Columns: *columns,
	}

	applier := NewApplier(migrationContext)
	applier.prepareQueries()

	t.Run("delete", func(t *testing.T) {
		binlogEvent := &binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.DeleteDML,
			WhereColumnValues: columnValues,
		}

		res := applier.buildDMLEventQuery(binlogEvent)
		require.Len(t, res, 1)
		require.NoError(t, res[0].err)
		require.Equal(t, `delete /* gh-ost `+"`test`.`_test_gho`"+` */
		from
			`+"`test`.`_test_gho`"+`
		where
			((`+"`id`"+` = ?) and (`+"`item_id`"+` = ?))`,
			strings.TrimSpace(res[0].query))
		require.Len(t, res[0].args, 2)
		require.Equal(t, 123456, res[0].args[0])
		require.Equal(t, 42, res[0].args[1])
	})

	t.Run("insert", func(t *testing.T) {
		binlogEvent := &binlog.BinlogDMLEvent{
			DatabaseName:    "test",
			DML:             binlog.InsertDML,
			NewColumnValues: columnValues,
		}
		res := applier.buildDMLEventQuery(binlogEvent)
		require.Len(t, res, 1)
		require.NoError(t, res[0].err)
		require.Equal(t,
			`insert /* gh-ost `+"`test`.`_test_gho`"+` */ ignore
		into
			`+"`test`.`_test_gho`"+`
			`+"(`id`, `item_id`)"+`
		values
			(?, ?)`,
			strings.TrimSpace(res[0].query))
		require.Len(t, res[0].args, 2)
		require.Equal(t, 123456, res[0].args[0])
		require.Equal(t, 42, res[0].args[1])
	})

	t.Run("update", func(t *testing.T) {
		binlogEvent := &binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.UpdateDML,
			NewColumnValues:   columnValues,
			WhereColumnValues: columnValues,
		}
		res := applier.buildDMLEventQuery(binlogEvent)
		require.Len(t, res, 1)
		require.NoError(t, res[0].err)
		require.Equal(t,
			`update /* gh-ost `+"`test`.`_test_gho`"+` */
			`+"`test`.`_test_gho`"+`
		set
			`+"`id`"+`=?, `+"`item_id`"+`=?
		where
			((`+"`id`"+` = ?) and (`+"`item_id`"+` = ?))`,
			strings.TrimSpace(res[0].query))
		require.Len(t, res[0].args, 4)
		require.Equal(t, 123456, res[0].args[0])
		require.Equal(t, 42, res[0].args[1])
		require.Equal(t, 123456, res[0].args[2])
		require.Equal(t, 42, res[0].args[3])
	})
}

func TestApplierInstantDDL(t *testing.T) {
	migrationContext := base.NewMigrationContext()
	migrationContext.DatabaseName = "test"
	migrationContext.SkipPortValidation = true
	migrationContext.OriginalTableName = "mytable"
	migrationContext.AlterStatementOptions = "ADD INDEX (foo)"
	applier := NewApplier(migrationContext)

	t.Run("instantDDLstmt", func(t *testing.T) {
		stmt := applier.generateInstantDDLQuery()
		require.Equal(t, "ALTER /* gh-ost */ TABLE `test`.`mytable` ADD INDEX (foo), ALGORITHM=INSTANT", stmt)
	})
}

func TestRetryOnLockWaitTimeout(t *testing.T) {
	oldRetrySleepFn := RetrySleepFn
	defer func() { RetrySleepFn = oldRetrySleepFn }()
	RetrySleepFn = func(d time.Duration) {} // no-op for tests

	logger := base.NewMigrationContext().Log

	lockWaitTimeoutErr := &drivermysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
	nonRetryableErr := &drivermysql.MySQLError{Number: 1845, Message: "ALGORITHM=INSTANT is not supported"}

	t.Run("success on first attempt", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return nil
		}, int64(5), logger)
		require.NoError(t, err)
		require.Equal(t, 1, calls)
	})

	t.Run("retry on lock wait timeout then succeed", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			if calls < 3 {
				return lockWaitTimeoutErr
			}
			return nil
		}, int64(5), logger)
		require.NoError(t, err)
		require.Equal(t, 3, calls)
	})

	t.Run("non-retryable error returns immediately", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return nonRetryableErr
		}, int64(5), logger)
		require.ErrorIs(t, err, nonRetryableErr)
		require.Equal(t, 1, calls)
	})

	t.Run("non-mysql error returns immediately", func(t *testing.T) {
		calls := 0
		genericErr := errors.New("connection refused")
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return genericErr
		}, int64(5), logger)
		require.ErrorIs(t, err, genericErr)
		require.Equal(t, 1, calls)
	})

	t.Run("exhausts all retries", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return lockWaitTimeoutErr
		}, int64(5), logger)
		require.ErrorIs(t, err, lockWaitTimeoutErr)
		require.Equal(t, 5, calls)
	})
}

func TestClassifyAnalyzeTableResult(t *testing.T) {
	tests := []struct {
		name string
		rows []analyzeTableResultRow
		// errContains is the substring the refusal error must carry; empty means expect success.
		// Asserting the substring proves which branch refused and that the underlying cause
		// propagates to the operator, rather than accepting any error.
		errContains string
	}{
		{
			name: "status OK passes",
			rows: []analyzeTableResultRow{{msgType: "status", msgText: "OK"}},
		},
		{
			// gh-ost lowercases Msg_type and folds Msg_text, so a differently-cased OK still passes.
			name: "status OK is matched case-insensitively",
			rows: []analyzeTableResultRow{{msgType: "Status", msgText: "ok"}},
		},
		{
			// The fail-open the PR fixes: MySQL reports a table-level failure as an Error row while
			// the statement succeeds at the protocol level. An error row must refuse cut-over.
			name:        "error row refuses cut-over",
			rows:        []analyzeTableResultRow{{msgType: "Error", msgText: "Table 'test._testing_gho' doesn't exist"}},
			errContains: "doesn't exist",
		},
		{
			// An error row must refuse even when a status-OK row is also present — this is the case
			// that exercises the error-row clause independently of the missing-status-OK clause.
			name: "error row refuses even alongside status OK",
			rows: []analyzeTableResultRow{
				{msgType: "Error", msgText: "Incorrect key file for table"},
				{msgType: "status", msgText: "OK"},
			},
			errContains: "Incorrect key file",
		},
		{
			// All rows are scanned: a status-OK row must not short-circuit a later error row.
			name: "status OK before a later error row still refuses",
			rows: []analyzeTableResultRow{
				{msgType: "status", msgText: "OK"},
				{msgType: "Error", msgText: "late corruption error"},
			},
			errContains: "late corruption error",
		},
		{
			name:        "status row that is not OK refuses cut-over",
			rows:        []analyzeTableResultRow{{msgType: "status", msgText: "Operation failed"}},
			errContains: "did not report status OK",
		},
		{
			name:        "empty result refuses cut-over (fail-closed)",
			rows:        nil,
			errContains: "did not report status OK",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyAnalyzeTableResult("_testing_gho", tc.rows)
			if tc.errContains == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errContains)
			}
		})
	}
}

type ApplierTestSuite struct {
	suite.Suite

	mysqlContainer testcontainers.Container
	db             *gosql.DB

	// cutOver is the current test's atomic cut-over, if any; see lockForCutOver.
	cutOver *atomicCutOverTestHarness
}

func (suite *ApplierTestSuite) SetupSuite() {
	ctx := context.Background()
	mysqlContainer, err := testmysql.Run(ctx,
		testMysqlContainerImage,
		testmysql.WithDatabase(testMysqlDatabase),
		testmysql.WithUsername(testMysqlUser),
		testmysql.WithPassword(testMysqlPass),
		testmysql.WithConfigFile("my.cnf.test"),
	)
	suite.Require().NoError(err)

	suite.mysqlContainer = mysqlContainer

	dsn, err := mysqlContainer.ConnectionString(ctx)
	suite.Require().NoError(err)

	db, err := gosql.Open("mysql", dsn)
	suite.Require().NoError(err)

	suite.db = db
}

func (suite *ApplierTestSuite) TearDownSuite() {
	suite.Assert().NoError(suite.db.Close())
	suite.Assert().NoError(testcontainers.TerminateContainer(suite.mysqlContainer))
}

func (suite *ApplierTestSuite) SetupTest() {
	ctx := context.Background()
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", testMysqlDatabase))
	suite.Require().NoError(err)
}

func (suite *ApplierTestSuite) TearDownTest() {
	ctx := context.Background()

	// A test that failed before handing over the lock would otherwise leave the tables locked,
	// and the drops below waiting for them forever.
	if h := suite.cutOver; h != nil {
		suite.cutOver = nil
		h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
		select {
		case <-h.lockSessionExited:
		case <-time.After(30 * time.Second):
			suite.Fail("the cut-over lock session did not exit")
		}
	}

	_, err := suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestTableName())
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestGhostTableName())
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestOldTableName())
	suite.Require().NoError(err)
}

func (suite *ApplierTestSuite) TestInitDBConnections() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	mysqlVersion, _ := strings.CutPrefix(testMysqlContainerImage, "mysql:")
	suite.Require().Equal(mysqlVersion, migrationContext.ApplierMySQLVersion)
	suite.Require().Equal(int64(28800), migrationContext.ApplierWaitTimeout)
	suite.Require().Equal("+00:00", migrationContext.ApplierTimeZone)

	suite.Require().Equal(sql.NewColumnList([]string{"id", "item_id"}), migrationContext.OriginalTableColumnsOnApplier)
}

func (suite *ApplierTestSuite) TestApplyDMLEventQueries() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    "primary_key",
		Columns: *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{123456, 42}),
		},
	}
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Check that the row was inserted
	rows, err := suite.db.Query("SELECT * FROM " + getTestGhostTableName())
	suite.Require().NoError(err)
	defer rows.Close()

	var count, id, item_id int
	for rows.Next() {
		err = rows.Scan(&id, &item_id)
		suite.Require().NoError(err)
		count += 1
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Equal(1, count)
	suite.Require().Equal(123456, id)
	suite.Require().Equal(42, item_id)

	suite.Require().Equal(int64(1), migrationContext.TotalDMLEventsApplied)
	suite.Require().Equal(int64(0), migrationContext.RowsDeltaEstimate)
}

func (suite *ApplierTestSuite) TestValidateOrDropExistingTables() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ValidateOrDropExistingTables()
	suite.Require().NoError(err)
}

func (suite *ApplierTestSuite) TestValidateOrDropExistingTablesWithGhostTableExisting() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ValidateOrDropExistingTables()
	suite.Require().Error(err)
	suite.Require().EqualError(err, "table `_testing_gho` already exists. Panicking. Use --initially-drop-ghost-table to force dropping it, though I really prefer that you drop it or rename it away")
}

func (suite *ApplierTestSuite) TestValidateOrDropExistingTablesWithGhostTableExistingAndInitiallyDropGhostTableSet() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.InitiallyDropGhostTable = true

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ValidateOrDropExistingTables()
	suite.Require().NoError(err)

	// Check that the ghost table was dropped
	var tableName string
	err = suite.db.QueryRow(fmt.Sprintf("SHOW TABLES IN test LIKE '_%s_gho'", testMysqlTableName)).Scan(&tableName)
	suite.Require().Error(err)
	suite.Require().Equal(gosql.ErrNoRows, err)
}

func (suite *ApplierTestSuite) TestAcquireMigrationLockSucceedsWhenFree() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.AcquireMigrationLock(ctx))
	suite.Require().NotNil(applier.migrationLockConn)
	suite.Require().Equal(buildMigrationLockName(testMysqlDatabase, testMysqlTableName), applier.migrationLockName)
}

func (suite *ApplierTestSuite) TestAcquireMigrationLockFailsWhenHeld() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContextA := newTestMigrationContext()
	migrationContextA.ApplierConnectionConfig = connectionConfig
	migrationContextA.SetConnectionConfig("innodb")

	applierA := NewApplier(migrationContextA)
	defer applierA.Teardown()
	suite.Require().NoError(applierA.InitDBConnections())
	suite.Require().NoError(applierA.AcquireMigrationLock(ctx))

	connectionConfigB, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContextB := newTestMigrationContext()
	migrationContextB.ApplierConnectionConfig = connectionConfigB
	migrationContextB.SetConnectionConfig("innodb")

	applierB := NewApplier(migrationContextB)
	defer applierB.Teardown()
	suite.Require().NoError(applierB.InitDBConnections())

	err = applierB.AcquireMigrationLock(ctx)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "already migrating")
	suite.Require().Nil(applierB.migrationLockConn)
}

func TestBuildMigrationLockName(t *testing.T) {
	t.Run("short name is returned verbatim", func(t *testing.T) {
		name := buildMigrationLockName("mydb", "mytable")
		require.Equal(t, "gh-ost::mydb.mytable", name)
		require.LessOrEqual(t, len(name), 64)
	})

	t.Run("long name is hashed and within MySQL limit", func(t *testing.T) {
		longDB := strings.Repeat("d", 40)
		longTable := strings.Repeat("t", 40)
		name := buildMigrationLockName(longDB, longTable)
		require.LessOrEqual(t, len(name), 64)
		require.True(t, strings.HasPrefix(name, "gh-ost::"))
		// deterministic
		require.Equal(t, name, buildMigrationLockName(longDB, longTable))
		// distinct inputs produce distinct hashes
		require.NotEqual(t, name, buildMigrationLockName(longDB, longTable+"x"))
	})
}

func (suite *ApplierTestSuite) TestCreateGhostTable() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})

	migrationContext.InitiallyDropGhostTable = true

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateGhostTable()
	suite.Require().NoError(err)

	// Check that the ghost table was created
	var tableName string
	err = suite.db.QueryRow("SHOW TABLES IN test LIKE '_testing_gho'").Scan(&tableName)
	suite.Require().NoError(err)
	suite.Require().Equal("_testing_gho", tableName)

	// Check that the ghost table has the same columns as the original table
	var createDDL string
	err = suite.db.QueryRow(fmt.Sprintf("SHOW CREATE TABLE %s", getTestGhostTableName())).Scan(&tableName, &createDDL)
	suite.Require().NoError(err)
	suite.Require().Equal("CREATE TABLE `_testing_gho` (\n  `id` int DEFAULT NULL,\n  `item_id` int DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", createDDL)
}

func (suite *ApplierTestSuite) TestAnalyzeGhostTable() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, "CREATE TABLE test.testing (id INT, item_id INT);")
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := base.NewMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.DatabaseName = "test"
	migrationContext.SkipPortValidation = true
	migrationContext.OriginalTableName = "testing"
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.InitiallyDropGhostTable = true

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.CreateGhostTable())

	// Happy path: ANALYZE on the freshly-created ghost table succeeds.
	suite.Require().NoError(applier.AnalyzeGhostTable())

	// Fail-closed regression: if the ghost table is gone at cut-over time, MySQL reports the missing
	// table as a Msg_type=Error result row while the statement itself succeeds at the protocol
	// level. A naive statement-error check would fail open and swap in a broken table; the
	// row-inspection guard must refuse instead. ErrorContains pins the refusal to that guard rather
	// than to any incidental error.
	_, err = suite.db.ExecContext(ctx, "DROP TABLE test._testing_gho")
	suite.Require().NoError(err)
	suite.Require().ErrorContains(applier.AnalyzeGhostTable(), "did not report status OK")

	// Statement-error path: a failure at the protocol level (here, a closed connection) rather than
	// a result row is refused through the distinct statement-error branch. This closes the applier's
	// connections, so the deferred Teardown above becomes a harmless second close.
	applier.Teardown()
	suite.Require().ErrorContains(applier.AnalyzeGhostTable(), "failed; refusing cut-over")
}

// atomicCutOverTestHarness drives AtomicCutOverMagicLock and AtomicCutoverRename the way
// Migrator.atomicCutOver does, so that the lock handoff can be tested step by step.
type atomicCutOverTestHarness struct {
	suite           *ApplierTestSuite
	applier         *Applier
	rename          *atomicCutOverRename
	okToUnlockTable chan *AtomicCutOverRenameHandoff
	tableUnlocked   chan error
	tablesRenamed   chan error
	lockSessionId   int64
	renameSessionId int64
	metrics         *cutOverMetricsSpy
	conns           *AtomicCutOverConns
	// lockSessionExited is closed when AtomicCutOverMagicLock returns.
	lockSessionExited chan struct{}
}

// lockForCutOver creates the original and ghost tables and locks the original table, like
// the first step of an atomic cut-over. configure, if set, adjusts the migration context
// before the applier connects.
func (suite *ApplierTestSuite) lockForCutOver(lockTimeoutSeconds int64, configure func(*base.MigrationContext)) *atomicCutOverTestHarness {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, foobar INT)", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.CutOverLockTimeoutSeconds = lockTimeoutSeconds
	migrationContext.AllowSetupMetadataLockInstruments = true
	migrationContext.TableEngine = "InnoDB"
	metricsSpy := &cutOverMetricsSpy{}
	migrationContext.Metrics = metricsSpy
	if configure != nil {
		configure(migrationContext)
	}

	applier := NewApplier(migrationContext)
	suite.T().Cleanup(applier.Teardown)
	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.StateMetadataLockInstrument())
	suite.Require().True(migrationContext.IsOpenMetadataLockInstruments)
	applier.DetectProcessListSource()
	conns, err := applier.ReserveAtomicCutOverConns(ctx)
	suite.Require().NoError(err)
	suite.T().Cleanup(conns.Release)

	h := &atomicCutOverTestHarness{
		suite:             suite,
		applier:           applier,
		rename:            newAtomicCutOverRename(),
		okToUnlockTable:   make(chan *AtomicCutOverRenameHandoff, 4),
		tableUnlocked:     make(chan error, 2),
		tablesRenamed:     make(chan error, 2),
		metrics:           metricsSpy,
		conns:             conns,
		lockSessionExited: make(chan struct{}),
	}
	suite.cutOver = h

	lockSessionIdChan := make(chan int64, 2)
	tableLocked := make(chan error, 2)
	go func() {
		defer close(h.lockSessionExited)
		_ = applier.AtomicCutOverMagicLock(lockSessionIdChan, tableLocked, h.okToUnlockTable, h.tableUnlocked, h.rename, h.conns, h.conns.Refresh, nil)
	}()
	suite.Require().NoError(<-tableLocked)
	h.lockSessionId = <-lockSessionIdChan
	return h
}

// startRename issues the RENAME and returns once it is blocked.
func (h *atomicCutOverTestHarness) startRename() {
	renameSessionIdChan := make(chan int64, 2)
	go func() {
		_ = h.applier.AtomicCutoverRename(context.Background(), renameSessionIdChan, h.tablesRenamed, h.rename, h.conns.Rename)
	}()
	h.renameSessionId = <-renameSessionIdChan
	h.suite.Require().Eventually(func() bool {
		return h.applier.ExpectProcess(context.Background(), h.applier.db, h.renameSessionId, "metadata lock", "rename", time.Second) == nil
	}, 5*time.Second, 10*time.Millisecond, "RENAME never blocked")
}

// startAtomicCutOver locks the original table and issues the RENAME, then returns once the
// RENAME is blocked.
func (suite *ApplierTestSuite) startAtomicCutOver(lockTimeoutSeconds int64) *atomicCutOverTestHarness {
	h := suite.lockForCutOver(lockTimeoutSeconds, nil)
	h.startRename()
	return h
}

// startRenameBehindGhostReader is startRename with a session reading the ghost table, so
// that the RENAME cannot get past the ghost table to the original table until releaseGhost
// is called. Callers must defer releaseGhost: TearDownTest cannot drop the ghost table while
// it is being read.
func (suite *ApplierTestSuite) startRenameBehindGhostReader(h *atomicCutOverTestHarness) (releaseGhost func()) {
	ctx := context.Background()

	reader, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	readerTx, err := reader.BeginTx(ctx, nil)
	suite.Require().NoError(err)
	releaseGhost = func() {
		_ = readerTx.Rollback()
		_ = reader.Close()
	}
	// The open transaction keeps a shared metadata lock on the ghost table.
	_, err = readerTx.ExecContext(ctx, "SELECT * FROM "+getTestGhostTableName())
	suite.Require().NoError(err)

	h.startRename()
	return releaseGhost
}

// waitUnlocked waits for the lock session to release the tables. Every handoff in these tests
// releases them well within the timeout.
func (h *atomicCutOverTestHarness) waitUnlocked() error {
	const timeout = 5 * time.Second
	select {
	case err := <-h.tableUnlocked:
		return err
	case <-time.After(timeout):
		return fmt.Errorf("tables still locked after %s", timeout)
	}
}

func (h *atomicCutOverTestHarness) waitRenamed(timeout time.Duration) error {
	select {
	case err := <-h.tablesRenamed:
		return err
	case <-time.After(timeout):
		return fmt.Errorf("RENAME still running after %s", timeout)
	}
}

func (h *atomicCutOverTestHarness) waitRenameReturned() {
	select {
	case <-h.rename.Returned():
	case <-time.After(5 * time.Second):
		h.suite.FailNow("RENAME did not return")
	}
}

// requireHandoffOutcome checks the rename handoff metrics. Only call it once the tables are
// unlocked: the metrics are emitted just before.
func (suite *ApplierTestSuite) requireHandoffOutcome(h *atomicCutOverTestHarness, outcome metrics.RenameHandoffOutcome) {
	tags := []string{"outcome:" + string(outcome)}
	suite.Require().Equal([]string{"cut_over.rename_handoffs_total"}, h.metrics.countNames)
	suite.Require().Equal([][]string{tags}, h.metrics.countTags)
	suite.Require().Equal([]string{"cut_over.rename_handoff_duration_milliseconds"}, h.metrics.histogramNames)
	suite.Require().Equal([][]string{tags}, h.metrics.histogramTags)
}

// requireSessionGone checks that the server no longer has the given session.
func (suite *ApplierTestSuite) requireSessionGone(sessionId int64) {
	var count int
	suite.Require().NoError(suite.db.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE id = ?", sessionId).Scan(&count))
	suite.Require().Zero(count, "session %d still exists", sessionId)
}

// requireTablesNotSwapped checks that the original table still has its original schema.
func (suite *ApplierTestSuite) requireTablesNotSwapped() {
	var tableName, createTableSQL string
	suite.Require().NoError(suite.db.QueryRow("SHOW CREATE TABLE "+getTestTableName()).Scan(&tableName, &createTableSQL))
	suite.Require().NotContains(createTableSQL, "foobar")
	suite.Require().NoError(suite.db.QueryRow("SHOW CREATE TABLE "+getTestGhostTableName()).Scan(&tableName, &createTableSQL))
	suite.Require().Contains(createTableSQL, "foobar")
}

// requireTablesSwapped checks that the ghost table has replaced the original table.
func (suite *ApplierTestSuite) requireTablesSwapped() {
	var tableName, createTableSQL string
	suite.Require().NoError(suite.db.QueryRow("SHOW CREATE TABLE "+getTestTableName()).Scan(&tableName, &createTableSQL))
	suite.Require().Contains(createTableSQL, "foobar")
}

func (suite *ApplierTestSuite) TestAtomicCutOverHandsLockToRename() {
	h := suite.startAtomicCutOver(5)

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(5 * time.Second)}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffConfirmed)
	suite.Require().NoError(h.waitRenamed(5 * time.Second))
	suite.requireTablesSwapped()
}

// A handoff that arrives past its deadline must still look for the RENAME on the original
// table before killing it: once the magic table is dropped, the RENAME needs a moment to get
// there.
func (suite *ApplierTestSuite) TestAtomicCutOverChecksRenameBeforeKillingIt() {
	h := suite.startAtomicCutOver(5)

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffConfirmed)
	suite.Require().NoError(h.waitRenamed(5 * time.Second))
	suite.requireTablesSwapped()
}

// A KILL that gets no answer, e.g. from a server that stopped answering, must not keep the
// table locked: it is given up at the end of the grace period, the lock is released on the
// lock session's own connection, and the RENAME's connection is marked to be discarded, since
// the KILL may still arrive later. The lock session reports that the RENAME may still run.
func (suite *ApplierTestSuite) TestAtomicCutOverBoundsKillThatGetsNoAnswer() {
	defer func(old time.Duration) { killedRenameGracePeriod = old }(killedRenameGracePeriod)
	killedRenameGracePeriod = 300 * time.Millisecond
	defer func(old func(context.Context, *gosql.Conn, string) error) { execKill = old }(execKill)
	execKill = func(ctx context.Context, _ *gosql.Conn, _ string) error {
		<-ctx.Done()
		return ctx.Err()
	}

	h := suite.lockForCutOver(10, nil)
	releaseGhost := suite.startRenameBehindGhostReader(h)
	defer releaseGhost()

	start := time.Now()
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().ErrorIs(h.waitUnlocked(), ErrCutOverRenameNotStopped)
	suite.Require().GreaterOrEqual(time.Since(start), killedRenameGracePeriod)
	suite.Require().Less(time.Since(start), 2*time.Second)
	suite.requireHandoffOutcome(h, metrics.RenameHandoffKillTimedOut)
	suite.Require().True(h.rename.discard.Load())
	<-h.lockSessionExited

	// Not killed, the RENAME swaps the tables once the ghost table is released, although the
	// attempt was aborted and the original table was unlocked meanwhile: hence the error,
	// which stops the migration.
	releaseGhost()
	suite.Require().NoError(h.waitRenamed(5 * time.Second))
	suite.requireTablesSwapped()
}

// When a KILL may still arrive after the lock session is done, the RENAME's connection is
// closed rather than given back to the pool, so that a late KILL cannot interrupt unrelated
// work on a reused session.
func (suite *ApplierTestSuite) TestAtomicCutOverDiscardsRenameConnectionWhenKillMayStillArrive() {
	h := suite.startAtomicCutOver(1)

	var mysqlErr *drivermysql.MySQLError
	suite.Require().ErrorAs(h.waitRenamed(5*time.Second), &mysqlErr)
	h.waitRenameReturned()
	// As the lock session does after a KILL timed out.
	h.rename.discardSession()

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().Eventually(func() bool {
		var count int
		suite.Require().NoError(suite.db.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE id = ?", h.renameSessionId).Scan(&count))
		return count == 0
	}, 5*time.Second, 50*time.Millisecond, "the RENAME's connection was given back to the pool")
}

// An aborted cut-over attempt has failed as far as the migrator is concerned, so the RENAME
// must not run, even if it could take the original table: it is killed without checking.
func (suite *ApplierTestSuite) TestAtomicCutOverKillsRenameOnAbort() {
	h := suite.startAtomicCutOver(5)

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)
	suite.Require().Error(h.waitRenamed(time.Second))
	suite.requireTablesNotSwapped()
}

// The table is locked while the migrator waits for the RENAME to block, so it must notice
// within milliseconds rather than on a one-second retry, and give up at the deadline.
func (suite *ApplierTestSuite) TestWaitForRenameToBlockChecksOften() {
	ctx := context.Background()
	h := suite.lockForCutOver(5, nil)
	migrator := NewMigrator(h.applier.migrationContext, "0.0.0")
	migrator.applier = h.applier

	// A session that starts waiting on the locked table 200ms after the wait begins stands
	// in for a RENAME that takes a moment to get going.
	blocked, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer blocked.Close()
	var blockedSessionId int64
	suite.Require().NoError(blocked.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&blockedSessionId))
	blockedDone := make(chan error, 1)
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, err := blocked.ExecContext(ctx, "SELECT /* rename */ * FROM "+getTestTableName())
		blockedDone <- err
	}()

	start := time.Now()
	suite.Require().NoError(migrator.waitForRenameToBlock(h.conns.Checks, newAtomicCutOverRename(), blockedSessionId, time.Now().Add(5*time.Second)))
	suite.Require().GreaterOrEqual(time.Since(start), 200*time.Millisecond)
	suite.Require().Less(time.Since(start), 500*time.Millisecond)

	// A session that never blocks: the wait gives up at the deadline.
	idle, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer idle.Close()
	var idleSessionId int64
	suite.Require().NoError(idle.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&idleSessionId))
	start = time.Now()
	suite.Require().Error(migrator.waitForRenameToBlock(h.conns.Checks, newAtomicCutOverRename(), idleSessionId, time.Now().Add(200*time.Millisecond)))
	suite.Require().GreaterOrEqual(time.Since(start), 200*time.Millisecond)
	suite.Require().Less(time.Since(start), time.Second)

	// No RENAME was issued, so the lock is released right away.
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().NoError(<-blockedDone)
}

// Without performance_schema.threads, every check scans information_schema.processlist, which
// holds a lock that logins also need. Checks must then come at the pace of the scans, not
// every few milliseconds, even when the RENAME takes a while to get going.
func (suite *ApplierTestSuite) TestWaitForRenameToBlockPacesProcessListScans() {
	suite.requireProcessListChecksPaced(false)
}

// On MySQL 5.7, performance_schema.threads has no index, so each check reads through every
// connection. It is still preferred, as it takes no lock that logins need, but checks must come
// at the pace of the scans, as on information_schema.processlist.
func (suite *ApplierTestSuite) TestWaitForRenameToBlockPacesUnindexedThreadsLookups() {
	suite.requireProcessListChecksPaced(true)
}

// requireProcessListChecksPaced checks that waiting for a RENAME that takes a second to get
// going makes no more checks than scans allow, with checks on performance_schema.threads
// without an index if fromThreads, or on information_schema.processlist otherwise.
func (suite *ApplierTestSuite) requireProcessListChecksPaced(fromThreads bool) {
	ctx := context.Background()
	h := suite.lockForCutOver(5, nil)
	h.applier.processListFromThreads.Store(fromThreads)
	h.applier.processListIndexed.Store(false)
	migrator := NewMigrator(h.applier.migrationContext, "0.0.0")
	migrator.applier = h.applier

	// The checks, as counted by the server: both queries name processlist columns.
	scans := func() int64 {
		var count gosql.NullInt64
		suite.Require().NoError(suite.db.QueryRowContext(ctx, `SELECT SUM(count_star) FROM performance_schema.events_statements_summary_by_digest
			WHERE digest_text LIKE '%processlist%' AND digest_text NOT LIKE '%events_statements_summary_by_digest%'`).Scan(&count))
		return count.Int64
	}

	// A session that starts waiting on the locked table a second after the wait begins stands
	// in for a RENAME whose session id was published long before the RENAME itself was sent.
	blocked, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer blocked.Close()
	var blockedSessionId int64
	suite.Require().NoError(blocked.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&blockedSessionId))
	blockedDone := make(chan error, 1)
	go func() {
		time.Sleep(time.Second)
		_, err := blocked.ExecContext(ctx, "SELECT /* rename */ * FROM "+getTestTableName())
		blockedDone <- err
	}()

	scansBefore := scans()
	start := time.Now()
	waitErr := migrator.waitForRenameToBlock(h.conns.Checks, newAtomicCutOverRename(), blockedSessionId, time.Now().Add(5*time.Second))
	elapsed := time.Since(start)
	scansDuringWait := scans() - scansBefore

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().NoError(<-blockedDone)

	suite.Require().NoError(waitErr)
	suite.Require().GreaterOrEqual(elapsed, time.Second)
	suite.Require().Less(elapsed, time.Second+processListScanMaxPollInterval+500*time.Millisecond)
	// Checks every 10–50 ms would make about 20 scans in that second; at least 100 ms apart,
	// it takes at most about 10.
	suite.Require().GreaterOrEqual(scansDuringWait, int64(2))
	suite.Require().LessOrEqual(scansDuringWait, int64(13), "scans: %d in %s", scansDuringWait, elapsed)
}

// A scan pauses ten times its duration, within bounds, but leaves the next scan time to finish
// before the deadline.
func (suite *ApplierTestSuite) TestProcessListScanPause() {
	farFromDeadline := 5 * time.Second
	suite.Require().Equal(processListScanMinPollInterval, processListScanPause(0, farFromDeadline))
	suite.Require().Equal(processListScanMinPollInterval, processListScanPause(time.Millisecond, farFromDeadline))
	suite.Require().Equal(300*time.Millisecond, processListScanPause(30*time.Millisecond, farFromDeadline))
	suite.Require().Equal(processListScanMaxPollInterval, processListScanPause(200*time.Millisecond, farFromDeadline))

	// With --cut-over-lock-timeout-seconds=2 and scans of 600 ms, a first scan that misses ends
	// 1.4 s before the deadline. A 1 s pause would leave the next scan a 400 ms server-side limit.
	scan := 600 * time.Millisecond
	untilDeadline := 2*time.Second - scan
	pause := processListScanPause(scan, untilDeadline)
	suite.Require().Equal(200*time.Millisecond, pause)
	applier := NewApplier(newTestMigrationContext())
	_, cancel, serverLimitMillis := checkQueryLimits(context.Background(), applier.expectProcessTimeout(untilDeadline-pause))
	cancel()
	suite.Require().GreaterOrEqual(time.Duration(serverLimitMillis)*time.Millisecond, scan, "the next scan cannot finish")

	// Closer to the deadline than that, it scans again right away.
	suite.Require().Equal(time.Duration(0), processListScanPause(scan, 400*time.Millisecond))
}

// performance_schema.threads is used whenever this account can read it, whatever the state of
// the metadata lock instrument; information_schema.processlist only when it cannot.
func (suite *ApplierTestSuite) TestDetectProcessListSource() {
	ctx := context.Background()
	newApplier := func(user, password string) *Applier {
		connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
		suite.Require().NoError(err)
		if user != "" {
			connectionConfig.User = user
			connectionConfig.Password = password
		}
		migrationContext := newTestMigrationContext()
		migrationContext.ApplierConnectionConfig = connectionConfig
		migrationContext.SetConnectionConfig("innodb")
		applier := NewApplier(migrationContext)
		suite.T().Cleanup(applier.Teardown)
		suite.Require().NoError(applier.InitDBConnections())
		return applier
	}
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestTableName()))
	suite.Require().NoError(err)

	applier := newApplier("", "")
	applier.DetectProcessListSource()
	suite.Require().True(applier.processListFromThreads.Load())
	// MySQL 8.0 indexes performance_schema.threads by processlist_id; 5.7 does not.
	suite.Require().True(applier.processListIndexed.Load())

	// With the metadata lock instrument disabled, as with --skip-metadata-lock-check.
	_, err = suite.db.ExecContext(ctx, "UPDATE performance_schema.setup_instruments SET ENABLED = 'NO', TIMED = 'NO' WHERE NAME = 'wait/lock/metadata/sql/mdl'")
	suite.Require().NoError(err)
	defer func() {
		_, err := suite.db.ExecContext(ctx, "UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' WHERE NAME = 'wait/lock/metadata/sql/mdl'")
		suite.Require().NoError(err)
	}()
	suite.Require().NoError(applier.StateMetadataLockInstrument())
	suite.Require().False(applier.migrationContext.IsOpenMetadataLockInstruments)
	applier.DetectProcessListSource()
	suite.Require().True(applier.processListFromThreads.Load())
	suite.Require().True(applier.processListIndexed.Load())

	// An account that may read setup_instruments, but not threads.
	const user, password = "gh-ost-no-threads", "no-threads-password"
	for _, query := range []string{
		fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, password),
		fmt.Sprintf("GRANT ALL ON `%s`.* TO '%s'@'%%'", testMysqlDatabase, user),
		fmt.Sprintf("GRANT SELECT ON performance_schema.setup_instruments TO '%s'@'%%'", user),
	} {
		_, err := suite.db.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}
	defer func() {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("DROP USER '%s'@'%%'", user))
		suite.Require().NoError(err)
	}()
	restricted := newApplier(user, password)
	restricted.DetectProcessListSource()
	suite.Require().False(restricted.processListFromThreads.Load())
	suite.Require().False(restricted.processListLookupIndexed())
}

// An indexed performance_schema.threads lookup is cheap: it is cut short and retried. A check
// that reads through every connection, on information_schema.processlist or on threads
// without an index, gets the time left until the deadline, so that a slow scan is not
// restarted over and over.
func (suite *ApplierTestSuite) TestExpectProcessTimeout() {
	applier := NewApplier(newTestMigrationContext())
	for _, source := range []struct {
		fromThreads, indexed bool
		want                 time.Duration
	}{
		{fromThreads: true, indexed: true, want: renameMetadataLockQueryTimeout},
		{fromThreads: true, indexed: false, want: 3 * time.Second},
		{fromThreads: false, indexed: false, want: 3 * time.Second},
	} {
		applier.processListFromThreads.Store(source.fromThreads)
		applier.processListIndexed.Store(source.indexed)
		suite.Require().Equal(source.want, applier.expectProcessTimeout(3*time.Second), "%+v", source)
		suite.Require().Equal(renameMetadataLockQueryTimeout, applier.expectProcessTimeout(10*time.Millisecond), "%+v", source)
	}
}

// Without metadata lock checks, e.g. with --skip-metadata-lock-check or without the
// instrument, an aborted attempt must still kill the RENAME before releasing the lock:
// otherwise it can swap the tables after writes resume.
func (suite *ApplierTestSuite) TestAtomicCutOverKillsRenameOnAbortWithoutMetadataLockCheck() {
	h := suite.lockForCutOver(5, func(migrationContext *base.MigrationContext) {
		migrationContext.SkipMetadataLockCheck = true
	})
	h.applier.migrationContext.IsOpenMetadataLockInstruments = false
	h.startRename()

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)
	suite.Require().Error(h.waitRenamed(time.Second))
	suite.requireTablesNotSwapped()
}

// ExpectProcess finds the blocked RENAME both through performance_schema.threads and,
// when that cannot be read, through information_schema.processlist.
func (suite *ApplierTestSuite) TestExpectProcess() {
	ctx := context.Background()
	h := suite.startAtomicCutOver(5)
	suite.Require().True(h.applier.processListFromThreads.Load())

	for _, performanceSchema := range []bool{true, false} {
		h.applier.processListFromThreads.Store(performanceSchema)
		suite.Require().NoError(h.applier.ExpectProcess(ctx, h.applier.db, h.renameSessionId, "metadata lock", "rename", time.Second), "performance_schema: %v", performanceSchema)
		suite.Require().Error(h.applier.ExpectProcess(ctx, h.applier.db, h.renameSessionId, "metadata lock", "no such statement", time.Second), "performance_schema: %v", performanceSchema)
		suite.Require().Error(h.applier.ExpectProcess(ctx, h.applier.db, h.renameSessionId+1000, "metadata lock", "rename", time.Second), "performance_schema: %v", performanceSchema)
	}
	h.applier.processListFromThreads.Store(true)

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(5 * time.Second)}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().NoError(h.waitRenamed(5 * time.Second))
}

// The RENAME can hit its lock_wait_timeout while gh-ost is still busy, e.g. on an
// overloaded server. The lock must then be released right away rather than after polling
// performance_schema for a RENAME that no longer exists.
func (suite *ApplierTestSuite) TestAtomicCutOverReleasesLockRightAwayWhenRenameAlreadyFailed() {
	h := suite.startAtomicCutOver(1)

	var mysqlErr *drivermysql.MySQLError
	suite.Require().ErrorAs(h.waitRenamed(5*time.Second), &mysqlErr)
	suite.Require().Equal(uint16(1205), mysqlErr.Number) // ER_LOCK_WAIT_TIMEOUT
	h.waitRenameReturned()
	suite.Require().True(h.rename.endedOnServer())

	start := time.Now()
	// Far away, so that only the failed RENAME can explain a quick unlock.
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(time.Minute)}
	suite.Require().NoError(h.waitUnlocked())
	// The outcome shows which path was taken; the bound only rules out polling.
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameReturned)
	suite.Require().Less(time.Since(start), time.Second)

	suite.requireTablesNotSwapped()
}

// If the RENAME's client gives up, e.g. on --mysql-timeout, the RENAME keeps waiting for its
// locks on the server and still swaps the tables once it gets them: MySQL does not notice
// the client is gone meanwhile. Writes that reach the original table after the unlock
// would then be lost, so the RENAME must be killed before the lock is released.
func (suite *ApplierTestSuite) TestAtomicCutOverKillsRenameThatLostItsConnection() {
	h := suite.lockForCutOver(10, func(migrationContext *base.MigrationContext) {
		migrationContext.ApplierConnectionConfig.Timeout = 1 // read timeout, in seconds
	})
	releaseGhost := suite.startRenameBehindGhostReader(h)
	defer releaseGhost()

	// The client times out while the RENAME is still blocked on the server.
	h.waitRenameReturned()
	suite.Require().Error(h.rename.err)
	suite.Require().False(h.rename.endedOnServer())

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(time.Minute)}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)

	// Releasing the ghost table must not let the RENAME run after all.
	releaseGhost()
	suite.requireTablesNotSwapped()
}

// If the RENAME is blocked on something other than the original table, e.g. a session
// reading the ghost table, unlocking could let DML reach the original table ahead of the
// RENAME, and that DML would be lost (https://github.com/github/gh-ost/pull/1536). Once the
// deadline passes, the RENAME must be killed before the lock is released.
func (suite *ApplierTestSuite) TestAtomicCutOverKillsRenameNotWaitingOnOriginalTable() {
	ctx := context.Background()
	h := suite.lockForCutOver(10, nil)
	releaseGhost := suite.startRenameBehindGhostReader(h)
	defer releaseGhost()

	start := time.Now()
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(500 * time.Millisecond)}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().GreaterOrEqual(time.Since(start), 500*time.Millisecond)
	suite.Require().Less(time.Since(start), 3*time.Second)
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)
	suite.Require().Error(h.waitRenamed(time.Second))

	// Releasing the ghost table must not let the RENAME run after all.
	releaseGhost()
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id) VALUES (1)", getTestTableName()))
	suite.Require().NoError(err)
	suite.requireTablesNotSwapped()
}

// While the table is locked, the cut-over must not depend on the applier's small shared
// pool, which heartbeats and event application also use, nor open any connection: logins
// can be slow on an overloaded server. It runs on the connections reserved beforehand.
func (suite *ApplierTestSuite) TestAtomicCutOverNeedsNoOtherConnectionsWhileLocked() {
	ctx := context.Background()
	h := suite.startAtomicCutOver(10)

	// A connection of its own, so that reading the counter does not open one either.
	statusConn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer statusConn.Close()
	connections := func() int64 {
		var name string
		var value int64
		suite.Require().NoError(statusConn.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Connections'").Scan(&name, &value))
		return value
	}

	// Take every connection of the shared pool.
	var shared []*gosql.Conn
	defer func() {
		for _, conn := range shared {
			conn.Close()
		}
	}()
	for range 3 {
		conn, err := h.applier.db.Conn(ctx)
		suite.Require().NoError(err)
		shared = append(shared, conn)
	}
	connectionsBefore := connections()

	migrator := NewMigrator(h.applier.migrationContext, "0.0.0")
	migrator.applier = h.applier
	suite.Require().NoError(migrator.waitForRenameToBlock(h.conns.Checks, h.rename, h.renameSessionId, time.Now().Add(5*time.Second)))
	suite.Require().NoError(h.applier.ExpectUsedLock(ctx, h.conns.Checks, h.lockSessionId, time.Second))
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(5 * time.Second)}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffConfirmed)
	suite.Require().NoError(h.waitRenamed(5 * time.Second))

	suite.Require().Equal(connectionsBefore, connections(), "connections were opened while the table was locked")
	suite.requireTablesSwapped()
}

// A check is only repeated when it can still succeed on the same connection.
func (suite *ApplierTestSuite) TestIsRetryableCheckError() {
	for _, err := range []error{
		notFoundError{"process 1"},
		fmt.Errorf("wrapped: %w", notFoundError{"process 1"}),
		&drivermysql.MySQLError{Number: 3024, Message: "Query execution was interrupted, maximum statement execution time exceeded"},
	} {
		suite.Require().True(isRetryableCheckError(err), "%v", err)
	}
	for _, err := range []error{
		// Lacking privileges, repeating the check cannot help.
		&drivermysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'gh-ost'@'%' for table 'metadata_locks'"},
		fmt.Errorf("wrapped: %w", &drivermysql.MySQLError{Number: 1227, Message: "Access denied; you need (at least one of) the PROCESS privilege(s) for this operation"}),
		context.DeadlineExceeded,
		context.Canceled,
		driver.ErrBadConn,
		gosql.ErrConnDone,
		drivermysql.ErrInvalidConn,
		io.EOF,
	} {
		suite.Require().False(isRetryableCheckError(err), "%v", err)
	}
}

// newApplierAs returns an applier, ready to cut over, that connects as the given user.
func (suite *ApplierTestSuite) newApplierAs(user, password string) *Applier {
	connectionConfig, err := getTestConnectionConfig(context.Background(), suite.mysqlContainer)
	suite.Require().NoError(err)
	connectionConfig.User = user
	connectionConfig.Password = password
	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	applier := NewApplier(migrationContext)
	suite.T().Cleanup(applier.Teardown)
	suite.Require().NoError(applier.InitDBConnections())
	return applier
}

// The metadata lock check at cut-over joins performance_schema.metadata_locks with
// performance_schema.threads. An account that may read setup_instruments, so that the
// instrument shows as enabled, but not both of those tables, must be caught before the row
// copy.
func (suite *ApplierTestSuite) TestCheckMetadataLockAccess() {
	_, err := suite.db.Exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestTableName()))
	suite.Require().NoError(err)
	suite.Require().NoError(suite.newApplierAs(testMysqlUser, testMysqlPass).CheckMetadataLockAccess())

	for user, grants := range map[string][]string{
		"ghost-no-threads": {"SELECT ON performance_schema.setup_instruments", "SELECT ON performance_schema.metadata_locks"},
		"ghost-no-mdl":     {"SELECT ON performance_schema.setup_instruments", "SELECT ON performance_schema.threads"},
	} {
		createTestUser(suite.T(), suite.db, user, "pw", grants...)
		applier := suite.newApplierAs(user, "pw")
		suite.Require().NoError(applier.StateMetadataLockInstrument(), user)
		suite.Require().True(applier.migrationContext.IsOpenMetadataLockInstruments, user)

		err := applier.CheckMetadataLockAccess()
		suite.Require().Error(err, user)
		suite.Require().True(isAccessDeniedError(err), "%s: %v", user, err)
	}
}

// If the metadata lock check is refused for lack of privileges during a cut-over, e.g.
// because a grant was revoked after startup, repeating it cannot help: the handoff kills the
// RENAME right away instead of at its deadline.
func (suite *ApplierTestSuite) TestAtomicCutOverGivesUpAtOnceWhenMetadataLocksCannotBeRead() {
	const user, password = "ghost-no-mdl", "pw"
	createTestUser(suite.T(), suite.db, user, password,
		"SELECT ON performance_schema.setup_instruments", "SELECT ON performance_schema.threads")
	h := suite.lockForCutOver(10, func(migrationContext *base.MigrationContext) {
		migrationContext.ApplierConnectionConfig.User = user
		migrationContext.ApplierConnectionConfig.Password = password
	})
	h.startRename()

	start := time.Now()
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(5 * time.Second)}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().Less(time.Since(start), time.Second)
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)
	suite.requireTablesNotSwapped()
}

// When a check reaches its client-side deadline, the driver closes the reserved check
// connection, and no later check on it can succeed. Both the wait for the RENAME and the
// handoff must then abort right away, killing the RENAME, rather than wait out the deadline
// with the table locked.
func (suite *ApplierTestSuite) TestAtomicCutOverAbortsPromptlyWhenChecksConnectionIsLost() {
	ctx := context.Background()
	h := suite.startAtomicCutOver(10)

	// A check that hits its client-side deadline mid-query.
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	var sleep int
	suite.Require().ErrorIs(h.conns.Checks.QueryRowContext(shortCtx, "SELECT SLEEP(1)").Scan(&sleep), context.DeadlineExceeded)

	migrator := NewMigrator(h.applier.migrationContext, "0.0.0")
	migrator.applier = h.applier
	start := time.Now()
	suite.Require().Error(migrator.waitForRenameToBlock(h.conns.Checks, h.rename, h.renameSessionId, time.Now().Add(3*time.Second)))
	suite.Require().Less(time.Since(start), time.Second)

	start = time.Now()
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(3 * time.Second)}
	suite.Require().NoError(h.waitUnlocked())
	suite.Require().Less(time.Since(start), time.Second)
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)
	suite.requireTablesNotSwapped()
}

// Once the RENAME has returned, its connection, and with it the session id the lock session
// may still KILL, must not be handed to other work until the lock session is done.
func (suite *ApplierTestSuite) TestAtomicCutOverKeepsRenameSessionUntilLockSessionIsDone() {
	h := suite.startAtomicCutOver(1)

	var mysqlErr *drivermysql.MySQLError
	suite.Require().ErrorAs(h.waitRenamed(5*time.Second), &mysqlErr)
	h.waitRenameReturned()

	// Giving the RENAME's connection back waits for the RENAME to let go of it.
	released := make(chan struct{})
	go func() {
		_ = h.conns.Rename.Close()
		close(released)
	}()
	select {
	case <-released:
		suite.FailNow("the RENAME let go of its connection before the lock session was done")
	case <-time.After(300 * time.Millisecond):
	}

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameReturned)
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		suite.FailNow("the RENAME did not let go of its connection")
	}
}

// Reserved connections are alive and distinct; dead ones left in the pool are replaced
// before the table is locked.
func (suite *ApplierTestSuite) TestReserveAtomicCutOverConns() {
	ctx := context.Background()
	h := suite.lockForCutOver(5, nil)
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())

	sessionIds := func(conns *AtomicCutOverConns) []int64 {
		var ids []int64
		for _, conn := range []*gosql.Conn{conns.Lock, conns.Rename, conns.Checks, conns.Apply} {
			var id int64
			suite.Require().NoError(conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
			ids = append(ids, id)
		}
		return ids
	}
	h.conns.Release()

	first, err := h.applier.ReserveAtomicCutOverConns(ctx)
	suite.Require().NoError(err)
	firstIds := sessionIds(first)
	suite.Require().Len(slices.Compact(slices.Sorted(slices.Values(firstIds))), 4)
	first.Release()

	// The server drops the idle connections.
	for _, id := range firstIds {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("KILL %d", id))
		suite.Require().NoError(err)
	}
	second, err := h.applier.ReserveAtomicCutOverConns(ctx)
	suite.Require().NoError(err)
	defer second.Release()
	for _, id := range sessionIds(second) {
		suite.Require().NotContains(firstIds, id)
	}
}

// newCutOverTestApplier creates the original and ghost tables and an applier for them, ready
// to cut over, without locking anything.
func (suite *ApplierTestSuite) newCutOverTestApplier() *Applier {
	ctx := context.Background()
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY)", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, foobar INT)", getTestGhostTableName()))
	suite.Require().NoError(err)
	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)
	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.TableEngine = "InnoDB"
	applier := NewApplier(migrationContext)
	suite.T().Cleanup(applier.Teardown)
	suite.Require().NoError(applier.InitDBConnections())
	return applier
}

// withServerWaitTimeout makes new sessions inherit the given idle timeout until the returned
// function restores the previous one.
func (suite *ApplierTestSuite) withServerWaitTimeout(seconds int64) (restore func()) {
	ctx := context.Background()
	var previous int64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT @@GLOBAL.wait_timeout").Scan(&previous))
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL wait_timeout = %d", seconds))
	suite.Require().NoError(err)
	return func() {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL wait_timeout = %d", previous))
		suite.Require().NoError(err)
	}
}

// Every reserved session, the lock session included, is kept alive from the moment it is
// reserved: it waits, idle, while the others are reserved and until it is used.
func (suite *ApplierTestSuite) TestReserveAtomicCutOverConnsProtectsEverySession() {
	ctx := context.Background()
	applier := suite.newCutOverTestApplier()
	defer suite.withServerWaitTimeout(1)()

	conns, err := applier.ReserveAtomicCutOverConns(ctx)
	suite.Require().NoError(err)
	defer conns.Release()
	for name, conn := range map[string]*gosql.Conn{"lock": conns.Lock, "rename": conns.Rename, "checks": conns.Checks, "apply": conns.Apply} {
		var waitTimeout int64
		suite.Require().NoError(conn.QueryRowContext(ctx, "SELECT @@SESSION.wait_timeout").Scan(&waitTimeout), name)
		suite.Require().Equal(applier.reservedSessionIdleTimeoutSeconds(), waitTimeout, name)
	}
}

func (suite *ApplierTestSuite) TestAtomicCutOverChecksReservedSessionsBeforeLocking() {
	suite.testAtomicCutOverRejectsLostSession(false)
}

func (suite *ApplierTestSuite) TestAtomicCutOverRejectsExpiredApplySessionBeforeLocking() {
	suite.testAtomicCutOverRejectsLostSession(true)
}

// A session lost during lock preparation must fail the attempt before writes are blocked.
func (suite *ApplierTestSuite) testAtomicCutOverRejectsLostSession(expireApply bool) {
	ctx := context.Background()
	applier := suite.newCutOverTestApplier()
	conns, err := applier.ReserveAtomicCutOverConns(ctx)
	suite.Require().NoError(err)
	defer conns.Release()

	conn := conns.Checks
	if expireApply {
		conn = conns.Apply
	}
	var sessionID int64
	suite.Require().NoError(conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&sessionID))
	if expireApply {
		_, err = conn.ExecContext(ctx, "SET SESSION wait_timeout = 1")
		suite.Require().NoError(err)
		suite.Require().Eventually(func() bool {
			var sessions int
			err := suite.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.threads WHERE PROCESSLIST_ID = ?", sessionID).Scan(&sessions)
			return err == nil && sessions == 0
		}, 5*time.Second, 50*time.Millisecond, "the server did not expire the idle apply session")
	} else {
		_, err = suite.db.ExecContext(ctx, fmt.Sprintf("KILL %d", sessionID))
		suite.Require().NoError(err)
	}

	okToUnlockTable := make(chan *AtomicCutOverRenameHandoff, 4)
	tableLocked := make(chan error, 2)
	tableUnlocked := make(chan error, 2)
	lockSessionExited := make(chan struct{})
	go func() {
		defer close(lockSessionExited)
		_ = applier.AtomicCutOverMagicLock(make(chan int64, 2), tableLocked, okToUnlockTable, tableUnlocked, newAtomicCutOverRename(), conns, conns.Refresh, nil)
	}()
	lockErr := <-tableLocked
	okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	<-lockSessionExited
	suite.Require().ErrorContains(lockErr, "reserved cut-over connection was lost")

	// The table was never locked.
	writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err = suite.db.ExecContext(writeCtx, fmt.Sprintf("INSERT INTO %s (id) VALUES (1)", getTestTableName()))
	suite.Require().NoError(err)
}

// The apply-worker handoff can outlast the idle lifetime of the reserved KILL
// session. Drop that session during preparation to make the failure deterministic.
func (suite *ApplierTestSuite) TestAtomicCutOverRejectsLostKillSessionBeforeLocking() {
	ctx := context.Background()
	applier := suite.newCutOverTestApplier()
	conns, err := applier.ReserveAtomicCutOverConns(ctx)
	suite.Require().NoError(err)
	defer conns.Release()

	// The dedicated KILL pool has one slot. Seed it so we know which session
	// the lock goroutine reserves before calling prepareLock.
	killConn, err := applier.killDB.Conn(ctx)
	suite.Require().NoError(err)
	var killID int64
	suite.Require().NoError(killConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&killID))
	suite.Require().NoError(killConn.Close())
	prepareLock := func(ctx context.Context) error {
		if _, err := suite.db.ExecContext(ctx, fmt.Sprintf("KILL %d", killID)); err != nil {
			return err
		}
		return conns.Refresh(ctx)
	}

	tableLocked := make(chan error, 2)
	okToUnlockTable := make(chan *AtomicCutOverRenameHandoff, 4)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = applier.AtomicCutOverMagicLock(make(chan int64, 2), tableLocked, okToUnlockTable,
			make(chan error, 2), newAtomicCutOverRename(), conns, prepareLock, nil)
	}()
	lockErr := <-tableLocked
	okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	<-exited
	suite.Require().ErrorContains(lockErr, "reserved cut-over KILL connection was lost before locking the table")
}

// keepIdleSessionAlive raises a session's idle timeout when it is shorter than needed, and
// restores it; it leaves a longer one alone.
func (suite *ApplierTestSuite) TestKeepIdleSessionAlive() {
	ctx := context.Background()
	conn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer conn.Close()
	waitTimeout := func() int64 {
		var seconds int64
		suite.Require().NoError(conn.QueryRowContext(ctx, "SELECT @@SESSION.wait_timeout").Scan(&seconds))
		return seconds
	}

	_, err = conn.ExecContext(ctx, "SET SESSION wait_timeout = 1")
	suite.Require().NoError(err)
	restore, err := keepIdleSessionAlive(ctx, conn, 10)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(10), waitTimeout())
	restore(ctx)
	suite.Require().Equal(int64(1), waitTimeout())

	_, err = conn.ExecContext(ctx, "SET SESSION wait_timeout = 100")
	suite.Require().NoError(err)
	restore, err = keepIdleSessionAlive(ctx, conn, 10)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(100), waitTimeout())
	restore(ctx)
	suite.Require().Equal(int64(100), waitTimeout())
}

// The reserved RENAME, check and kill sessions wait, idle, from before the table is locked
// until they are used. A server with a short idle timeout must not close them meanwhile:
// otherwise the RENAME and checks fail with source writes already blocked, and an aborted
// attempt cannot kill the RENAME.
func (suite *ApplierTestSuite) TestAtomicCutOverReservedSessionsSurviveShortServerIdleTimeout() {
	ctx := context.Background()
	var globalWaitTimeout int64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT @@GLOBAL.wait_timeout").Scan(&globalWaitTimeout))
	_, err := suite.db.ExecContext(ctx, "SET GLOBAL wait_timeout = 1")
	suite.Require().NoError(err)
	defer func() {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL wait_timeout = %d", globalWaitTimeout))
		suite.Require().NoError(err)
	}()

	h := suite.lockForCutOver(10, nil)
	// Longer than the server's idle timeout, as LOCK TABLES and the binlog drain can be.
	time.Sleep(2 * time.Second)

	h.startRename()
	suite.Require().NoError(h.applier.ExpectProcess(ctx, h.conns.Checks, h.renameSessionId, "metadata lock", "rename", time.Second))
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Abort: true}
	suite.Require().NoError(h.waitUnlocked())
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)
	suite.requireTablesNotSwapped()
}

// An aborted migration must neither keep the lock until the deadline nor release it to
// queued DML: the RENAME is killed right away.
func (suite *ApplierTestSuite) TestAtomicCutOverKillsRenameWhenMigrationIsAborted() {
	h := suite.lockForCutOver(10, nil)
	releaseGhost := suite.startRenameBehindGhostReader(h)
	defer releaseGhost()

	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{Deadline: time.Now().Add(time.Minute)}
	// Let the lock session start looking for the RENAME, then abort.
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	h.applier.migrationContext.CancelContext()

	suite.Require().NoError(h.waitUnlocked())
	suite.Require().Less(time.Since(start), 2*time.Second)
	suite.requireHandoffOutcome(h, metrics.RenameHandoffRenameKilled)
	suite.requireSessionGone(h.renameSessionId)

	releaseGhost()
	suite.requireTablesNotSwapped()
}

// If the RENAME session cannot be killed, the lock is released anyway after the grace
// period rather than held indefinitely, and the outcome and the error say so.
func (suite *ApplierTestSuite) TestAtomicCutOverReleasesLockWhenRenameSessionCannotBeKilled() {
	ctx := context.Background()
	defer func(old time.Duration) { killedRenameGracePeriod = old }(killedRenameGracePeriod)
	killedRenameGracePeriod = 300 * time.Millisecond

	// The applier runs as a user that may not KILL root's sessions, and a root session
	// stands in for the RENAME.
	const user, password = "gh-ost-restricted", "restricted-password"
	for _, query := range []string{
		fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, password),
		fmt.Sprintf("GRANT ALL ON `%s`.* TO '%s'@'%%'", testMysqlDatabase, user),
		fmt.Sprintf("GRANT SELECT ON performance_schema.* TO '%s'@'%%'", user),
	} {
		_, err := suite.db.ExecContext(ctx, query)
		suite.Require().NoError(err)
	}
	defer func() {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("DROP USER '%s'@'%%'", user))
		suite.Require().NoError(err)
	}()
	rootConn, err := suite.db.Conn(ctx)
	suite.Require().NoError(err)
	defer rootConn.Close()
	var rootSessionId int64
	suite.Require().NoError(rootConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&rootSessionId))

	h := suite.lockForCutOver(10, func(migrationContext *base.MigrationContext) {
		migrationContext.ApplierConnectionConfig.User = user
		migrationContext.ApplierConnectionConfig.Password = password
	})
	h.rename.sessionId.Store(rootSessionId)

	start := time.Now()
	h.okToUnlockTable <- &AtomicCutOverRenameHandoff{}
	suite.Require().ErrorIs(h.waitUnlocked(), ErrCutOverRenameNotStopped)
	suite.Require().GreaterOrEqual(time.Since(start), killedRenameGracePeriod)
	suite.requireHandoffOutcome(h, metrics.RenameHandoffKillTimedOut)

	// The session the applier could not kill is still there.
	suite.Require().NoError(rootConn.PingContext(ctx))
}

func (suite *ApplierTestSuite) TestPanicOnWarningsInApplyIterationInsertQuerySucceedsWithUniqueKeyWarningInsertedByDMLEvent() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT, UNIQUE KEY (item_id));", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT, UNIQUE KEY (item_id));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "item_id",
		NameInGhostTable: "item_id",
		Columns:          *sql.NewColumnList([]string{"item_id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (123456, 42);", getTestTableName()))
	suite.Require().NoError(err)

	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{123456, 42}),
		},
	}
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	err = applier.CreateChangelogTable()
	suite.Require().NoError(err)
	err = applier.ReadMigrationRangeValues()
	suite.Require().NoError(err)

	migrationContext.SetNextIterationRangeMinValues()
	hasFurtherRange, err := applier.CalculateNextIterationRangeEndValues()

	suite.Require().NoError(err)
	suite.Require().True(hasFurtherRange)

	_, rowsAffected, _, err := applier.ApplyIterationInsertQuery()
	suite.Require().NoError(err)
	suite.Require().Equal(int64(0), rowsAffected)

	// Ensure Duplicate entry '42' for key '_testing_gho.item_id' is ignored correctly
	suite.Require().Empty(applier.migrationContext.MigrationLastInsertSQLWarnings)

	// Check that the row was inserted
	rows, err := suite.db.Query("SELECT * FROM " + getTestGhostTableName())
	suite.Require().NoError(err)
	defer rows.Close()

	var count, id, item_id int
	for rows.Next() {
		err = rows.Scan(&id, &item_id)
		suite.Require().NoError(err)
		count += 1
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Equal(1, count)
	suite.Require().Equal(123456, id)
	suite.Require().Equal(42, item_id)

	suite.Require().
		Equal(int64(1), migrationContext.TotalDMLEventsApplied)
	suite.Require().
		Equal(int64(0), migrationContext.RowsDeltaEstimate)
}

func (suite *ApplierTestSuite) TestPanicOnWarningsInApplyIterationInsertQueryFailsWithTruncationWarning() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id int not null, name varchar(20), primary key(id))", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, name varchar(20), primary key(id));", getTestGhostTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, name) VALUES (1, 'this string is long')", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.AlterStatementOptions = "modify column name varchar(10)"
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "name"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "name"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "name"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}
	applier := NewApplier(migrationContext)

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateChangelogTable()
	suite.Require().NoError(err)

	err = applier.ReadMigrationRangeValues()
	suite.Require().NoError(err)

	err = applier.AlterGhost()
	suite.Require().NoError(err)

	migrationContext.SetNextIterationRangeMinValues()
	hasFurtherRange, err := applier.CalculateNextIterationRangeEndValues()
	suite.Require().NoError(err)
	suite.Require().True(hasFurtherRange)

	_, rowsAffected, _, err := applier.ApplyIterationInsertQuery()
	suite.Equal(int64(1), rowsAffected)
	suite.Require().NoError(err)

	// Verify the warning was recorded and will cause the migrator to panic
	suite.Require().NotEmpty(applier.migrationContext.MigrationLastInsertSQLWarnings)
	suite.Require().Contains(applier.migrationContext.MigrationLastInsertSQLWarnings[0], "Warning: Data truncated for column 'name' at row 1")
}

func (suite *ApplierTestSuite) TestWriteCheckpoint() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id int not null, id2 char(4) CHARACTER SET utf8mb4, primary key(id, id2))", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, id2 char(4) CHARACTER SET utf8mb4, name varchar(20), primary key(id, id2));", getTestGhostTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, id2) VALUES (?,?), (?,?), (?,?)", getTestTableName()), 411, "君子懷德", 411, "小人懷土", 212, "君子不器")
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.InspectorConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.AlterStatementOptions = "add column name varchar(20)"
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.Checkpoint = true
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id", "id2"}),
	}

	inspector := NewInspector(migrationContext)
	suite.Require().NoError(inspector.InitDBConnections())

	err = inspector.applyColumnTypes(testMysqlDatabase, testMysqlTableName, &migrationContext.UniqueKey.Columns)
	suite.Require().NoError(err)

	applier := NewApplier(migrationContext)

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateChangelogTable()
	suite.Require().NoError(err)

	err = applier.CreateCheckpointTable()
	suite.Require().NoError(err)

	err = applier.prepareQueries()
	suite.Require().NoError(err)

	err = applier.ReadMigrationRangeValues()
	suite.Require().NoError(err)

	// checkpoint table is empty
	_, err = applier.ReadLastCheckpoint()
	suite.Require().ErrorIs(err, ErrNoCheckpointFound)

	// write a checkpoint and read it back
	coords := mysql.NewFileBinlogCoordinates("mysql-bin.000003", int64(219202907))

	chk := &Checkpoint{
		LastTrxCoords:     coords,
		IterationRangeMin: applier.migrationContext.MigrationRangeMinValues,
		IterationRangeMax: applier.migrationContext.MigrationRangeMaxValues,
		Iteration:         2,
		RowsCopied:        100000,
		DMLApplied:        200000,
		IsCutover:         true,
	}
	id, err := applier.WriteCheckpoint(ctx, chk)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(1), id)

	// A canceled write must leave the last durable checkpoint untouched.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = applier.WriteCheckpoint(canceledCtx, chk)
	suite.Require().ErrorIs(err, context.Canceled)

	gotChk, err := applier.ReadLastCheckpoint()
	suite.Require().NoError(err)

	suite.Require().Equal(id, gotChk.Id)
	suite.Require().Equal(chk.Iteration, gotChk.Iteration)
	suite.Require().Equal(chk.LastTrxCoords.String(), gotChk.LastTrxCoords.String())
	suite.Require().Equal(chk.IterationRangeMin.String(), gotChk.IterationRangeMin.String())
	suite.Require().Equal(chk.IterationRangeMax.String(), gotChk.IterationRangeMax.String())
	suite.Require().Equal(chk.RowsCopied, gotChk.RowsCopied)
	suite.Require().Equal(chk.DMLApplied, gotChk.DMLApplied)
	suite.Require().Equal(chk.IsCutover, gotChk.IsCutover)
}

func (suite *ApplierTestSuite) TestPanicOnWarningsWithDuplicateKeyOnNonMigrationIndex() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns, where id is the primary key
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus a new unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table (simulating bulk copy phase)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'user1@example.com'), (2, 'user2@example.com'), (3, 'user3@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: try to insert a row with duplicate email
	// This should fail with a warning because the ghost table has a unique index on email
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{4, "user2@example.com"}), // duplicate email
		},
	}

	// This should return an error when PanicOnWarnings is enabled
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify that the ghost table still has only the original 3 rows with correct data (no data loss)
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// All 3 original rows should still be present with correct data
	suite.Require().Len(results, 3)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("user1@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("user2@example.com", results[1].email)
	suite.Require().Equal(3, results[2].id)
	suite.Require().Equal("user3@example.com", results[2].email)
}

func (suite *ApplierTestSuite) TestPanicOnWarningsWithDuplicateCompositeUniqueKey() {
	ctx := context.Background()

	var err error

	// Create table with id, email, and username columns
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), username VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus a composite unique index on (email, username)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), username VARCHAR(100), UNIQUE KEY email_username_unique (email, username));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email", "username"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email", "username"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email", "username"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table (simulating bulk copy phase)
	// alice@example.com + bob is ok due to composite unique index
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email, username) VALUES (1, 'alice@example.com', 'alice'), (2, 'alice@example.com', 'bob'), (3, 'charlie@example.com', 'charlie');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: try to insert a row with duplicate composite key (email + username)
	// This should fail with a warning because the ghost table has a composite unique index
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{4, "alice@example.com", "alice"}), // duplicate (email, username)
		},
	}

	// This should return an error when PanicOnWarnings is enabled
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify that the ghost table still has only the original 3 rows with correct data (no data loss)
	rows, err := suite.db.Query("SELECT id, email, username FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id       int
		email    string
		username string
	}
	for rows.Next() {
		var id int
		var email string
		var username string
		err = rows.Scan(&id, &email, &username)
		suite.Require().NoError(err)
		results = append(results, struct {
			id       int
			email    string
			username string
		}{id, email, username})
	}
	suite.Require().NoError(rows.Err())

	// All 3 original rows should still be present with correct data
	suite.Require().Len(results, 3)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal("alice", results[0].username)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("alice@example.com", results[1].email)
	suite.Require().Equal("bob", results[1].username)
	suite.Require().Equal(3, results[2].id)
	suite.Require().Equal("charlie@example.com", results[2].email)
	suite.Require().Equal("charlie", results[2].username)
}

// TestUpdateModifyingUniqueKeyWithDuplicateOnOtherIndex tests the scenario where:
// 1. An UPDATE modifies the unique key (converted to DELETE+INSERT)
// 2. The INSERT would create a duplicate on a NON-migration unique index
// 3. Without warning detection: DELETE succeeds, INSERT IGNORE skips = DATA LOSS
// 4. With PanicOnWarnings: Warning detected, transaction rolled back, no data loss
// This test verifies that PanicOnWarnings correctly prevents the data loss scenario.
func (suite *ApplierTestSuite) TestUpdateModifyingUniqueKeyWithDuplicateOnOtherIndex() {
	ctx := context.Background()

	var err error

	// Create table with id (PRIMARY) and email (NO unique constraint yet)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with id (PRIMARY) AND email unique index (being added)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Setup: Insert initial rows into ghost table
	// Row 1: id=1, email='bob@example.com'
	// Row 2: id=2, email='charlie@example.com'
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'bob@example.com'), (2, 'charlie@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: UPDATE that changes BOTH PRIMARY KEY and email
	// From: id=2, email='charlie@example.com'
	// To:   id=3, email='bob@example.com'  (duplicate email with id=1)
	// This will be converted to DELETE (id=2) + INSERT (id=3, 'bob@example.com')
	// With INSERT IGNORE, the INSERT will skip because email='bob@example.com' already exists in id=1
	// Result: id=2 deleted, id=3 never inserted = DATA LOSS
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:      testMysqlDatabase,
			TableName:         testMysqlTableName,
			DML:               binlog.UpdateDML,
			NewColumnValues:   sql.ToColumnValues([]interface{}{3, "bob@example.com"}),     // new: id=3, email='bob@example.com'
			WhereColumnValues: sql.ToColumnValues([]interface{}{2, "charlie@example.com"}), // old: id=2, email='charlie@example.com'
		},
	}

	// First verify this would be converted to DELETE+INSERT
	buildResults := applier.buildDMLEventQuery(dmlEvents[0])
	suite.Require().Len(buildResults, 2, "UPDATE modifying unique key should be converted to DELETE+INSERT")

	// Apply the event - this should FAIL because INSERT will have duplicate email warning
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err, "Should fail when DELETE+INSERT causes duplicate on non-migration unique key")
	suite.Require().Contains(err.Error(), "Duplicate entry", "Error should mention duplicate entry")

	// Verify that BOTH rows still exist (transaction rolled back)
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var count int
	var ids []int
	var emails []string
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		ids = append(ids, id)
		emails = append(emails, email)
		count++
	}
	suite.Require().NoError(rows.Err())

	// Transaction should have rolled back, so original 2 rows should still be there
	suite.Require().Equal(2, count, "Should still have 2 rows after failed transaction")
	suite.Require().Equal([]int{1, 2}, ids, "Should have original ids")
	suite.Require().Equal([]string{"bob@example.com", "charlie@example.com"}, emails)
}

// TestNormalUpdateWithPanicOnWarnings tests that normal UPDATEs (not modifying unique key) work correctly
func (suite *ApplierTestSuite) TestNormalUpdateWithPanicOnWarnings() {
	ctx := context.Background()

	var err error

	// Create table with id (PRIMARY) and email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Setup: Insert initial rows into ghost table
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: Normal UPDATE that only changes email (not PRIMARY KEY)
	// This should use UPDATE query, not DELETE+INSERT
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:      testMysqlDatabase,
			TableName:         testMysqlTableName,
			DML:               binlog.UpdateDML,
			NewColumnValues:   sql.ToColumnValues([]interface{}{2, "robert@example.com"}), // update email only
			WhereColumnValues: sql.ToColumnValues([]interface{}{2, "bob@example.com"}),
		},
	}

	// Verify this generates a single UPDATE query (not DELETE+INSERT)
	buildResults := applier.buildDMLEventQuery(dmlEvents[0])
	suite.Require().Len(buildResults, 1, "Normal UPDATE should generate single UPDATE query")

	// Apply the event - should succeed
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Verify the update was applied correctly
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " WHERE id = 2")
	suite.Require().NoError(err)
	defer rows.Close()

	var id int
	var email string
	suite.Require().True(rows.Next(), "Should find updated row")
	err = rows.Scan(&id, &email)
	suite.Require().NoError(err)
	suite.Require().Equal(2, id)
	suite.Require().Equal("robert@example.com", email)
	suite.Require().False(rows.Next(), "Should only have one row")
	suite.Require().NoError(rows.Err())
}

// TestDuplicateOnMigrationKeyAllowedInBinlogReplay tests the positive case where
// a duplicate on the migration unique key during binlog replay is expected and should be allowed
func (suite *ApplierTestSuite) TestDuplicateOnMigrationKeyAllowedInBinlogReplay() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns, where id is the primary key
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus a new unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table (simulating bulk copy phase)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: try to insert the same row again (duplicate on PRIMARY KEY - the migration key)
	// This is expected during binlog replay when a row was already copied during bulk copy
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, "alice@example.com"}), // duplicate PRIMARY KEY
		},
	}

	// This should succeed - duplicate on migration unique key is expected and should be filtered out
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Verify that the ghost table still has only the original 2 rows with correct data
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// Should still have exactly 2 rows with correct data
	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob@example.com", results[1].email)
}

// TestRegexMetacharactersInIndexName tests that index names with regex metacharacters
// are properly escaped. We test with a plus sign in the index name, which without
// QuoteMeta would be treated as a regex quantifier (one or more of 'x' in this case).
// This test verifies the pattern matches ONLY the exact index name, not a regex pattern.
func (suite *ApplierTestSuite) TestRegexMetacharactersInIndexName() {
	ctx := context.Background()

	var err error

	// Create tables with an index name containing a plus sign
	// Without QuoteMeta, "idx+email" would be treated as a regex pattern where + is a quantifier
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY `idx+email` (email));", getTestTableName()))
	suite.Require().NoError(err)

	// MySQL allows + in index names when quoted
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY `idx+email` (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "idx+email",
		NameInGhostTable: "idx+email",
		Columns:          *sql.NewColumnList([]string{"email"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Test: duplicate on idx+email (the migration key) should be allowed
	// This verifies our regex correctly identifies "idx+email" as the migration key
	// Without regexp.QuoteMeta, the + would be treated as a regex quantifier and might not match correctly
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{3, "alice@example.com"}),
		},
	}

	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err, "Duplicate on idx+email (migration key) should be allowed with PanicOnWarnings enabled")

	// Test: duplicate on PRIMARY (not the migration key) should fail
	dmlEvents = []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, "charlie@example.com"}),
		},
	}

	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err, "Duplicate on PRIMARY (not migration key) should fail with PanicOnWarnings enabled")
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify final state - should still have only the original 2 rows
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob@example.com", results[1].email)
}

// TestPanicOnWarningsDisabled tests that when PanicOnWarnings is false,
// warnings are not checked and duplicates are silently ignored
func (suite *ApplierTestSuite) TestPanicOnWarningsDisabled() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	// PanicOnWarnings is false (default)
	migrationContext.PanicOnWarnings = false

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: insert duplicate email on non-migration index
	// With PanicOnWarnings disabled, this should succeed (INSERT IGNORE skips it)
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{3, "alice@example.com"}), // duplicate email
		},
	}

	// Should succeed because PanicOnWarnings is disabled
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Verify that only 2 original rows exist with correct data (the duplicate was silently ignored)
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// Should still have exactly 2 original rows (id=3 was silently ignored)
	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob@example.com", results[1].email)
}

// TestMultipleDMLEventsInBatch tests that multiple DML events are processed in a single transaction
// and that if one fails due to a warning, the entire batch is rolled back - including events that
// come AFTER the failure. This proves true transaction atomicity.
func (suite *ApplierTestSuite) TestMultipleDMLEventsInBatch() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (3, 'charlie@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate multiple binlog events in a batch:
	// 1. Duplicate on PRIMARY KEY (allowed - expected during binlog replay)
	// 2. Duplicate on email index (should fail) ← FAILURE IN MIDDLE
	// 3. Valid insert (would succeed) ← SUCCESS AFTER FAILURE
	//
	// The critical test: Even though event #3 would succeed on its own, it must be rolled back
	// because event #2 failed. This proves the entire batch is truly atomic.
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, "alice@example.com"}), // duplicate PRIMARY (normally allowed)
		},
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{4, "alice@example.com"}), // duplicate email (FAILS)
		},
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{2, "bob@example.com"}), // valid insert (would succeed)
		},
	}

	// Should fail due to the second event
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify that the entire batch was rolled back - still only the original 2 rows
	// Critically: id=2 (bob@example.com) from event #3 should NOT be present
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// Should still have exactly 2 original rows (entire batch was rolled back)
	// This proves that even event #3 (which would have succeeded) was rolled back
	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(3, results[1].id)
	suite.Require().Equal("charlie@example.com", results[1].email)
	// Critically: id=2 (bob@example.com) is NOT present, proving event #3 was rolled back
}

func TestApplier(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping applier test suite in short mode")
	}
	suite.Run(t, new(ApplierTestSuite))
}
