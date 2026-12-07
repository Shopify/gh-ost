package logic

import (
	"context"
	gosql "database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/mysql"
	"github.com/testcontainers/testcontainers-go"
)

var (
	testMysqlContainerImage = "mysql:8.0.42"
	testMysqlUser           = "root"
	testMysqlPass           = "root-password"
	testMysqlDatabase       = "test"
	testMysqlTableName      = "testing"
)

func getTestTableName() string {
	return fmt.Sprintf("`%s`.`%s`", testMysqlDatabase, testMysqlTableName)
}

func getTestGhostTableName() string {
	return fmt.Sprintf("`%s`.`_%s_gho`", testMysqlDatabase, testMysqlTableName)
}

func getTestRevertedTableName() string {
	return fmt.Sprintf("`%s`.`_%s_rev_del`", testMysqlDatabase, testMysqlTableName)
}

func getTestOldTableName() string {
	return fmt.Sprintf("`%s`.`_%s_del`", testMysqlDatabase, testMysqlTableName)
}

func getTestConnectionConfig(ctx context.Context, container testcontainers.Container) (*mysql.ConnectionConfig, error) {
	host, err := container.Host(ctx)
	if err != nil {
		return nil, err
	}

	port, err := container.MappedPort(ctx, "3306")
	if err != nil {
		return nil, err
	}

	connectionConfig := mysql.NewConnectionConfig()
	connectionConfig.Key.Hostname = host
	connectionConfig.Key.Port = int(port.Num())
	connectionConfig.User = testMysqlUser
	connectionConfig.Password = testMysqlPass

	return connectionConfig, nil
}

// createTestUser creates a user with all privileges on the test database, and the given
// further grants, e.g. "SELECT ON performance_schema.threads". It drops the user when the
// test ends.
func createTestUser(t *testing.T, db *gosql.DB, user, password string, grants ...string) {
	t.Helper()
	queries := []string{
		fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, password),
		fmt.Sprintf("GRANT ALL ON `%s`.* TO '%s'@'%%'", testMysqlDatabase, user),
	}
	for _, grant := range grants {
		queries = append(queries, fmt.Sprintf("GRANT %s TO '%s'@'%%'", grant, user))
	}
	for _, query := range queries {
		if _, err := db.Exec(query); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	t.Cleanup(func() {
		_, _ = db.Exec(fmt.Sprintf("DROP USER '%s'@'%%'", user))
	})
}

func newTestMigrationContext() *base.MigrationContext {
	migrationContext := base.NewMigrationContext()
	migrationContext.ReplicaServerId = 99999
	migrationContext.HeartbeatIntervalMilliseconds = 100
	migrationContext.ThrottleHTTPIntervalMillis = 100
	migrationContext.ThrottleHTTPTimeoutMillis = 1000
	migrationContext.DatabaseName = testMysqlDatabase
	migrationContext.OriginalTableName = testMysqlTableName
	migrationContext.SkipPortValidation = true
	migrationContext.PanicOnWarnings = true
	migrationContext.AllowedRunningOnMaster = true

	migrationContext.ServeSocketFile = filepath.Join(os.TempDir(), "gh-ost.sock")

	return migrationContext
}
