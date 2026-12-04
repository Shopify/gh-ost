package logic

import (
	"context"
	gosql "database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testmysql "github.com/testcontainers/testcontainers-go/modules/mysql"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestCutOverThreadPoolPriorityIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("requires MySQL and Percona containers")
	}
	for _, tc := range []struct {
		name, image, handling string
		enabled               bool
	}{
		{"unsupported MySQL", "mysql:8.4", "one-thread-per-connection", false},
		{"Percona pool enabled", "percona/percona-server:8.4", "pool-of-threads", true},
		{"Percona pool disabled", "percona/percona-server:8.4", "one-thread-per-connection", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			container, err := testmysql.Run(ctx, tc.image, testmysql.WithDatabase(testMysqlDatabase), testmysql.WithUsername(testMysqlUser), testmysql.WithPassword(testMysqlPass), testcontainers.WithCmdArgs("--thread-handling="+tc.handling), testcontainers.WithWaitStrategy(wait.ForLog("port: 3306")))
			if container != nil {
				defer testcontainers.TerminateContainer(container)
			}
			require.NoError(t, err)
			dsn, err := container.ConnectionString(ctx)
			require.NoError(t, err)
			db, err := gosql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()
			db.SetMaxOpenConns(1)
			apl := NewApplier(newTestMigrationContext())
			apl.db = db
			var name, original string
			err = db.QueryRowContext(ctx, "SHOW SESSION VARIABLES LIKE 'thread_pool_high_prio_mode'").Scan(&name, &original)
			if tc.image == "mysql:8.4" {
				require.ErrorIs(t, err, gosql.ErrNoRows)
			} else {
				require.NoError(t, err)
				require.NotEqual(t, "statements", original)
			}
			for attempt := 0; attempt < 2; attempt++ {
				tx, cleanup, err := apl.beginCutOverTransaction()
				require.NoError(t, err)
				if original != "" {
					var mode string
					err = tx.QueryRowContext(ctx, "SELECT @@SESSION.thread_pool_high_prio_mode").Scan(&mode)
					require.NoError(t, err)
					if tc.enabled {
						require.Equal(t, "statements", mode)
					} else {
						require.Equal(t, original, mode)
					}
				}
				cleanup()
				if original != "" {
					var mode string
					require.NoError(t, db.QueryRowContext(ctx, "SELECT @@SESSION.thread_pool_high_prio_mode").Scan(&mode))
					require.Equal(t, original, mode)
				}
			}
		})
	}
}
