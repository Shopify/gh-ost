package logic

import (
	"context"
	gosql "database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/github/gh-ost/go/mysql"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testmysql "github.com/testcontainers/testcontainers-go/modules/mysql"
)

type singleSessionReplicaHooks struct {
	singleSessionIntegrationHooks
	starts atomic.Int32
}

func (h *singleSessionReplicaHooks) OnStartReplication() error {
	h.starts.Add(1)
	return nil
}

// Use a real source and replica, including real STOP/START REPLICA, rather than
// bypassing topology validation with TestOnReplicaSkipReplicaStop.
// Run with GH_OST_SINGLE_SESSION_TEST=1 go test ./go/logic -run TestSingleSessionReplicaIntegration.
func TestSingleSessionReplicaIntegration(t *testing.T) {
	if testing.Short() || os.Getenv("GH_OST_SINGLE_SESSION_TEST") != "1" {
		t.Skip("set GH_OST_SINGLE_SESSION_TEST=1 to run real MySQL replica migrations")
	}
	for _, image := range []string{"mysql:8.0.42", "mysql:8.4"} {
		t.Run(image, func(t *testing.T) { testSingleSessionReplica(t, image) })
	}
}

//nolint:contextcheck // Migrate owns its context; fixture SQL uses the test deadline.
func testSingleSessionReplica(t *testing.T, image string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	start := func(id int) (*testmysql.MySQLContainer, *gosql.DB, *mysql.ConnectionConfig) {
		container, err := testmysql.Run(ctx, image,
			testmysql.WithDatabase(testMysqlDatabase), testmysql.WithUsername(testMysqlUser), testmysql.WithPassword(testMysqlPass),
			testcontainers.WithCmdArgs(fmt.Sprintf("--server-id=%d", id), "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--default-time-zone=+00:00"),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(container)) })
		dsn, err := container.ConnectionString(ctx)
		require.NoError(t, err)
		db, err := gosql.Open("mysql", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		config, err := getTestConnectionConfig(ctx, container)
		require.NoError(t, err)
		return container, db, config
	}
	primaryContainer, primary, primaryConfig := start(1)
	_, replica, replicaConfig := start(2)
	primaryIP, err := primaryContainer.ContainerIP(ctx)
	require.NoError(t, err)
	var version string
	require.NoError(t, primary.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version))
	position := func(t *testing.T) (file string, pos int64) {
		t.Helper()
		var doDB, ignoreDB, gtid string
		require.NoError(t, primary.QueryRowContext(ctx, "SHOW "+mysql.ReplicaTermFor(version, "master status")).Scan(&file, &pos, &doDB, &ignoreDB, &gtid))
		return
	}
	file, pos := position(t)
	// Start after container initialization: both containers already created their
	// database and accounts. Subsequent fixture DDL and DML really replicate.
	_, err = replica.ExecContext(ctx, fmt.Sprintf(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s', SOURCE_PORT=3306,
		SOURCE_USER='%s', SOURCE_PASSWORD='%s', SOURCE_LOG_FILE='%s', SOURCE_LOG_POS=%d, GET_SOURCE_PUBLIC_KEY=1`,
		primaryIP, testMysqlUser, testMysqlPass, file, pos))
	require.NoError(t, err)
	waitForReplica := func(t *testing.T) {
		t.Helper()
		file, pos := position(t)
		var result gosql.NullInt64
		require.NoError(t, replica.QueryRowContext(ctx, "SELECT SOURCE_POS_WAIT(?, ?, 10)", file, pos).Scan(&result))
		require.True(t, result.Valid && result.Int64 >= 0, "replica did not reach %s:%d: %+v", file, pos, result)
	}
	replicationRunning := func() (bool, error) {
		var running int
		err := replica.QueryRowContext(ctx, `SELECT
			(SELECT COUNT(*) FROM performance_schema.replication_connection_status WHERE SERVICE_STATE='ON') +
			(SELECT COUNT(*) FROM performance_schema.replication_applier_status WHERE SERVICE_STATE='ON')`).Scan(&running)
		return running == 2, err
	}
	assertStopped := func(t *testing.T) {
		t.Helper()
		var running int
		require.NoError(t, replica.QueryRowContext(ctx, `SELECT
			(SELECT COUNT(*) FROM performance_schema.replication_connection_status WHERE SERVICE_STATE='ON') +
			(SELECT COUNT(*) FROM performance_schema.replication_applier_status WHERE SERVICE_STATE='ON')`).Scan(&running))
		require.Zero(t, running, "both replication threads must remain stopped")
	}

	for _, scenario := range []string{"success", "lock-retry", "replay-rollback", "rename-response-lost", "swapback-failure", "migrate-on-replica"} {
		t.Run(scenario, func(t *testing.T) {
			testCtx, testCancel := context.WithTimeout(ctx, 45*time.Second)
			defer testCancel()
			_, err := replica.ExecContext(testCtx, "STOP REPLICA")
			require.NoError(t, err)
			for _, table := range []string{"testing", "_testing_gho", "_testing_del", "_testing_rev_del", "_testing_ghc", "_testing_ghk"} {
				_, err := replica.ExecContext(testCtx, "DROP TABLE IF EXISTS "+table)
				require.NoError(t, err)
			}
			for _, query := range []string{
				"DROP TABLE IF EXISTS testing",
				"CREATE TABLE testing (id INT PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB",
				"INSERT INTO testing VALUES (1, 'source-one'), (2, 'source-two')",
			} {
				_, err := primary.ExecContext(testCtx, query)
				require.NoError(t, err)
			}
			_, err = replica.ExecContext(testCtx, "START REPLICA")
			require.NoError(t, err)
			waitForReplica(t)
			require.Equal(t, singleSessionRows(t, testCtx, primary, "testing"), singleSessionRows(t, testCtx, replica, "testing"))

			mc := singleSessionTestContext(t, replicaConfig)
			mc.TestOnReplica = scenario != "migrate-on-replica"
			mc.MigrateOnReplica = !mc.TestOnReplica
			// The replica's source address is Docker-private. Use the same real
			// primary's mapped port for host-side inspection, including on macOS.
			mc.AssumeMasterHostname = primaryConfig.Key.String()
			defer mc.CancelContext()
			migrator := NewMigrator(mc, "single-session-replica-integration")
			injected := errors.New("injected replica cutover failure")
			var attempts atomic.Int32
			var hookErr error
			var replayExecuted bool
			hooks := &singleSessionReplicaHooks{}
			hooks.Hooks = CompositeHooks{}
			hooks.beforeCopy = func() error { return nil }
			hooks.afterCopy = func() error {
				migrator.applier.singleSessionHooks = &singleSessionApplierHooks{
					afterLock: func(context.Context, *gosql.Conn) error {
						if scenario == "lock-retry" && attempts.Load() == 1 {
							return injected
						}
						return nil
					},
					beforeCommit: func(ctx context.Context, conn *gosql.Conn) error {
						if scenario == "replay-rollback" {
							var n int
							if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM _testing_gho WHERE id=1000").Scan(&n); err != nil {
								return err
							}
							replayExecuted = n == 1
							return injected
						}
						return nil
					},
					renameResult: func(err error) error {
						if err == nil && scenario == "rename-response-lost" {
							return io.EOF
						}
						if err == nil && scenario == "swapback-failure" {
							// The acknowledged swap succeeded. A conflicting table
							// makes the subsequent real swap-back fail at the server.
							_, hookErr = replica.ExecContext(testCtx, "CREATE TABLE _testing_gho (collision INT PRIMARY KEY) ENGINE=InnoDB")
						}
						return err
					},
				}
				return nil
			}
			migrator.hooksExecutor = hooks
			migrator.singleSessionHooks = &singleSessionMigratorHooks{beforeLock: func() {
				attempts.Add(1)
				if scenario == "replay-rollback" {
					// Already on the parked writer: this event must execute in
					// locked replay, not ordinary streaming or row copying.
					_, hookErr = replica.ExecContext(testCtx, "INSERT INTO testing VALUES (1000, 'locked-replay')")
				}
			}}
			done := make(chan error, 1)
			go func() { done <- migrator.Migrate() }()
			select {
			case err = <-done:
			case <-testCtx.Done():
				mc.CancelContext()
				t.Fatal("replica Migrate did not finish before test deadline")
			}
			require.NoError(t, hookErr)
			wantAttempts := int32(1)
			if scenario == "lock-retry" {
				wantAttempts = 2
			}
			require.Equal(t, wantAttempts, attempts.Load(), "migration error: %v", err)
			var added int
			require.NoError(t, replica.QueryRowContext(testCtx, `SELECT COUNT(*) FROM information_schema.columns
				WHERE TABLE_SCHEMA=? AND TABLE_NAME='testing' AND COLUMN_NAME='added'`, testMysqlDatabase).Scan(&added))
			switch scenario {
			case "replay-rollback":
				require.ErrorIs(t, err, injected)
				require.True(t, replayExecuted, "real locked DML must execute before the injected rollback")
				require.Zero(t, added, "original table identity must be retained")
				var n int
				require.NoError(t, replica.QueryRowContext(testCtx, "SELECT COUNT(*) FROM _testing_gho WHERE id=1000").Scan(&n))
				require.Zero(t, n, "failed replay must be rolled back")
				require.Equal(t, int32(1), hooks.starts.Load())
				require.Eventually(t, func() bool { running, err := replicationRunning(); return err == nil && running }, 5*time.Second, 20*time.Millisecond)
				_, err := primary.ExecContext(testCtx, "UPDATE testing SET payload='after-failure' WHERE id=1")
				require.NoError(t, err)
				waitForReplica(t)
				var payload string
				require.NoError(t, replica.QueryRowContext(testCtx, "SELECT payload FROM testing WHERE id=1").Scan(&payload))
				require.Equal(t, "after-failure", payload, "replication must really apply after terminal migration cleanup")
			case "rename-response-lost", "swapback-failure":
				require.Error(t, err)
				if scenario == "rename-response-lost" {
					require.ErrorIs(t, err, ErrSingleSessionIndeterminate)
					require.ErrorIs(t, err, io.EOF)
				} else {
					require.ErrorContains(t, err, "swapback failed")
				}
				require.Equal(t, 1, added, "must not blindly undo an indeterminate/failed swap")
				require.Zero(t, hooks.starts.Load())
				assertStopped(t)
				require.Equal(t, singleSessionRows(t, testCtx, replica, "_testing_del"), singleSessionRows(t, testCtx, replica, "testing"))
				var guard string
				require.NoError(t, replica.QueryRowContext(testCtx, "SELECT value FROM _testing_ghc WHERE hint=?", singleSessionRecoveryHint).Scan(&guard))
				require.NotEqual(t, "safe-to-retry", guard)
			default:
				require.NoError(t, err)
				require.Equal(t, singleSessionRows(t, testCtx, primary, "testing"), singleSessionRows(t, testCtx, replica, "testing"))
				if mc.MigrateOnReplica {
					require.Equal(t, 1, added)
					running, err := replicationRunning()
					require.NoError(t, err)
					require.True(t, running)
					require.Equal(t, singleSessionRows(t, testCtx, replica, "_testing_del"), singleSessionRows(t, testCtx, replica, "testing"))
				} else {
					require.Zero(t, added, "test-on-replica must restore original table identity")
					assertStopped(t)
					require.Equal(t, singleSessionRows(t, testCtx, replica, "_testing_gho"), singleSessionRows(t, testCtx, replica, "testing"))
				}
				if scenario == "lock-retry" {
					require.Equal(t, int32(1), hooks.starts.Load(), "known failure must restart replication before retry")
				}
			}
			if mc.MigrateOnReplica {
				// Revert must replay writes made after the original cutover into
				// the retained old table before swapping it back.
				_, err := primary.ExecContext(testCtx, "UPDATE testing SET payload='after-migration' WHERE id=1")
				require.NoError(t, err)
				waitForReplica(t)
				revertCtx := singleSessionTestContext(t, replicaConfig)
				revertCtx.MigrateOnReplica = true
				revertCtx.AssumeMasterHostname = primaryConfig.Key.String()
				revertCtx.Revert = true
				revertCtx.OldTableName = "_testing_del"
				revertCtx.AlterStatementOptions = ""
				defer revertCtx.CancelContext()
				go func() { done <- NewMigrator(revertCtx, "single-session-replica-revert").Revert() }()
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-testCtx.Done():
					revertCtx.CancelContext()
					t.Fatal("replica Revert did not finish before test deadline")
				}
				require.NoError(t, replica.QueryRowContext(testCtx, `SELECT COUNT(*) FROM information_schema.columns
					WHERE TABLE_SCHEMA=? AND TABLE_NAME='testing' AND COLUMN_NAME='added'`, testMysqlDatabase).Scan(&added))
				require.Zero(t, added, "revert must restore the pre-migration schema")
				require.Equal(t, singleSessionRows(t, testCtx, primary, "testing"), singleSessionRows(t, testCtx, replica, "testing"))
				running, err := replicationRunning()
				require.NoError(t, err)
				require.True(t, running)
			}
			var primaryAdded int
			require.NoError(t, primary.QueryRowContext(testCtx, `SELECT COUNT(*) FROM information_schema.columns
				WHERE TABLE_SCHEMA=? AND TABLE_NAME='testing' AND COLUMN_NAME='added'`, testMysqlDatabase).Scan(&primaryAdded))
			require.Zero(t, primaryAdded, "replica modes must never alter the primary")
		})
	}
}
