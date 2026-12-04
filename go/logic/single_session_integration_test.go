package logic

import (
	"context"
	gosql "database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/mysql"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testmysql "github.com/testcontainers/testcontainers-go/modules/mysql"
)

// These tests intentionally exercise Migrate, not just the cutover primitive.
// Run explicitly with GH_OST_SINGLE_SESSION_TEST=1 go test ./go/logic -run TestSingleSessionMigrateIntegration.
// Lifecycle and cutover hooks order the workload; no timing sleeps determine whether
// a transaction lands in row copy, streaming replay, or the final locked replay.
type singleSessionIntegrationHooks struct {
	base.Hooks
	beforeCopy func() error
	afterCopy  func() error
}

func (h *singleSessionIntegrationHooks) OnBeforeRowCopy() error   { return h.beforeCopy() }
func (h *singleSessionIntegrationHooks) OnRowCopyComplete() error { return h.afterCopy() }

// singleSessionWorkload changes a disjoint group of rows in one source transaction,
// including a primary-key change. The untouched rows still require real row copying.
func singleSessionWorkload(ctx context.Context, db *gosql.DB, group int) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, query := range []string{
		fmt.Sprintf("INSERT INTO testing VALUES (%d, 'inserted')", 1000+group),
		fmt.Sprintf("UPDATE testing SET payload='updated-%d' WHERE id=%d", group, group*4+1),
		fmt.Sprintf("DELETE FROM testing WHERE id=%d", group*4+2),
		fmt.Sprintf("UPDATE testing SET id=%d, payload='pk-changed' WHERE id=%d", 2000+group, group*4+3),
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func singleSessionRows(t *testing.T, ctx context.Context, db *gosql.DB, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(ctx, "SELECT id, payload FROM "+table+" ORDER BY id")
	require.NoError(t, err)
	defer rows.Close()
	result := make([]string, 0)
	for rows.Next() {
		var id int
		var payload string
		require.NoError(t, rows.Scan(&id, &payload))
		result = append(result, fmt.Sprintf("%d:%s", id, payload))
	}
	require.NoError(t, rows.Err())
	return result
}

func waitForSingleSessionWriter(ctx context.Context, db *gosql.DB, id int64) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		var state gosql.NullString
		if err := db.QueryRowContext(ctx, "SELECT STATE FROM information_schema.PROCESSLIST WHERE ID = ?", id).Scan(&state); err != nil {
			return err
		}
		if strings.Contains(state.String, "metadata lock") {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func singleSessionTestContext(t *testing.T, config *mysql.ConnectionConfig) *base.MigrationContext {
	t.Helper()
	mc := newTestMigrationContext()
	mc.ApplierConnectionConfig = config
	mc.InspectorConnectionConfig = config
	require.NoError(t, mc.SetConnectionConfig("innodb"))
	mc.CutOverType = base.CutOverSingleSession
	mc.CutOverLockTimeoutSeconds = 1
	mc.SetDefaultNumRetries(3)
	mc.SetChunkSize(10)
	mc.SetDMLBatchSize(100)
	mc.PanicOnWarnings = false // INSERT IGNORE duplicates during row copy are expected.
	mc.Checkpoint = true
	mc.CheckpointIntervalSeconds = 3600 // Checkpoint explicitly at a deterministic barrier.
	mc.OkToDropTable = false            // Keep the old table and durable checkpoint for assertions.
	// Darwin UNIX socket paths are limited to 104 bytes; t.TempDir includes the long test name.
	socketDir, err := os.MkdirTemp("/tmp", "gh-ost-ss-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	mc.ServeSocketFile = filepath.Join(socketDir, "ghost.sock")
	mc.AlterStatementOptions = "ADD COLUMN added INT NOT NULL DEFAULT 73"
	return mc
}

func TestSingleSessionMigrateIntegration(t *testing.T) {
	if testing.Short() || os.Getenv("GH_OST_SINGLE_SESSION_TEST") != "1" {
		t.Skip("set GH_OST_SINGLE_SESSION_TEST=1 to run real MySQL migrations")
	}
	for _, image := range []string{"mysql:8.0.42", "mysql:8.4"} {
		t.Run(image, func(t *testing.T) { testSingleSessionMigrate(t, image) })
	}
}

//nolint:contextcheck // Migrate owns its context; SQL and test barriers use the test deadline.
func testSingleSessionMigrate(t *testing.T, image string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	container, err := testmysql.Run(ctx, image,
		testmysql.WithDatabase(testMysqlDatabase),
		testmysql.WithUsername(testMysqlUser),
		testmysql.WithPassword(testMysqlPass),
		// my.cnf.test contains skip-ssl, which MySQL 8.4 removed.
		testcontainers.WithCmdArgs("--server-id=1", "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--default-time-zone=+00:00"),
	)
	require.NoError(t, err)
	defer testcontainers.TerminateContainer(container)
	dsn, err := container.ConnectionString(ctx)
	require.NoError(t, err)
	db, err := gosql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	config, err := getTestConnectionConfig(ctx, container)
	require.NoError(t, err)

	for _, scenario := range []string{"success", "queued-writer", "queued-writer-triggers", "success-gtid-strict", "resume", "ghost-reader-retry", "replay-rollback", "rename-response-lost", "rename-rejected-retry", "rename-rejected-triggers", "trigger-create-rejected"} {
		t.Run(scenario, func(t *testing.T) {
			testCtx, testCancel := context.WithTimeout(ctx, 50*time.Second)
			defer testCancel()
			for _, table := range []string{"testing", "_testing_gho", "_testing_del", "_testing_ghc", "_testing_ghk", "testing_audit"} {
				_, err := db.ExecContext(testCtx, "DROP TABLE IF EXISTS "+table)
				require.NoError(t, err)
			}
			_, err := db.ExecContext(testCtx, "CREATE TABLE testing (id INT PRIMARY KEY, payload VARCHAR(64) NOT NULL) ENGINE=InnoDB")
			require.NoError(t, err)
			withTriggers := scenario == "queued-writer-triggers" || scenario == "rename-rejected-triggers" || scenario == "trigger-create-rejected"
			if withTriggers {
				_, err = db.ExecContext(testCtx, "CREATE TABLE testing_audit (id INT NOT NULL) ENGINE=InnoDB")
				require.NoError(t, err)
				_, err = db.ExecContext(testCtx, "CREATE TRIGGER testing_insert AFTER INSERT ON testing FOR EACH ROW INSERT INTO testing_audit VALUES (NEW.id)")
				require.NoError(t, err)
			}
			values := make([]string, 256)
			for i := range values {
				values[i] = fmt.Sprintf("(%d,'seed-%d')", i+1, i+1)
			}
			_, err = db.ExecContext(testCtx, "INSERT INTO testing VALUES "+strings.Join(values, ","))
			require.NoError(t, err)

			mc := singleSessionTestContext(t, config)
			mc.IncludeTriggers = withTriggers
			mc.TriggerSuffix = "_ghost"
			strictGTID := scenario == "success-gtid-strict"
			mc.UseGTIDs = strictGTID
			mc.PanicOnWarnings = strictGTID
			defer mc.CancelContext()
			migrator := NewMigrator(mc, "single-session-integration")
			var queuedWriter *gosql.Conn
			var queuedWriterID int64
			queuedWriteDone := make(chan error, 1)
			if strings.HasPrefix(scenario, "queued-writer") {
				queuedWriter, err = db.Conn(testCtx)
				require.NoError(t, err)
				defer func() { testCancel(); _ = queuedWriter.Close() }()
				require.NoError(t, queuedWriter.QueryRowContext(testCtx, "SELECT CONNECTION_ID()").Scan(&queuedWriterID))
			}
			startWriter := make(chan struct{})
			writerDone := make(chan error, 1)
			go func() {
				select {
				case <-startWriter:
					writerDone <- singleSessionWorkload(testCtx, db, 0)
				case <-testCtx.Done():
					writerDone <- testCtx.Err()
				}
			}()
			var seed, beforeFailure *Checkpoint
			var finalReplayStart mysql.BinlogCoordinates
			var failedAttempts []error
			var attempts atomic.Int32
			var renameRejections atomic.Int32
			var ghostReader *gosql.Tx
			defer func() {
				if ghostReader != nil {
					_ = ghostReader.Rollback()
				}
			}()
			injected := errors.New("injected final replay commit failure")
			pauseForResume := errors.New("stop after safe checkpoint before cutover guard")
			var hookErr error
			var uncommittedInsertVisible bool
			hooks := &singleSessionIntegrationHooks{Hooks: CompositeHooks{}}
			hooks.beforeCopy = func() error {
				if !strictGTID {
					close(startWriter)
				}
				return nil
			}
			hooks.afterCopy = func() error {
				// With strict warning checks, avoid intentional row-copy INSERT IGNORE
				// overlaps. Streaming and final locked replay still execute real DML.
				if strictGTID {
					close(startWriter)
				}
				select {
				case err := <-writerDone:
					if err != nil {
						return err
					}
				case <-testCtx.Done():
					return testCtx.Err()
				}
				// This transaction cannot be repaired by row copying: copying is done.
				if err := singleSessionWorkload(testCtx, db, 1); err != nil {
					return err
				}
				var err error
				seed, err = migrator.Checkpoint(testCtx)
				if err != nil {
					return err
				}
				if scenario == "resume" {
					return pauseForResume
				}
				migrator.applier.singleSessionHooks = &singleSessionApplierHooks{
					afterLock: func(ctx context.Context, _ *gosql.Conn) error {
						if queuedWriter == nil {
							return nil
						}
						go func() {
							_, err := queuedWriter.ExecContext(testCtx, "INSERT INTO testing (id, payload) VALUES (9000, 'queued')")
							queuedWriteDone <- err
						}()
						return waitForSingleSessionWriter(ctx, db, queuedWriterID)
					},
					beforeCommit: func(ctx context.Context, conn *gosql.Conn) error {
						if queuedWriter != nil {
							if err := waitForSingleSessionWriter(ctx, db, queuedWriterID); err != nil {
								return err
							}
						}
						if scenario == "replay-rollback" {
							var count int
							if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM _testing_gho WHERE id=1002").Scan(&count); err != nil {
								return err
							}
							uncommittedInsertVisible = count == 1
							var err error
							beforeFailure, err = migrator.applier.ReadLastCheckpoint()
							if err != nil {
								return err
							}
							return injected
						}
						return nil
					},
					renameResult: func(err error) error {
						if strings.HasPrefix(scenario, "rename-rejected") && err != nil {
							renameRejections.Add(1)
						}
						if scenario == "rename-response-lost" && err == nil {
							beforeFailure, hookErr = migrator.applier.ReadLastCheckpoint()
							return io.EOF
						}
						return err
					},
				}
				return nil
			}
			migrator.hooksExecutor = hooks
			migrator.singleSessionHooks = &singleSessionMigratorHooks{
				failed: func(err error) { failedAttempts = append(failedAttempts, err) },
				beforeLock: func() {
					attempt := attempts.Add(1)
					if attempt == 1 {
						// The ordinary writer is parked; these events must use locked replay.
						var file, doDB, ignoreDB, gtid string
						var pos int64
						hookErr = db.QueryRowContext(testCtx, "SHOW "+mysql.ReplicaTermFor(mc.ApplierMySQLVersion, "master status")).Scan(&file, &pos, &doDB, &ignoreDB, &gtid)
						if hookErr != nil {
							return
						}
						finalReplayStart = mysql.NewFileBinlogCoordinates(file, pos)
						hookErr = singleSessionWorkload(testCtx, db, 2)
						if hookErr != nil {
							return
						}
						if strings.HasPrefix(scenario, "rename-rejected") {
							_, hookErr = db.ExecContext(testCtx, "CREATE TABLE _testing_del (collision INT PRIMARY KEY) ENGINE=InnoDB")
						}
						if scenario == "trigger-create-rejected" {
							_, hookErr = db.ExecContext(testCtx, "CREATE TRIGGER testing_insert_ghost BEFORE INSERT ON testing_audit FOR EACH ROW SET @trigger_collision=1")
						}
						if scenario == "ghost-reader-retry" {
							ghostReader, hookErr = db.BeginTx(testCtx, nil)
							if hookErr == nil {
								var n int
								hookErr = ghostReader.QueryRowContext(testCtx, "SELECT COUNT(*) FROM _testing_gho").Scan(&n)
							}
						}
					} else if scenario == "rename-rejected-retry" {
						_, hookErr = db.ExecContext(testCtx, "DROP TABLE _testing_del")
						if hookErr == nil {
							hookErr = singleSessionWorkload(testCtx, db, 3)
						}
					} else if scenario == "ghost-reader-retry" {
						// First LOCK timed out. New source writes must survive the retry.
						hookErr = singleSessionWorkload(testCtx, db, 3)
						if err := ghostReader.Rollback(); hookErr == nil {
							hookErr = err
						}
						ghostReader = nil
					}
				},
			}

			done := make(chan error, 1)
			go func() { done <- migrator.Migrate() }()
			select {
			case err = <-done:
			case <-testCtx.Done():
				mc.CancelContext()
				t.Fatal("Migrate did not finish before test deadline")
			}
			if scenario == "resume" {
				require.ErrorIs(t, err, pauseForResume)
				require.NotNil(t, seed)
				require.Zero(t, attempts.Load(), "stop before any cutover guard is written")
				// A source transaction commits while the migrator is down. Resume must
				// replay it from the durable commit boundary, not from current binlogs.
				require.NoError(t, singleSessionWorkload(testCtx, db, 3))
				resumeCtx := singleSessionTestContext(t, config)
				resumeCtx.Resume = true
				defer resumeCtx.CancelContext()
				resumed := NewMigrator(resumeCtx, "single-session-integration-resume")
				resumed.singleSessionHooks = migrator.singleSessionHooks
				migrator = resumed
				mc = resumeCtx
				go func() { done <- migrator.Migrate() }()
				select {
				case err = <-done:
				case <-testCtx.Done():
					mc.CancelContext()
					t.Fatal("resumed Migrate did not finish before test deadline")
				}
			}
			require.NoError(t, hookErr)
			require.NotNil(t, seed, "migration returned before checkpoint: %v", err)
			require.False(t, seed.IsCutover)
			require.Greater(t, seed.RowsCopied, int64(0))
			// Migrate tears down its applier connection. Read through the test DB.
			checkpointReader := NewApplier(mc)
			checkpointReader.db = db
			stored, readErr := checkpointReader.ReadLastCheckpoint()
			require.NoError(t, readErr)

			switch scenario {
			case "rename-rejected-triggers", "trigger-create-rejected":
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrSingleSessionIndeterminate)
				require.Equal(t, int32(1), attempts.Load(), "never retry replay after attempting trigger installation")
				require.False(t, stored.IsCutover)
				require.Equal(t, singleSessionRows(t, testCtx, db, "testing"), singleSessionRows(t, testCtx, db, "_testing_gho"))
				var guard string
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT value FROM _testing_ghc WHERE hint=?", singleSessionRecoveryHint).Scan(&guard))
				require.Equal(t, "in-progress", guard)
				var triggers, inserts int
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM information_schema.triggers WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE='_testing_gho'", testMysqlDatabase).Scan(&triggers))
				if scenario == "rename-rejected-triggers" {
					require.Equal(t, 1, triggers, "trigger installation must precede RENAME")
					require.Equal(t, int32(1), renameRejections.Load())
				} else {
					require.Zero(t, triggers)
					require.ErrorContains(t, err, "Trigger already exists")
				}
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM testing_audit").Scan(&inserts))
				require.Equal(t, 259, inserts, "locked replay must not fire copied triggers")
			case "replay-rollback":
				require.ErrorContains(t, err, injected.Error())
				require.True(t, uncommittedInsertVisible, "fault injection must follow a real executed DML statement")
				require.Equal(t, int32(1), attempts.Load(), "dequeued failed replay must be terminal")
				require.NotNil(t, beforeFailure)
				require.Equal(t, beforeFailure.Id, stored.Id)
				require.True(t, stored.LastTrxCoords.Equals(beforeFailure.LastTrxCoords))
				require.True(t, stored.LastTrxCoords.SmallerThanOrEquals(finalReplayStart), "checkpoint must not acknowledge any part of the rolled-back source transaction")
				var source, ghost int
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM testing WHERE id=1002").Scan(&source))
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM _testing_gho WHERE id=1002").Scan(&ghost))
				require.Equal(t, 1, source)
				require.Zero(t, ghost, "the injected pre-commit failure must roll back the executed batch")
				var unchanged int
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM _testing_gho WHERE (id=9 AND payload='seed-9') OR id IN (10,11)").Scan(&unchanged))
				require.Equal(t, 3, unchanged, "no UPDATE, DELETE or primary-key UPDATE from the failed transaction may survive")
			case "rename-response-lost":
				require.ErrorIs(t, err, ErrSingleSessionIndeterminate)
				require.ErrorIs(t, err, io.EOF)
				require.Equal(t, int32(1), attempts.Load(), "ambiguous rename must not retry")
				require.NotNil(t, beforeFailure)
				require.Equal(t, beforeFailure.Id, stored.Id)
				require.False(t, stored.IsCutover)
				require.Equal(t, singleSessionRows(t, testCtx, db, "_testing_del"), singleSessionRows(t, testCtx, db, "testing"))
				var n int
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM _testing_ghc").Scan(&n))
				require.Positive(t, n, "retain diagnostic artifacts")
				for _, recoveryMode := range []string{"resume", "atomic-resume", "fresh-drop"} {
					recoveryCtx := singleSessionTestContext(t, config)
					recoveryCtx.Resume = recoveryMode != "fresh-drop"
					if recoveryMode == "atomic-resume" {
						recoveryCtx.CutOverType = base.CutOverAtomic
					}
					if recoveryMode == "fresh-drop" {
						recoveryCtx.InitiallyDropGhostTable = true
						recoveryCtx.InitiallyDropOldTable = true
					}
					recoveryErr := NewMigrator(recoveryCtx, "single-session-integration").Migrate()
					recoveryCtx.CancelContext()
					require.ErrorContains(t, recoveryErr, "unresolved", recoveryMode)
					require.Equal(t, singleSessionRows(t, testCtx, db, "_testing_del"), singleSessionRows(t, testCtx, db, "testing"), recoveryMode)
					require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM _testing_ghc").Scan(&n), recoveryMode)
					require.Positive(t, n, recoveryMode)
					retained, err := checkpointReader.ReadLastCheckpoint()
					require.NoError(t, err, recoveryMode)
					require.Equal(t, stored.Id, retained.Id, recoveryMode)
				}
			default:
				require.NoError(t, err)
				wantAttempts := int32(1)
				if scenario == "ghost-reader-retry" || scenario == "rename-rejected-retry" {
					wantAttempts = 2
				}
				require.Equal(t, wantAttempts, attempts.Load())
				if scenario == "rename-rejected-retry" {
					require.Equal(t, int32(1), renameRejections.Load(), "first RENAME must actually be rejected by MySQL")
				}
				if scenario == "ghost-reader-retry" {
					require.Len(t, failedAttempts, 1)
					require.ErrorContains(t, failedAttempts[0], "single-session lock")
					require.ErrorContains(t, failedAttempts[0], "1205")
				}
				oldRows := singleSessionRows(t, testCtx, db, "_testing_del")
				if queuedWriter != nil {
					select {
					case err := <-queuedWriteDone:
						require.NoError(t, err)
					case <-testCtx.Done():
						t.Fatal(testCtx.Err())
					}
					require.NotContains(t, oldRows, "9000:queued", "writer must not reach original before swap")
					oldRows = append(oldRows, "9000:queued")
				}
				require.Equal(t, oldRows, singleSessionRows(t, testCtx, db, "testing"))
				var wrongDefaults int
				require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*) FROM testing WHERE added <> 73").Scan(&wrongDefaults))
				require.Zero(t, wrongDefaults)
				if withTriggers {
					var inserts, queuedInserts int
					require.NoError(t, db.QueryRowContext(testCtx, "SELECT COUNT(*), SUM(id=9000) FROM testing_audit").Scan(&inserts, &queuedInserts))
					require.Equal(t, 260, inserts, "seed, three workload inserts, and queued insert must fire exactly once; copying/replay must not fire triggers")
					require.Equal(t, 1, queuedInserts, "queued write must fire the migrated trigger")
				}
				require.True(t, stored.IsCutover)
				require.Greater(t, stored.Id, seed.Id)
				require.True(t, seed.LastTrxCoords.SmallerThan(stored.LastTrxCoords))
				require.NotNil(t, migrator.lastLockProcessed)
				require.True(t, stored.LastTrxCoords.Equals(migrator.lastLockProcessed.coords))
			}
		})
	}
}
