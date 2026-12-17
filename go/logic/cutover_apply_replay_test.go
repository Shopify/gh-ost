package logic

import (
	"context"
	gosql "database/sql"
	"io"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/mysql"
	"github.com/github/gh-ost/go/sql"
)

// An UPDATE that moves a key is a DELETE followed by INSERT IGNORE. If the
// transaction reuses the old key, repeating the batch can delete an already
// committed replacement and regenerate columns that exist only on the ghost.
//
//nolint:contextcheck // The production replay APIs own their contexts. The test deadline bounds the fixture and binlog reader.
func (suite *MigratorTestSuite) TestCutOverApplyReplayAfterUnknownCommit() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	config, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)
	var version string
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version))

	for _, test := range []struct {
		name       string
		commitSQL  string
		committed  bool
		checkpoint bool
	}{
		{"rolled back/batch retry", "ROLLBACK", false, false},
		{"committed/batch retry", "COMMIT", true, false},
		{"rolled back/checkpoint replay", "ROLLBACK", false, true},
		{"committed/checkpoint replay", "COMMIT", true, true},
	} {
		suite.Run(test.name, func() {
			exec := func(query string) {
				_, err := suite.db.ExecContext(ctx, query)
				suite.Require().NoError(err)
			}
			exec("CREATE TABLE " + getTestTableName() + " (id INT PRIMARY KEY, value INT)")
			defer exec("DROP TABLE " + getTestTableName())
			exec("CREATE TABLE " + getTestGhostTableName() + " (id INT PRIMARY KEY, value INT, nonce CHAR(36) DEFAULT (UUID()))")
			defer exec("DROP TABLE " + getTestGhostTableName())
			exec("INSERT INTO " + getTestTableName() + " VALUES (1, 7)")
			exec("INSERT INTO " + getTestGhostTableName() + " (id, value) VALUES (1, 7)")
			start, err := mysql.GetSelfBinlogCoordinates(version, suite.db, false)
			suite.Require().NoError(err)

			tx, err := suite.db.BeginTx(ctx, nil)
			suite.Require().NoError(err)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "UPDATE "+getTestTableName()+" SET id = 2 WHERE id = 1")
			suite.Require().NoError(err)
			_, err = tx.ExecContext(ctx, "INSERT INTO "+getTestTableName()+" VALUES (1, 9), (3, 11)")
			suite.Require().NoError(err)
			suite.Require().NoError(tx.Commit())
			end, err := mysql.GetSelfBinlogCoordinates(version, suite.db, false)
			suite.Require().NoError(err)

			migration := newTestMigrationContext()
			defer migration.CancelContext()
			migration.ApplierConnectionConfig = config
			migration.InspectorConnectionConfig = config
			suite.Require().NoError(migration.SetConnectionConfig("innodb"))
			migration.PanicOnWarnings = false
			migration.CountTableRows = true
			migration.Checkpoint = true
			migration.SetDMLBatchSize(4)
			columns := sql.NewColumnList([]string{"id", "value"})
			migration.OriginalTableColumns = columns
			migration.SharedColumns = columns
			migration.MappedSharedColumns = columns
			key := sql.NewColumnList([]string{"id"})
			key.GetColumn("id").MySQLType = "int"
			migration.UniqueKey = &sql.UniqueKey{Name: "PRIMARY", NameInGhostTable: "PRIMARY", Columns: *key}

			migrator := NewMigrator(migration, "test")
			applier := NewApplier(migration)
			migrator.applier = applier
			suite.Require().NoError(applier.InitDBConnections())
			defer applier.Teardown()
			suite.Require().NoError(applier.prepareQueries())
			suite.Require().NoError(applier.CreateCheckpointTable())
			defer func() { suite.Require().NoError(applier.DropCheckpointTable()) }()
			bound := sql.ToColumnValues([]any{int64(1)})
			_, err = applier.WriteCheckpoint(ctx, &Checkpoint{
				LastTrxCoords: start, IterationRangeMin: bound, IterationRangeMax: bound,
			})
			suite.Require().NoError(err)

			queueCheckpointTestEvents(suite.T(), ctx, migration, migrator, start, end)
			var batch []*binlog.BinlogDMLEvent
			for len(migrator.applyEventsQueue) > 0 {
				if event := <-migrator.applyEventsQueue; event.dmlEvent != nil {
					batch = append(batch, event.dmlEvent)
				}
			}
			suite.Require().Len(batch, 3)
			suite.Require().Equal(binlog.UpdateDML, batch[0].DML)
			conn, err := applier.db.Conn(ctx)
			suite.Require().NoError(err)
			defer conn.Close()
			applyCtx, cancelApply := context.WithCancel(ctx)
			defer cancelApply()
			apply := &cutOverApply{ctx: applyCtx, conn: conn}
			original := execCutOverCommit
			defer func() { execCutOverCommit = original }()
			execCutOverCommit = func(ctx context.Context, conn *gosql.Conn) error {
				_, err := conn.ExecContext(ctx, test.commitSQL)
				if err != nil {
					return err
				}
				return io.ErrUnexpectedEOF
			}
			err = applier.applyDMLEventQueries(applyCtx, conn, batch, apply)
			suite.Require().ErrorIs(err, errCutOverApplyCommitUnknown)
			suite.Require().ErrorIs(err, io.ErrUnexpectedEOF)
			suite.Require().Equal(binlog.UpdateDML, batch[0].DML)
			suite.Require().Zero(atomic.LoadInt64(&migration.TotalDMLEventsApplied))
			suite.Require().Zero(atomic.LoadInt64(&migration.RowsDeltaEstimate))

			rowAtOldKey := func() (int, string) {
				var value int
				var nonce string
				suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT value, nonce FROM "+getTestGhostTableName()+" WHERE id = 1").Scan(&value, &nonce))
				return value, nonce
			}
			value, nonce := rowAtOldKey()
			if test.committed {
				suite.Require().Equal(9, value)
			} else {
				suite.Require().Equal(7, value)
			}

			if test.checkpoint {
				saved, err := applier.ReadLastCheckpoint()
				suite.Require().NoError(err)
				suite.Require().True(saved.LastTrxCoords.Equals(start))
				queueCheckpointTestEvents(suite.T(), ctx, migration, migrator, saved.LastTrxCoords, end)
				suite.Require().NoError(migrator.onApplyEventStruct(<-migrator.applyEventsQueue))
				suite.Require().True(applier.AppliedTransactionCoordinates.Equals(end))
			} else {
				suite.Require().NoError(applier.ApplyDMLEventQueries(batch))
			}
			value, replayNonce := rowAtOldKey()
			suite.Require().Equal(9, value)
			suite.Require().Equal(int64(3), atomic.LoadInt64(&migration.TotalDMLEventsApplied))
			if test.committed {
				suite.Require().NotEqual(nonce, replayNonce, "replay recreated a row that had already committed")
				suite.Require().Zero(atomic.LoadInt64(&migration.RowsDeltaEstimate), "replay missed the committed row-count change")
			} else {
				suite.Require().Equal(int64(2), atomic.LoadInt64(&migration.RowsDeltaEstimate))
			}
		})
	}
}
