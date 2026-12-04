package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/mysql"
	"github.com/github/gh-ost/go/sql"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// This driver rejects unexpected statements, especially BEGIN after LOCK. It
// also exposes per-statement affected rows, as the real MySQL fast path does.
type singleSessionStep struct {
	contains string
	err      error
	affected []int64
	warnings [][][]driver.Value
	columns  []string
	check    func(context.Context, []driver.NamedValue)
}
type singleSessionDriver struct {
	t      *testing.T
	steps  []singleSessionStep
	closed bool
}

func (d *singleSessionDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *singleSessionDriver) Driver() driver.Driver                        { return d }
func (d *singleSessionDriver) Open(string) (driver.Conn, error)             { return d, nil }
func (d *singleSessionDriver) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (d *singleSessionDriver) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected BEGIN releases table locks")
}
func (d *singleSessionDriver) Close() error                             { d.closed = true; return nil }
func (d *singleSessionDriver) CheckNamedValue(*driver.NamedValue) error { return nil }
func (d *singleSessionDriver) step(ctx context.Context, q string, args []driver.NamedValue) singleSessionStep {
	d.t.Helper()
	require.NotEmpty(d.t, d.steps, "unexpected SQL: %s", q)
	s := d.steps[0]
	d.steps = d.steps[1:]
	require.Contains(d.t, q, s.contains)
	if s.check != nil {
		s.check(ctx, args)
	}
	return s
}
func (d *singleSessionDriver) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	s := d.step(ctx, q, args)
	return singleSessionResult(s.affected), s.err
}
func (d *singleSessionDriver) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	s := d.step(ctx, q, args)
	return &singleSessionWarningRows{sets: s.warnings, columns: s.columns}, s.err
}

type singleSessionResult []int64

func (r singleSessionResult) LastInsertId() (int64, error) { return 0, nil }
func (r singleSessionResult) RowsAffected() (int64, error) { return 0, nil }
func (r singleSessionResult) AllLastInsertIds() []int64    { return make([]int64, len(r)) }
func (r singleSessionResult) AllRowsAffected() []int64     { return r }

type singleSessionWarningRows struct {
	sets    [][][]driver.Value
	row     int
	columns []string
}

func (r *singleSessionWarningRows) Columns() []string {
	if r.columns != nil {
		return r.columns
	}
	return []string{"Level", "Code", "Message"}
}
func (r *singleSessionWarningRows) Close() error { return nil }
func (r *singleSessionWarningRows) Next(dest []driver.Value) error {
	if len(r.sets) == 0 || r.row == len(r.sets[0]) {
		return io.EOF
	}
	copy(dest, r.sets[0][r.row])
	r.row++
	return nil
}
func (r *singleSessionWarningRows) HasNextResultSet() bool { return len(r.sets) > 1 }
func (r *singleSessionWarningRows) NextResultSet() error {
	if !r.HasNextResultSet() {
		return io.EOF
	}
	r.sets = r.sets[1:]
	r.row = 0
	return nil
}

func newSingleSessionTestOwner(t *testing.T, steps ...singleSessionStep) (*singleSessionCutOver, *singleSessionDriver) {
	t.Helper()
	d := &singleSessionDriver{t: t, steps: steps}
	db := gosql.OpenDB(d)
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	mctx := base.NewMigrationContext()
	mctx.DatabaseName = "testdb"
	mctx.OriginalTableName = "items"
	mctx.CountTableRows = true
	mctx.OriginalTableColumns = sql.NewColumnList([]string{"id", "val"})
	mctx.SharedColumns = mctx.OriginalTableColumns
	mctx.MappedSharedColumns = mctx.OriginalTableColumns
	mctx.UniqueKey = &sql.UniqueKey{Name: "PRIMARY", NameInGhostTable: "PRIMARY", Columns: *sql.NewColumnList([]string{"id"})}
	apl := NewApplier(mctx)
	require.NoError(t, apl.prepareQueries())
	owner := &singleSessionCutOver{applier: apl, db: db, conn: conn, connectionID: 42}
	t.Cleanup(func() { require.Empty(t, d.steps); require.True(t, d.closed, "physical owner must be discarded") })
	return owner, d
}
func singleSessionInsert(id int) *binlog.BinlogDMLEvent {
	return &binlog.BinlogDMLEvent{DML: binlog.InsertDML, NewColumnValues: sql.ToColumnValues([]interface{}{id, "value"})}
}

func TestSingleSessionCreatesTriggersOnOwnerAfterCommit(t *testing.T) {
	owner, _ := newSingleSessionTestOwner(t,
		singleSessionStep{contains: "LOCK /* gh-ost */ TABLES"},
		singleSessionStep{contains: "insert /* gh-ost", affected: []int64{1}},
		singleSessionStep{contains: "COMMIT"},
		singleSessionStep{contains: "create /* gh-ost */ trigger `audit_ght` AFTER INSERT on `testdb`.`_items_gho` for each row\n\t\tINSERT INTO audit VALUES (NEW.id)"},
		singleSessionStep{contains: "RENAME /* gh-ost */ TABLE"},
		singleSessionStep{contains: "UNLOCK TABLES"},
	)
	c := owner.applier.migrationContext
	c.IncludeTriggers, c.TriggerSuffix = true, "_ght"
	c.Triggers = []mysql.Trigger{{Name: "audit", Timing: "AFTER", Event: "INSERT", Statement: "INSERT INTO audit VALUES (NEW.id)"}}
	ctx := context.Background()
	require.NoError(t, owner.Lock(ctx))
	require.NoError(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1)}))
	// applier.db is nil: trigger DDL must use the lock owner, never the pool.
	require.Nil(t, owner.applier.db)
	require.NoError(t, owner.CreateTriggers(ctx))
	require.NoError(t, owner.Rename(ctx))
	require.NoError(t, owner.Close())
}

func TestSingleSessionTriggerCreationReturnsPartialFailure(t *testing.T) {
	failure := errors.New("second CREATE response lost")
	owner, _ := newSingleSessionTestOwner(t,
		singleSessionStep{contains: "create /* gh-ost */ trigger `first_ght`"},
		singleSessionStep{contains: "create /* gh-ost */ trigger `second_ght`", err: failure},
		singleSessionStep{contains: "ROLLBACK"},
		singleSessionStep{contains: "UNLOCK TABLES"},
	)
	c := owner.applier.migrationContext
	c.TriggerSuffix = "_ght"
	c.Triggers = []mysql.Trigger{{Name: "first"}, {Name: "second"}, {Name: "third"}}
	require.ErrorIs(t, owner.CreateTriggers(context.Background()), failure)
	require.False(t, owner.renamed)
	require.NoError(t, owner.Close())
}

func TestSingleSessionEmptyTriggersDoNotIssueDDL(t *testing.T) {
	owner, _ := newSingleSessionTestOwner(t,
		singleSessionStep{contains: "ROLLBACK"},
		singleSessionStep{contains: "UNLOCK TABLES"},
	)
	owner.applier.migrationContext.IncludeTriggers = true
	require.NoError(t, owner.CreateTriggers(context.Background()))
	require.NoError(t, owner.Close())
}

func TestSingleSessionBatchCommitBeforeCountersAndRename(t *testing.T) {
	var owner *singleSessionCutOver
	beforeCommit := func(context.Context, []driver.NamedValue) {
		require.Zero(t, owner.applier.migrationContext.TotalDMLEventsApplied)
		require.Zero(t, owner.applier.migrationContext.RowsDeltaEstimate)
	}
	owner, _ = newSingleSessionTestOwner(t,
		singleSessionStep{contains: "LOCK /* gh-ost */ TABLES `testdb`.`items` WRITE, `testdb`.`_items_gho` WRITE"},
		singleSessionStep{contains: "insert /* gh-ost", affected: []int64{1, 0}},
		singleSessionStep{contains: "COMMIT", check: beforeCommit},
		singleSessionStep{contains: "RENAME /* gh-ost */ TABLE `testdb`.`items` TO `testdb`.`_items_del`, `testdb`.`_items_gho` TO `testdb`.`items`"},
		singleSessionStep{contains: "UNLOCK TABLES"},
	)
	require.EqualValues(t, 42, owner.ConnectionID())
	ctx := context.Background()
	require.NoError(t, owner.Lock(ctx))
	require.NoError(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1), singleSessionInsert(2)}))
	require.EqualValues(t, 2, owner.applier.migrationContext.TotalDMLEventsApplied)
	require.EqualValues(t, 1, owner.applier.migrationContext.RowsDeltaEstimate)
	require.NoError(t, owner.Rename(ctx))
	require.NoError(t, owner.Close())
	require.NoError(t, owner.Close())
}

func TestSingleSessionCommitFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		name          string
		err           error
		indeterminate bool
	}{
		{"lost response", io.EOF, true},
		{"server rejection", &drivermysql.MySQLError{Number: 1205, Message: "timeout"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner, _ := newSingleSessionTestOwner(t,
				singleSessionStep{contains: "LOCK"}, singleSessionStep{contains: "insert", affected: []int64{1}},
				singleSessionStep{contains: "COMMIT", err: tc.err},
				singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"},
			)
			ctx := context.Background()
			require.NoError(t, owner.Lock(ctx))
			err := owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1)})
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.indeterminate, errors.Is(err, ErrSingleSessionIndeterminate))
			require.Contains(t, err.Error(), "commit")
			require.Zero(t, owner.applier.migrationContext.TotalDMLEventsApplied)
			require.Zero(t, owner.applier.migrationContext.RowsDeltaEstimate)
			require.NoError(t, owner.Close())
		})
	}
}

func TestSingleSessionRenameErrorKeepsCommittedCounters(t *testing.T) {
	for _, tc := range []struct {
		name          string
		err           error
		indeterminate bool
	}{
		{"lost response", io.EOF, true}, {"target exists", &drivermysql.MySQLError{Number: 1050, Message: "exists"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"}, singleSessionStep{contains: "insert", affected: []int64{1}},
				singleSessionStep{contains: "COMMIT"}, singleSessionStep{contains: "RENAME", err: tc.err}, singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
			ctx := context.Background()
			require.NoError(t, owner.Lock(ctx))
			require.NoError(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1)}))
			err := owner.Rename(ctx)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.indeterminate, errors.Is(err, ErrSingleSessionIndeterminate))
			require.EqualValues(t, 1, owner.applier.migrationContext.TotalDMLEventsApplied)
			require.NoError(t, owner.Close())
		})
	}
}

func TestSingleSessionFailedBatchRollbackFailureNeverUnlocks(t *testing.T) {
	dmlErr := &drivermysql.MySQLError{Number: 1264, Message: "out of range"}
	rollbackErr := errors.New("rollback response lost")
	owner, d := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"}, singleSessionStep{contains: "insert", err: dmlErr},
		singleSessionStep{contains: "ROLLBACK", err: rollbackErr})
	ctx := context.Background()
	require.NoError(t, owner.Lock(ctx))
	err := owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1)})
	require.ErrorIs(t, err, dmlErr)
	require.NotErrorIs(t, err, rollbackErr)
	var serverErr *drivermysql.MySQLError
	require.ErrorAs(t, err, &serverErr)
	require.Zero(t, owner.applier.migrationContext.TotalDMLEventsApplied)
	require.Zero(t, owner.applier.migrationContext.RowsDeltaEstimate)
	require.Len(t, d.steps, 1, "rollback belongs to Close")
	require.ErrorIs(t, owner.Close(), rollbackErr)
}

func TestSingleSessionCancelledCleanupUsesIndependentContext(t *testing.T) {
	checkCtx := func(ctx context.Context, _ []driver.NamedValue) {
		require.NoError(t, ctx.Err())
		_, ok := ctx.Deadline()
		require.True(t, ok)
	}
	owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"}, singleSessionStep{contains: "ROLLBACK", check: checkCtx}, singleSessionStep{contains: "UNLOCK", check: checkCtx})
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, owner.Lock(ctx))
	cancel()
	err := owner.Rename(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrSingleSessionIndeterminate)
	require.NoError(t, owner.Close())
}

func TestSingleSessionWarningCheckingRollsBackMiddleWarning(t *testing.T) {
	owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"},
		singleSessionStep{contains: "SHOW WARNINGS", warnings: [][][]driver.Value{{}, {{"Warning", int64(1265), "Data truncated"}}, {}}},
		singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
	owner.applier.migrationContext.PanicOnWarnings = true
	ctx := context.Background()
	require.NoError(t, owner.Lock(ctx))
	err := owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1), singleSessionInsert(2), singleSessionInsert(3)})
	require.ErrorContains(t, err, "statement 2 of 3")
	require.Zero(t, owner.applier.migrationContext.TotalDMLEventsApplied)
	require.NoError(t, owner.Close())
}

func TestSingleSessionWarningCheckingIgnoresMigrationKey(t *testing.T) {
	owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"},
		singleSessionStep{contains: "SHOW WARNINGS", warnings: [][][]driver.Value{{{"Warning", int64(1062), "Duplicate entry '1' for key '_items_gho.PRIMARY'"}}, {}}},
		singleSessionStep{contains: "COMMIT"}, singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
	owner.applier.migrationContext.PanicOnWarnings = true
	ctx := context.Background()
	require.NoError(t, owner.Lock(ctx))
	require.NoError(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1), singleSessionInsert(2)}))
	require.EqualValues(t, 2, owner.applier.migrationContext.TotalDMLEventsApplied)
	require.EqualValues(t, 2, owner.applier.migrationContext.RowsDeltaEstimate) // existing warning-path estimate
	require.NoError(t, owner.Close())
}

func TestSingleSessionDMLUsesUnaliasedLockedGhost(t *testing.T) {
	owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
	events := []*binlog.BinlogDMLEvent{
		singleSessionInsert(1),
		{DML: binlog.DeleteDML, WhereColumnValues: sql.ToColumnValues([]interface{}{1, "value"})},
		{DML: binlog.UpdateDML, WhereColumnValues: sql.ToColumnValues([]interface{}{1, "value"}), NewColumnValues: sql.ToColumnValues([]interface{}{1, "changed"})},
		{DML: binlog.UpdateDML, WhereColumnValues: sql.ToColumnValues([]interface{}{1, "value"}), NewColumnValues: sql.ToColumnValues([]interface{}{2, "changed"})},
	}
	for _, event := range events {
		for _, result := range owner.applier.buildDMLEventQuery(event) {
			require.NoError(t, result.err)
			require.Contains(t, result.query, "`testdb`.`_items_gho`")
			require.NotContains(t, strings.ToLower(result.query), " as ")
		}
	}
	require.NoError(t, owner.Close())
}

func TestSingleSessionLaterBatchFailureKeepsEarlierCounters(t *testing.T) {
	failure := errors.New("second batch failed")
	owner, _ := newSingleSessionTestOwner(t,
		singleSessionStep{contains: "LOCK"},
		singleSessionStep{contains: "insert", affected: []int64{1}},
		singleSessionStep{contains: "COMMIT"},
		singleSessionStep{contains: "insert", err: failure},
		singleSessionStep{contains: "ROLLBACK"},
		singleSessionStep{contains: "UNLOCK"})
	ctx := context.Background()
	require.NoError(t, owner.Lock(ctx))
	require.NoError(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1)}))
	require.ErrorIs(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(2)}), failure)
	require.EqualValues(t, 1, owner.applier.migrationContext.TotalDMLEventsApplied)
	require.EqualValues(t, 1, owner.applier.migrationContext.RowsDeltaEstimate)
	require.NoError(t, owner.Close())
}

func TestSingleSessionCancelledBeforeCommitRollsBack(t *testing.T) {
	owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"},
		singleSessionStep{contains: "insert", affected: []int64{1}},
		singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	owner.applier.singleSessionHooks = &singleSessionApplierHooks{beforeCommit: func(context.Context, *gosql.Conn) error {
		cancel()
		return nil
	}}
	require.NoError(t, owner.Lock(ctx))
	err := owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{singleSessionInsert(1)})
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrSingleSessionIndeterminate)
	require.Zero(t, owner.applier.migrationContext.TotalDMLEventsApplied)
	require.NoError(t, owner.Close())
}

func TestSingleSessionLockAndBuildErrors(t *testing.T) {
	t.Run("lock", func(t *testing.T) {
		failure := &drivermysql.MySQLError{Number: 1205, Message: "lock wait timeout"}
		owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK", err: failure}, singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
		require.ErrorIs(t, owner.Lock(context.Background()), failure)
		require.NoError(t, owner.Close())
	})
	t.Run("build", func(t *testing.T) {
		owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "LOCK"}, singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK"})
		ctx := context.Background()
		require.NoError(t, owner.Lock(ctx))
		require.NoError(t, owner.ApplyDMLEventQueries(ctx, nil))
		require.ErrorContains(t, owner.ApplyDMLEventQueries(ctx, []*binlog.BinlogDMLEvent{{DML: binlog.InsertDML, NewColumnValues: sql.ToColumnValues([]interface{}{1})}}), "args count differs")
		require.Zero(t, owner.applier.migrationContext.TotalDMLEventsApplied)
		require.NoError(t, owner.Close())
	})
}

func TestSingleSessionCleanupFailureVisible(t *testing.T) {
	cleanupErr := errors.New("unlock failed")
	owner, _ := newSingleSessionTestOwner(t, singleSessionStep{contains: "ROLLBACK"}, singleSessionStep{contains: "UNLOCK", err: cleanupErr})
	require.ErrorIs(t, owner.Close(), cleanupErr)
	require.NoError(t, owner.Close())
}
