/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"crypto/sha1"
	gosql "database/sql"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/metrics"
	"github.com/github/gh-ost/go/sql"

	"context"
	"database/sql/driver"

	"errors"
	"sync"

	"github.com/github/gh-ost/go/mysql"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/openark/golib/sqlutils"
)

const (
	GhostChangelogTableComment = "gh-ost changelog"
	atomicCutOverMagicHint     = "ghost-cut-over-sentry"
)

// ErrNoCheckpointFound is returned when an empty checkpoint table is queried.
var ErrNoCheckpointFound = errors.New("no checkpoint found in _ghk table")

// Timings for handing the atomic cut-over lock over to the RENAME session. They are
// variables so that tests can shorten them; tests that do must restore them and must not
// run in parallel.
var (
	// renameMetadataLockMinPollInterval and renameMetadataLockMaxPollInterval bound the pause
	// between two checks for the RENAME's pending metadata lock on the original table. The
	// pause starts short, because the RENAME usually reaches the original table within
	// milliseconds of the magic table being dropped, and doubles up to the maximum.
	renameMetadataLockMinPollInterval = 10 * time.Millisecond
	renameMetadataLockMaxPollInterval = 50 * time.Millisecond
	// processListScanMinPollInterval and processListScanMaxPollInterval bound the pause between
	// two checks that scan information_schema.processlist; see processListScanPause.
	processListScanMinPollInterval = 100 * time.Millisecond
	processListScanMaxPollInterval = time.Second
	// renameMetadataLockQueryTimeout caps a single performance_schema check, so that one
	// slow query on an overloaded server cannot keep the original table locked for long.
	renameMetadataLockQueryTimeout = 500 * time.Millisecond
	// renameHandoffMinWait is how long to look for the RENAME on the original table after
	// the magic table is dropped, even when the handoff deadline has already passed: the
	// RENAME needs a moment to move on from the magic table to the original table.
	renameHandoffMinWait = 100 * time.Millisecond
	// killedRenameGracePeriod is how long to wait for the server to confirm that a killed
	// RENAME session is gone before releasing the cut-over lock anyway.
	killedRenameGracePeriod = 2 * time.Second
	// reserveKillConnTimeout bounds reserving the connection that the lock session kills the
	// RENAME on. No lock is held meanwhile; past it, the attempt fails and is retried.
	reserveKillConnTimeout = 10 * time.Second
	// metadataLockAccessCheckTimeout bounds checking, before the row copy, that the cut-over's
	// metadata lock check can run (see CheckMetadataLockAccess). No lock is held meanwhile.
	metadataLockAccessCheckTimeout = 5 * time.Second
	// reserveAtomicCutOverConnsTimeout bounds reserving the connections for a cut-over
	// attempt. No lock is held meanwhile; past it, the attempt fails and is retried.
	reserveAtomicCutOverConnsTimeout = 10 * time.Second
)

// execKill runs a KILL statement on conn. Tests replace it to simulate a server that stops
// answering.
var execKill = func(ctx context.Context, conn *gosql.Conn, query string) error {
	_, err := conn.ExecContext(ctx, query)
	return err
}

// AtomicCutOverConns are the connections an atomic cut-over attempt uses while the original
// table is locked: the lock, RENAME, marker and checks, and binlog apply. They are
// reserved before the table is locked to avoid logging in or waiting on the shared pool
// while writes are blocked. The lock session reserves a separate kill connection.
type AtomicCutOverConns struct {
	Lock   *gosql.Conn
	Rename *gosql.Conn
	Checks *gosql.Conn
	Apply  *gosql.Conn
	// restores undo the changes to each reserved session.
	restores []func(context.Context)
}

// Release restores the sessions before returning them to the pool. The lock and
// RENAME goroutines and the apply worker must have finished with them first.
func (c *AtomicCutOverConns) Release() {
	// The reservation context has ended by now.
	c.release(context.Background())
}

func (c *AtomicCutOverConns) release(ctx context.Context) {
	// Cleanup must still run after a reservation timeout or cancellation.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	for _, restore := range c.restores {
		restore(ctx)
	}
	for _, conn := range []*gosql.Conn{c.Lock, c.Rename, c.Checks, c.Apply} {
		if conn != nil {
			_ = conn.Close()
		}
	}
}

// Refresh checks that the reserved RENAME, check, and apply sessions are still alive, right before the
// table is locked. They have waited, idle, since they were reserved, possibly through a slow
// creation of the magic table and login of the kill connection. Checking them also restarts
// their idle timers, so that from then on their idle timeout only has to cover the lock
// phase (see reservedSessionIdleTimeoutSeconds).
func (c *AtomicCutOverConns) Refresh(ctx context.Context) error {
	for _, conn := range []*gosql.Conn{c.Rename, c.Checks, c.Apply} {
		if err := conn.PingContext(ctx); err != nil {
			return fmt.Errorf("a reserved cut-over connection was lost before locking the table: %w", err)
		}
	}
	return nil
}

// reservedSessionIdleTimeoutSeconds is how long the server must keep a reserved cut-over
// session while it waits, idle, from right before the table is locked (see Refresh) until its
// last use: for the kill connection, through LOCK TABLES (up to twice the lock timeout), the
// binlog drain, the wait for the RENAME and the handoff (up to the lock timeout each), with
// room to spare.
func (apl *Applier) reservedSessionIdleTimeoutSeconds() int64 {
	return 10 * apl.migrationContext.CutOverLockTimeoutSeconds
}

// keepIdleSessionAlive makes sure that the server keeps conn's session for at least minSeconds
// of idleness: it raises the session's wait_timeout when it is lower. It returns a function
// that restores the previous wait_timeout before conn goes back to its pool. If restoration
// fails, the session is discarded.
func keepIdleSessionAlive(ctx context.Context, conn *gosql.Conn, minSeconds int64) (restore func(context.Context), err error) {
	var waitTimeout int64
	if err := conn.QueryRowContext(ctx, `select /* gh-ost */ @@session.wait_timeout`).Scan(&waitTimeout); err != nil {
		return nil, err
	}
	if waitTimeout >= minSeconds {
		return func(context.Context) {}, nil
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`set /* gh-ost */ session wait_timeout:=%d`, minSeconds)); err != nil {
		return nil, err
	}
	return func(ctx context.Context) {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`set /* gh-ost */ session wait_timeout:=%d`, waitTimeout)); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}, nil
}

// rowQuerier is what cut-over checks need from a connection: *sql.DB and *sql.Conn have it.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *gosql.Row
}

// notFoundError is returned by a cut-over check that ran, but did not find what it looked for.
type notFoundError struct{ what string }

func (e notFoundError) Error() string { return "cannot find " + e.what }

// isRetryableCheckError reports whether a cut-over check that failed with err can succeed when
// repeated on the same connection: it ran but found nothing yet, or the server returned an
// error, e.g. on reaching MAX_EXECUTION_TIME, other than refusing it for lack of privileges,
// which repeating does not change. Any other failure means that the client gave up on the
// query, or that the connection is broken: the driver then closes the connection, and a
// reserved connection is not replaced, so no later check on it can succeed.
func isRetryableCheckError(err error) bool {
	var notFound notFoundError
	var mysqlErr *drivermysql.MySQLError
	return errors.As(err, &notFound) || (errors.As(err, &mysqlErr) && !isAccessDeniedError(err))
}

// isAccessDeniedError reports whether the server refused a query for lack of privileges.
func isAccessDeniedError(err error) bool {
	var mysqlErr *drivermysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	switch mysqlErr.Number {
	case 1044, // ER_DBACCESS_DENIED_ERROR
		1142, // ER_TABLEACCESS_DENIED_ERROR
		1143, // ER_COLUMNACCESS_DENIED_ERROR
		1227: // ER_SPECIFIC_ACCESS_DENIED_ERROR
		return true
	}
	return false
}

// ErrCutOverRenameNotStopped means that a cut-over attempt released the lock on the original
// table without knowing whether the RENAME could still run, because it could not confirm that
// the RENAME was killed. Writes may then have reached the original table before the RENAME
// swapped it with the ghost table, and be missing from the new table. Neither this attempt
// nor another can tell, so the migration stops.
var ErrCutOverRenameNotStopped = errors.New("released the cut-over lock without confirming that the RENAME was stopped")

// AtomicCutOverRenameHandoff tells the session holding the atomic cut-over lock that it may
// release the lock, once it has made sure the RENAME takes the original table before any
// queued DML, or cannot run at all.
type AtomicCutOverRenameHandoff struct {
	// Abort means the cut-over attempt has failed, so the RENAME must not run: it is killed
	// without checking whether it could take the original table. Deadline is then ignored.
	Abort bool
	// Deadline is when to stop waiting for the RENAME to queue on the original table, and to
	// kill it instead. It is the earliest moment the RENAME can time out on the magic table,
	// not the moment it fails on its own: MySQL applies lock_wait_timeout to each metadata
	// lock separately, so once the magic table is dropped the RENAME waits on the ghost and
	// original tables with fresh timeouts. A Deadline in the past means: look for the RENAME
	// on the original table for renameHandoffMinWait, then kill it.
	Deadline time.Time
}

// atomicCutOverRename tracks the RENAME session of an atomic cut-over. AtomicCutoverRename
// reports on it, and the session holding the cut-over lock reads it to decide when it is
// safe to release the lock.
type atomicCutOverRename struct {
	sessionId atomic.Int64
	// returned is closed once the RENAME statement has returned to gh-ost. issued and err
	// say how; they are set before returned is closed.
	returned chan struct{}
	issued   bool
	err      error
	// lockSessionDone is closed once the lock session can no longer KILL the RENAME session.
	lockSessionDone     chan struct{}
	lockSessionDoneOnce sync.Once
	// discard is set when a KILL of the RENAME session may still arrive after the lock session
	// is done; see discardSession.
	discard atomic.Bool
}

func newAtomicCutOverRename() *atomicCutOverRename {
	return &atomicCutOverRename{
		returned:        make(chan struct{}),
		lockSessionDone: make(chan struct{}),
	}
}

// SessionId returns the connection id of the RENAME session, or 0 until it is known.
func (r *atomicCutOverRename) SessionId() int64 {
	return r.sessionId.Load()
}

// Returned is closed once the RENAME statement has returned, successfully or not.
func (r *atomicCutOverRename) Returned() <-chan struct{} {
	return r.returned
}

func (r *atomicCutOverRename) hasReturned() bool {
	select {
	case <-r.returned:
		return true
	default:
		return false
	}
}

// endedOnServer reports, once the RENAME has returned, whether it is known to have ended on
// the server: it was never issued, it succeeded, or the server returned an error. After a
// client-side failure, such as a read timeout (--mysql-timeout) or a broken connection, the
// statement may still be waiting for its locks on the server, and still swaps the tables
// once it gets them: MySQL does not notice that the client is gone meanwhile.
func (r *atomicCutOverRename) endedOnServer() bool {
	var mysqlErr *drivermysql.MySQLError
	return !r.issued || r.err == nil || errors.As(r.err, &mysqlErr)
}

func (r *atomicCutOverRename) finish(issued bool, err error) {
	r.issued = issued
	r.err = err
	close(r.returned)
}

// releaseSession lets AtomicCutoverRename give its connection back to the pool. The lock
// session calls it once it can no longer KILL the RENAME session.
func (r *atomicCutOverRename) releaseSession() {
	r.lockSessionDoneOnce.Do(func() { close(r.lockSessionDone) })
}

// discardSession makes AtomicCutoverRename close its connection rather than give it back to
// the pool. The lock session calls it when a KILL timed out after it may have been sent: it
// may still arrive later, and must not reach a session that the pool handed to other work.
func (r *atomicCutOverRename) discardSession() {
	r.discard.Store(true)
}

type dmlBuildResult struct {
	query     string
	args      []interface{}
	rowsDelta int64
	err       error
}

func newDmlBuildResult(query string, args []interface{}, rowsDelta int64, err error) *dmlBuildResult {
	return &dmlBuildResult{
		query:     query,
		args:      args,
		rowsDelta: rowsDelta,
		err:       err,
	}
}

func newDmlBuildResultError(err error) *dmlBuildResult {
	return &dmlBuildResult{
		err: err,
	}
}

// Applier connects and writes the applier-server, which is the server where migration
// happens. This is typically the master, but could be a replica when `--test-on-replica` or
// `--execute-on-replica` are given.
// Applier is the one to actually write row data and apply binlog events onto the ghost table.
// It is where the ghost & changelog tables get created. It is where the cut-over phase happens.
type Applier struct {
	connectionConfig  *mysql.ConnectionConfig
	db                *gosql.DB
	singletonDB       *gosql.DB
	migrationContext  *base.MigrationContext
	finishedMigrating int64
	name              string

	CurrentCoordinatesMutex       sync.Mutex
	CurrentCoordinates            mysql.BinlogCoordinates
	AppliedTransactionCoordinates mysql.BinlogCoordinates

	LastIterationRangeMutex     sync.Mutex
	LastIterationRangeMinValues *sql.ColumnValues
	LastIterationRangeMaxValues *sql.ColumnValues

	dmlDeleteQueryBuilder        *sql.DMLDeleteQueryBuilder
	dmlInsertQueryBuilder        *sql.DMLInsertQueryBuilder
	dmlUpdateQueryBuilder        *sql.DMLUpdateQueryBuilder
	checkpointInsertQueryBuilder *sql.CheckpointInsertQueryBuilder

	migrationLockConn *gosql.Conn
	migrationLockDB   *gosql.DB
	migrationLockName string
	migrationLockStop chan struct{}
	migrationLockDone chan struct{}

	// killDB is the pool that the cut-over lock session reserves its kill connection from;
	// see reserveKillConn.
	killDB *gosql.DB

	// processListFromThreads is whether ExpectProcess can use performance_schema.threads, and
	// processListIndexed whether it looks sessions up there by an index; see
	// DetectProcessListSource.
	processListFromThreads atomic.Bool
	processListIndexed     atomic.Bool

	// The apply connection has its own pool so batch session settings stay with it.
	cutOverDB      *gosql.DB
	cutOverApplyDB *gosql.DB
}

func NewApplier(migrationContext *base.MigrationContext) *Applier {
	return &Applier{
		connectionConfig:  migrationContext.ApplierConnectionConfig,
		migrationContext:  migrationContext,
		finishedMigrating: 0,
		name:              "applier",
	}
}

// compileMigrationKeyWarningRegex compiles a regex pattern that matches duplicate key warnings
// for the migration's unique key. Duplicate warnings are formatted differently across MySQL versions,
// hence the optional table name prefix. Metacharacters in table/index names are escaped to avoid
// regex syntax errors.
func (apl *Applier) compileMigrationKeyWarningRegex() (*regexp.Regexp, error) {
	escapedTable := regexp.QuoteMeta(apl.migrationContext.GetGhostTableName())
	escapedKey := regexp.QuoteMeta(apl.migrationContext.UniqueKey.NameInGhostTable)
	migrationUniqueKeyPattern := fmt.Sprintf(`for key '(%s\.)?%s'`, escapedTable, escapedKey)
	migrationKeyRegex, err := regexp.Compile(migrationUniqueKeyPattern)
	if err != nil {
		return nil, fmt.Errorf("failed to compile migration key pattern: %w", err)
	}
	return migrationKeyRegex, nil
}

func (apl *Applier) InitDBConnections() (err error) {
	applierUri := apl.connectionConfig.GetDBUri(apl.migrationContext.DatabaseName)
	uriWithMulti := fmt.Sprintf("%s&multiStatements=true", applierUri)
	if apl.db, _, err = mysql.GetDB(apl.migrationContext.Uuid, uriWithMulti); err != nil {
		return err
	}
	singletonApplierUri := fmt.Sprintf("%s&timeout=0", applierUri)
	if apl.singletonDB, _, err = mysql.GetDB(apl.migrationContext.Uuid, singletonApplierUri); err != nil {
		return err
	}
	apl.singletonDB.SetMaxOpenConns(1)
	// Opening a pool connects nothing yet; see reserveKillConn.
	if apl.killDB, err = mysql.OpenDB(applierUri); err != nil {
		return err
	}
	apl.killDB.SetMaxOpenConns(1)
	apl.killDB.SetMaxIdleConns(1)
	version, err := base.ValidateConnection(apl.db, apl.connectionConfig, apl.migrationContext, apl.name)
	if err != nil {
		return err
	}
	if _, err := base.ValidateConnection(apl.singletonDB, apl.connectionConfig, apl.migrationContext, apl.name); err != nil {
		return err
	}
	apl.migrationContext.ApplierMySQLVersion = version
	if err := apl.validateAndReadGlobalVariables(); err != nil {
		return err
	}
	if !apl.migrationContext.AliyunRDS && !apl.migrationContext.GoogleCloudPlatform && !apl.migrationContext.AzureMySQL {
		if impliedKey, err := mysql.GetInstanceKey(apl.db); err != nil {
			return err
		} else {
			apl.connectionConfig.ImpliedKey = impliedKey
		}
	}
	if err := apl.readTableColumns(); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Applier initiated on %+v, version %+v", apl.connectionConfig.ImpliedKey, apl.migrationContext.ApplierMySQLVersion)
	return nil
}

// buildMigrationLockName returns a deterministic MySQL user-level lock name
// for the given database and table, hashed if longer than MySQL's 64-char limit.
func buildMigrationLockName(db, table string) string {
	name := fmt.Sprintf("gh-ost::%s.%s", db, table)
	if len(name) <= 64 {
		return name
	}
	sum := sha1.Sum([]byte(name))
	return "gh-ost::" + hex.EncodeToString(sum[:])
}

// AcquireMigrationLock takes a user-level lock on a pinned connection,
// preventing two gh-ost processes from migrating the same table concurrently
// on the same MySQL server.
func (apl *Applier) AcquireMigrationLock(ctx context.Context) error {
	lockName := buildMigrationLockName(apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName)

	// Use a dedicated *sql.DB so the pinned connection does not consume a
	// slot in apl.db's small pool (mysql.MaxDBPoolConnections).
	lockURI := apl.connectionConfig.GetDBUri(apl.migrationContext.DatabaseName)
	lockDB, err := mysql.OpenDB(lockURI)
	if err != nil {
		return fmt.Errorf("failed to open migration lock DB: %w", err)
	}
	lockDB.SetMaxOpenConns(1)
	lockDB.SetMaxIdleConns(1)

	conn, err := lockDB.Conn(ctx)
	if err != nil {
		lockDB.Close()
		return fmt.Errorf("failed to obtain pinned connection for migration lock: %w", err)
	}

	var lockResult gosql.NullInt64
	if err := conn.QueryRowContext(ctx, `select /* gh-ost */ get_lock(?, 0)`, lockName).Scan(&lockResult); err != nil {
		conn.Close()
		lockDB.Close()
		return fmt.Errorf("failed to execute GET_LOCK for migration lock %s: %w", lockName, err)
	}

	if !lockResult.Valid {
		conn.Close()
		lockDB.Close()
		return fmt.Errorf("GET_LOCK returned NULL while acquiring migration lock %s", lockName)
	}

	if lockResult.Int64 != 1 {
		var holderID gosql.NullInt64
		_ = conn.QueryRowContext(ctx, `select /* gh-ost */ is_used_lock(?)`, lockName).Scan(&holderID)
		conn.Close()
		lockDB.Close()
		if holderID.Valid {
			return fmt.Errorf("another gh-ost process is already migrating `%s`.`%s`: migration lock %s held by connection id %d",
				apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName, lockName, holderID.Int64)
		}
		return fmt.Errorf("another gh-ost process is already migrating `%s`.`%s`: migration lock %s is held",
			apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName, lockName)
	}

	apl.migrationLockConn = conn
	apl.migrationLockDB = lockDB
	apl.migrationLockName = lockName
	apl.migrationLockStop = make(chan struct{})
	apl.migrationLockDone = make(chan struct{})
	go apl.keepMigrationLockAlive(ctx)
	apl.migrationContext.Log.Infof("Acquired migration lock %s", lockName)
	return nil
}

// keepMigrationLockAlive pings the pinned migration-lock connection. If the
// ping fails the lock is considered lost and the migration is aborted via
// PanicAbort.
func (apl *Applier) keepMigrationLockAlive(ctx context.Context) {
	defer close(apl.migrationLockDone)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-apl.migrationLockStop:
			return
		case <-ticker.C:
		}
		if err := apl.pingMigrationLockConn(ctx); err != nil {
			// Shutdown may have started mid-ping; don't abort if so.
			select {
			case <-apl.migrationLockStop:
				return
			default:
			}
			if ctx.Err() != nil {
				return
			}
			_ = base.SendWithContext(ctx, apl.migrationContext.PanicAbort,
				fmt.Errorf("migration lock %s connection lost: %w", apl.migrationLockName, err))
			return
		}
	}
}

// pingMigrationLockConn pings the pinned connection with a bounded timeout
// and propagates migrationLockStop as an early cancel so a teardown can
// interrupt a stuck ping.
func (apl *Applier) pingMigrationLockConn(parent context.Context) error {
	pingCtx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-apl.migrationLockStop:
			cancel()
		case <-done:
		}
	}()
	return apl.migrationLockConn.PingContext(pingCtx)
}

// releaseMigrationLock stops the keepalive goroutine, releases the user-level
// lock and closes the dedicated lock DB. Safe to call when no lock is held.
func (apl *Applier) releaseMigrationLock() {
	if apl.migrationLockConn == nil {
		return
	}
	// Stop keepalive before touching the pinned connection.
	close(apl.migrationLockStop)
	<-apl.migrationLockDone
	releaseCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := apl.migrationLockConn.ExecContext(releaseCtx, `select /* gh-ost */ release_lock(?)`, apl.migrationLockName); err != nil {
		apl.migrationContext.Log.Warningf("failed to release migration lock %s: %v", apl.migrationLockName, err)
	}
	if err := apl.migrationLockConn.Close(); err != nil {
		apl.migrationContext.Log.Warningf("failed to close migration lock connection: %v", err)
	}
	if apl.migrationLockDB != nil {
		apl.migrationLockDB.Close()
		apl.migrationLockDB = nil
	}
	apl.migrationLockConn = nil
}

func (apl *Applier) prepareQueries() (err error) {
	if apl.dmlDeleteQueryBuilder, err = sql.NewDMLDeleteQueryBuilder(
		apl.migrationContext.DatabaseName,
		apl.migrationContext.GetGhostTableName(),
		apl.migrationContext.OriginalTableColumns,
		&apl.migrationContext.UniqueKey.Columns,
	); err != nil {
		return err
	}
	if apl.dmlInsertQueryBuilder, err = sql.NewDMLInsertQueryBuilder(
		apl.migrationContext.DatabaseName,
		apl.migrationContext.GetGhostTableName(),
		apl.migrationContext.OriginalTableColumns,
		apl.migrationContext.SharedColumns,
		apl.migrationContext.MappedSharedColumns,
	); err != nil {
		return err
	}
	if apl.dmlUpdateQueryBuilder, err = sql.NewDMLUpdateQueryBuilder(
		apl.migrationContext.DatabaseName,
		apl.migrationContext.GetGhostTableName(),
		apl.migrationContext.OriginalTableColumns,
		apl.migrationContext.SharedColumns,
		apl.migrationContext.MappedSharedColumns,
		&apl.migrationContext.UniqueKey.Columns,
	); err != nil {
		return err
	}
	if apl.migrationContext.Checkpoint {
		if apl.checkpointInsertQueryBuilder, err = sql.NewCheckpointQueryBuilder(
			apl.migrationContext.DatabaseName,
			apl.migrationContext.GetCheckpointTableName(),
			&apl.migrationContext.UniqueKey.Columns,
		); err != nil {
			return err
		}
	}
	return nil
}

// validateAndReadGlobalVariables potentially reads server global variables, such as the time_zone and wait_timeout.
func (apl *Applier) validateAndReadGlobalVariables() error {
	query := `select /* gh-ost */ @@global.time_zone, @@global.wait_timeout`
	if err := apl.db.QueryRow(query).Scan(
		&apl.migrationContext.ApplierTimeZone,
		&apl.migrationContext.ApplierWaitTimeout,
	); err != nil {
		return err
	}

	apl.migrationContext.Log.Infof("will use time_zone='%s' on applier", apl.migrationContext.ApplierTimeZone)
	return nil
}

// generateSqlModeQuery return a `sql_mode = ...` query, to be wrapped with a `set session` or `set global`,
// based on gh-ost configuration:
// - User may skip strict mode
// - User may allow zero dats or zero in dates
func (apl *Applier) generateSqlModeQuery() string {
	sqlModeAddendum := []string{`NO_AUTO_VALUE_ON_ZERO`}
	if !apl.migrationContext.SkipStrictMode {
		sqlModeAddendum = append(sqlModeAddendum, `STRICT_ALL_TABLES`)
	}
	sqlModeQuery := fmt.Sprintf("CONCAT(@@session.sql_mode, ',%s')", strings.Join(sqlModeAddendum, ","))
	if apl.migrationContext.AllowZeroInDate {
		sqlModeQuery = fmt.Sprintf("REPLACE(REPLACE(%s, 'NO_ZERO_IN_DATE', ''), 'NO_ZERO_DATE', '')", sqlModeQuery)
	}

	return fmt.Sprintf("sql_mode = %s", sqlModeQuery)
}

// generateInstantDDLQuery returns the SQL for this ALTER operation
// with an INSTANT assertion (requires MySQL 8.0+)
func (apl *Applier) generateInstantDDLQuery() string {
	return fmt.Sprintf(`ALTER /* gh-ost */ TABLE %s.%s %s, ALGORITHM=INSTANT`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		apl.migrationContext.AlterStatementOptions,
	)
}

// readTableColumns reads table columns on applier
func (apl *Applier) readTableColumns() (err error) {
	apl.migrationContext.Log.Infof("Examining table structure on applier")
	apl.migrationContext.OriginalTableColumnsOnApplier, _, err = mysql.GetTableColumns(apl.db, apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName)
	if err != nil {
		return err
	}
	return nil
}

// showTableStatus returns the output of `show table status like '...'` command
func (apl *Applier) showTableStatus(tableName string) (rowMap sqlutils.RowMap) {
	query := fmt.Sprintf(`show /* gh-ost */ table status from %s like '%s'`, sql.EscapeName(apl.migrationContext.DatabaseName), tableName)
	sqlutils.QueryRowsMap(apl.db, query, func(m sqlutils.RowMap) error {
		rowMap = m
		return nil
	})
	return rowMap
}

// tableExists checks if a given table exists in database
func (apl *Applier) tableExists(tableName string) (tableFound bool) {
	m := apl.showTableStatus(tableName)
	return (m != nil)
}

// ValidateOrDropExistingTables verifies ghost and changelog tables do not exist,
// or attempts to drop them if instructed to.
func (apl *Applier) ValidateOrDropExistingTables() error {
	if apl.migrationContext.InitiallyDropGhostTable {
		if err := apl.DropGhostTable(); err != nil {
			return err
		}
	}
	if apl.tableExists(apl.migrationContext.GetGhostTableName()) {
		return fmt.Errorf("table %s already exists. Panicking. Use --initially-drop-ghost-table to force dropping it, though I really prefer that you drop it or rename it away", sql.EscapeName(apl.migrationContext.GetGhostTableName()))
	}
	if apl.migrationContext.InitiallyDropOldTable {
		if err := apl.DropOldTable(); err != nil {
			return err
		}
	}
	if len(apl.migrationContext.GetOldTableName()) > mysql.MaxTableNameLength {
		apl.migrationContext.Log.Fatalf("--timestamp-old-table defined, but resulting table name (%s) is too long (only %d characters allowed)", apl.migrationContext.GetOldTableName(), mysql.MaxTableNameLength)
	}

	if apl.tableExists(apl.migrationContext.GetOldTableName()) {
		return fmt.Errorf("table %s already exists. Panicking. Use --initially-drop-old-table to force dropping it, though I really prefer that you drop it or rename it away", sql.EscapeName(apl.migrationContext.GetOldTableName()))
	}

	return nil
}

// AttemptInstantDDL attempts to use instant DDL (from MySQL 8.0, and earlier in Aurora and some others).
// If successful, the operation is only a meta-data change so a lot of time is saved!
// The risk of attempting to instant DDL when not supported is that a metadata lock may be acquired.
// This is minor, since gh-ost will eventually require a metadata lock anyway, but at the cut-over stage.
// Instant operations include:
// - Adding a column
// - Dropping a column
// - Dropping an index
// - Extending a VARCHAR column
// - Adding a virtual generated column
// It is not reliable to parse the `alter` statement to determine if it is instant or not.
// This is because the table might be in an older row format, or have some other incompatibility
// that is difficult to identify.
func (apl *Applier) AttemptInstantDDL() error {
	query := apl.generateInstantDDLQuery()
	apl.migrationContext.Log.Infof("INSTANT DDL query is: %s", query)

	// Reuse cut-over-lock-timeout from regular migration process to reduce risk
	// in situations where there may be long-running transactions.
	tableLockTimeoutSeconds := apl.migrationContext.CutOverLockTimeoutSeconds * 2
	apl.migrationContext.Log.Infof("Setting LOCK timeout as %d seconds", tableLockTimeoutSeconds)
	lockTimeoutQuery := fmt.Sprintf(`set /* gh-ost */ session lock_wait_timeout:=%d`, tableLockTimeoutSeconds)
	if _, err := apl.db.Exec(lockTimeoutQuery); err != nil {
		return err
	}
	// We don't need a trx, because for instant DDL the SQL mode doesn't matter.
	return retryOnLockWaitTimeout(func() error {
		_, err := apl.db.Exec(query)
		return err
	}, apl.migrationContext.MaxRetries(), apl.migrationContext.Log)
}

// retryOnLockWaitTimeout retries the given operation on MySQL lock wait timeout
// (errno 1205). Non-timeout errors return immediately. This is used for instant
// DDL attempts where the operation may be blocked by a long-running transaction.
func retryOnLockWaitTimeout(operation func() error, maxRetries int64, logger base.Logger) error {
	var err error
	for i := int64(0); i < maxRetries; i++ {
		if i != 0 {
			logger.Infof("Retrying after lock wait timeout (attempt %d/%d)", i+1, maxRetries)
			RetrySleepFn(time.Duration(i) * 5 * time.Second)
		}
		err = operation()
		if err == nil {
			return nil
		}
		var mysqlErr *drivermysql.MySQLError
		if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1205 {
			return err
		}
	}
	return err
}

// CreateGhostTable creates the ghost table on the applier host
func (apl *Applier) CreateGhostTable() error {
	query := fmt.Sprintf(`create /* gh-ost */ table %s.%s like %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.Log.Infof("Creating ghost table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)

	err := func() error {
		tx, err := apl.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return err
		}
		if _, err := tx.Exec(query); err != nil {
			return err
		}
		apl.migrationContext.Log.Infof("Ghost table created")
		if err := tx.Commit(); err != nil {
			// Neither SET SESSION nor ALTER are really transactional, so strictly speaking
			// there's no need to commit; but let's do this the legit way anyway.
			return err
		}
		return nil
	}()

	return err
}

// analyzeTableResultRow is the subset of an `ANALYZE TABLE` result-set row that gh-ost inspects
// to decide whether the analyze succeeded.
type analyzeTableResultRow struct {
	msgType string
	msgText string
}

// classifyAnalyzeTableResult decides whether an `ANALYZE TABLE` succeeded from its result rows.
// ANALYZE TABLE reports table-level failures (missing table, storage-engine errors) as
// Msg_type "Error" rows while still succeeding at the protocol level, so the statement error
// alone cannot be trusted — the rows must be inspected. Cut-over is refused unless the result
// carries a status-OK row and no error row (fail-closed: an empty or status-less result also
// refuses). tableName is used only to build the error message.
func classifyAnalyzeTableResult(tableName string, rows []analyzeTableResultRow) error {
	sawStatusOk := false
	var resultErrors []string
	for _, row := range rows {
		msgType := strings.ToLower(row.msgType)
		if msgType == "error" {
			resultErrors = append(resultErrors, row.msgText)
		}
		if msgType == "status" && strings.EqualFold(row.msgText, "OK") {
			sawStatusOk = true
		}
	}
	if len(resultErrors) > 0 || !sawStatusOk {
		return fmt.Errorf("ANALYZE TABLE on ghost %s did not report status OK; refusing cut-over: %s", sql.EscapeName(tableName), strings.Join(resultErrors, "; "))
	}
	return nil
}

// AnalyzeGhostTable runs an explicit ANALYZE TABLE on the ghost table, forcing a
// synchronous InnoDB persistent-statistics recompute before cut-over. Without it the
// freshly swapped table can serve traffic with a near-zero row estimate, which the
// optimizer costs as a free full scan — the failure mode motivating upstream #1419.
// No row-count assertion follows the ANALYZE: on a freshly built, compact ghost a
// successful ANALYZE yields correct statistics by construction, and a row count
// cannot prove plan safety — plan checks belong to the orchestrating layer, which
// knows the table's context. The caller must treat a returned error as fatal,
// not retriable.
func (apl *Applier) AnalyzeGhostTable() error {
	query := fmt.Sprintf(`analyze /* gh-ost */ table %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Infof("Running ANALYZE TABLE on ghost table %s.%s before cut-over",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	analyzeStartTime := time.Now()
	var rows []analyzeTableResultRow
	err := sqlutils.QueryRowsMap(apl.db, query, func(rowMap sqlutils.RowMap) error {
		rows = append(rows, analyzeTableResultRow{
			msgType: rowMap.GetString("Msg_type"),
			msgText: rowMap.GetString("Msg_text"),
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("ANALYZE TABLE on ghost %s failed; refusing cut-over: %w", sql.EscapeName(apl.migrationContext.GetGhostTableName()), err)
	}
	if err := classifyAnalyzeTableResult(apl.migrationContext.GetGhostTableName(), rows); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("ANALYZE TABLE on ghost table %s.%s completed in %dms",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		time.Since(analyzeStartTime).Milliseconds(),
	)
	return nil
}

// AlterGhost applies `alter` statement on ghost table
func (apl *Applier) AlterGhost() error {
	query := fmt.Sprintf(`alter /* gh-ost */ table %s.%s %s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		apl.migrationContext.AlterStatementOptions,
	)
	apl.migrationContext.Log.Infof("Altering ghost table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Debugf("ALTER statement: %s", query)

	err := func() error {
		tx, err := apl.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return err
		}
		if _, err := tx.Exec(query); err != nil {
			return err
		}
		apl.migrationContext.Log.Infof("Ghost table altered")
		if err := tx.Commit(); err != nil {
			// Neither SET SESSION nor ALTER are really transactional, so strictly speaking
			// there's no need to commit; but let's do this the legit way anyway.
			return err
		}
		return nil
	}()

	return err
}

// AlterGhost applies `alter` statement on ghost table
func (apl *Applier) AlterGhostAutoIncrement() error {
	query := fmt.Sprintf(`alter /* gh-ost */ table %s.%s AUTO_INCREMENT=%d`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		apl.migrationContext.OriginalTableAutoIncrement,
	)
	apl.migrationContext.Log.Infof("Altering ghost table AUTO_INCREMENT value %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Debugf("AUTO_INCREMENT ALTER statement: %s", query)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Ghost table AUTO_INCREMENT altered")
	return nil
}

// CreateChangelogTable creates the changelog table on the applier host
func (apl *Applier) CreateChangelogTable() error {
	if err := apl.DropChangelogTable(); err != nil {
		return err
	}
	query := fmt.Sprintf(`create /* gh-ost */ table %s.%s (
			id bigint unsigned auto_increment,
			last_update timestamp not null DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			hint varchar(64) charset ascii not null,
			value varchar(4096) charset ascii not null,
			primary key(id),
			unique key hint_uidx(hint)
		) auto_increment=256 comment='%s'`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetChangelogTableName()),
		GhostChangelogTableComment,
	)
	apl.migrationContext.Log.Infof("Creating changelog table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetChangelogTableName()),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Changelog table created")
	return nil
}

// Create the checkpoint table to store the chunk copy and applier state.
// There are two sets of columns with the same types as the shared unique key,
// one for IterationMinValues and one for IterationMaxValues.
func (apl *Applier) CreateCheckpointTable() error {
	if err := apl.DropCheckpointTable(); err != nil {
		return err
	}
	colDefs := []string{
		"`gh_ost_chk_id` bigint auto_increment primary key",
		"`gh_ost_chk_timestamp` bigint",
		"`gh_ost_chk_coords` text charset ascii",
		"`gh_ost_chk_iteration` bigint",
		"`gh_ost_rows_copied` bigint",
		"`gh_ost_dml_applied` bigint",
		"`gh_ost_is_cutover` tinyint(1) DEFAULT '0'",
	}
	for _, col := range apl.migrationContext.UniqueKey.Columns.Columns() {
		if col.MySQLType == "" {
			return fmt.Errorf("column %s has no type information. applyColumnTypes must be called", sql.EscapeName(col.Name))
		}
		minColName := sql.TruncateColumnName(col.Name, sql.MaxColumnNameLength-4) + "_min"
		colDef := fmt.Sprintf("%s %s", sql.EscapeName(minColName), col.MySQLType)
		colDefs = append(colDefs, colDef)
	}

	for _, col := range apl.migrationContext.UniqueKey.Columns.Columns() {
		maxColName := sql.TruncateColumnName(col.Name, sql.MaxColumnNameLength-4) + "_max"
		colDef := fmt.Sprintf("%s %s", sql.EscapeName(maxColName), col.MySQLType)
		colDefs = append(colDefs, colDef)
	}

	query := fmt.Sprintf("create /* gh-ost */ table %s.%s (\n %s\n)",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetCheckpointTableName()),
		strings.Join(colDefs, ",\n "),
	)
	apl.migrationContext.Log.Infof("Created checkpoint table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	return nil
}

// dropTable drops a given table on the applied host
func (apl *Applier) dropTable(tableName string) error {
	query := fmt.Sprintf(`drop /* gh-ost */ table if exists %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(tableName),
	)
	apl.migrationContext.Log.Infof("Dropping table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(tableName),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Table dropped")
	return nil
}

// StateMetadataLockInstrument checks if metadata_locks is enabled in performance_schema.
// If not it attempts to enable metadata_locks if this is allowed.
func (apl *Applier) StateMetadataLockInstrument() error {
	query := `select /*+ MAX_EXECUTION_TIME(300) */ ENABLED, TIMED from performance_schema.setup_instruments WHERE NAME = 'wait/lock/metadata/sql/mdl'`
	var enabled, timed string
	if err := apl.db.QueryRow(query).Scan(&enabled, &timed); err != nil {
		if errors.Is(err, gosql.ErrNoRows) {
			// performance_schema may be disabled.
			return nil
		}
		return apl.migrationContext.Log.Errorf("query performance_schema.setup_instruments with name wait/lock/metadata/sql/mdl error: %s", err)
	}
	if strings.EqualFold(enabled, "YES") && strings.EqualFold(timed, "YES") {
		apl.migrationContext.IsOpenMetadataLockInstruments = true
		return nil
	}
	if !apl.migrationContext.AllowSetupMetadataLockInstruments {
		return nil
	}
	apl.migrationContext.Log.Infof("instrument wait/lock/metadata/sql/mdl state: enabled %s, timed %s", enabled, timed)
	if _, err := apl.db.Exec(`UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' WHERE NAME = 'wait/lock/metadata/sql/mdl'`); err != nil {
		return apl.migrationContext.Log.Errorf("enable instrument wait/lock/metadata/sql/mdl error: %s", err)
	}
	apl.migrationContext.IsOpenMetadataLockInstruments = true
	apl.migrationContext.Log.Infof("instrument wait/lock/metadata/sql/mdl enabled")
	return nil
}

// CheckMetadataLockAccess checks that this account can run the query the cut-over uses to find
// the RENAME's pending metadata lock (see ExpectMetadataLock). The metadata lock instrument can
// be enabled while the account cannot read performance_schema.metadata_locks or
// performance_schema.threads: every cut-over attempt would then fail that check, with the
// original table locked. The query runs for session id 0, which never exists, so finding
// nothing means it can run.
func (apl *Applier) CheckMetadataLockAccess() error {
	err := apl.ExpectMetadataLock(context.Background(), apl.db, 0, metadataLockAccessCheckTimeout)
	var notFound notFoundError
	if errors.As(err, &notFound) {
		return nil
	}
	return err
}

// DetectProcessListSource checks whether this account can read performance_schema.threads,
// which ExpectProcess then uses to look sessions up by id. That needs performance_schema to be
// on and SELECT on the table, but no instrument: it does not depend on the metadata lock
// instrument, nor on --skip-metadata-lock-check. Otherwise ExpectProcess falls back to
// information_schema.processlist.
//
// It also checks whether that lookup uses the PROCESSLIST_ID index: MySQL 5.7, and MariaDB,
// have no indexes on performance_schema tables, so there every lookup reads the whole table.
// That still takes no lock that logins need, unlike information_schema.processlist, but it
// is paced and budgeted like a scan (see expectProcessTimeout and processListScanPause).
func (apl *Applier) DetectProcessListSource() {
	query := `select /*+ MAX_EXECUTION_TIME(300) */ /* gh-ost */ 1 from performance_schema.threads where processlist_id = connection_id()`
	var found int
	// With performance_schema off, the table is empty and no row is found.
	err := apl.db.QueryRow(query).Scan(&found)
	apl.processListFromThreads.Store(err == nil)
	if err != nil {
		apl.processListIndexed.Store(false)
		apl.migrationContext.Log.Infof("Cannot look sessions up in performance_schema.threads (%v); cut-over will read information_schema.processlist instead", err)
		return
	}
	indexed := false
	explain := `explain select /* gh-ost */ 1 from performance_schema.threads where processlist_id = connection_id()`
	if err := sqlutils.QueryRowsMap(apl.db, explain, func(m sqlutils.RowMap) error {
		indexed = m.GetString("key") != ""
		return nil
	}); err != nil {
		apl.migrationContext.Log.Infof("Cannot tell whether performance_schema.threads is indexed (%v); treating it as unindexed", err)
	}
	apl.processListIndexed.Store(indexed)
	apl.migrationContext.Log.Infof("Cut-over will look sessions up in performance_schema.threads (indexed: %t)", indexed)
}

// processListLookupIndexed reports whether ExpectProcess looks sessions up by an index, rather
// than reading through all of them.
func (apl *Applier) processListLookupIndexed() bool {
	return apl.processListFromThreads.Load() && apl.processListIndexed.Load()
}

// expectProcessTimeout caps one ExpectProcess check, made with untilDeadline left to wait. An
// indexed lookup in performance_schema.threads is cheap, so a slow check is cut short and
// retried. Otherwise the check reads through every connection, which takes time that grows with
// their number: a check cut short would only be restarted, and might never finish, so it gets
// the time left until the deadline instead.
func (apl *Applier) expectProcessTimeout(untilDeadline time.Duration) time.Duration {
	if apl.processListLookupIndexed() {
		return renameMetadataLockQueryTimeout
	}
	return max(renameMetadataLockQueryTimeout, untilDeadline)
}

// processListScanPause returns how long to pause after a process-list check that read through
// every connection, and took scanDuration, before checking again with untilDeadline left. Such
// a scan takes time that grows with the number of connections; on information_schema
// .processlist, it also holds the server's thread-list lock, which logins need. Pausing ten
// times as long keeps the scans running about a tenth of the time at most, while the pause
// stays within processListScanMinPollInterval and processListScanMaxPollInterval.
//
// The pause also leaves at least twice the scan's duration before the deadline: the next scan
// then still has time to finish, within a budget whose server-side limit is shorter than the
// budget itself (see checkQueryLimits). Close to the deadline, it scans again right away.
func processListScanPause(scanDuration, untilDeadline time.Duration) time.Duration {
	pause := min(max(10*scanDuration, processListScanMinPollInterval), processListScanMaxPollInterval)
	return max(0, min(pause, untilDeadline-2*scanDuration))
}

// dropTriggers drop the triggers on the applied host
func (apl *Applier) DropTriggersFromGhost() error {
	if len(apl.migrationContext.Triggers) > 0 {
		for _, trigger := range apl.migrationContext.Triggers {
			triggerName := apl.migrationContext.GetGhostTriggerName(trigger.Name)
			query := fmt.Sprintf("drop trigger if exists %s", sql.EscapeName(triggerName))
			_, err := sqlutils.ExecNoPrepare(apl.db, query)
			if err != nil {
				return err
			}
			apl.migrationContext.Log.Infof("Trigger '%s' dropped", triggerName)
		}
	}
	return nil
}

// createTriggers creates the triggers on the applied host
func (apl *Applier) createTriggers(tableName string) error {
	if len(apl.migrationContext.Triggers) > 0 {
		for _, trigger := range apl.migrationContext.Triggers {
			triggerName := apl.migrationContext.GetGhostTriggerName(trigger.Name)
			query := fmt.Sprintf(`create /* gh-ost */ trigger %s %s %s on %s.%s for each row
		%s`,
				sql.EscapeName(triggerName),
				trigger.Timing,
				trigger.Event,
				sql.EscapeName(apl.migrationContext.DatabaseName),
				sql.EscapeName(tableName),
				trigger.Statement,
			)
			apl.migrationContext.Log.Infof("Createing trigger %s on %s.%s",
				sql.EscapeName(triggerName),
				sql.EscapeName(apl.migrationContext.DatabaseName),
				sql.EscapeName(tableName),
			)
			if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
				return err
			}
		}
		apl.migrationContext.Log.Infof("Triggers created on %s", tableName)
	}
	return nil
}

// CreateTriggers creates the original triggers on applier host
func (apl *Applier) CreateTriggersOnGhost() error {
	err := apl.createTriggers(apl.migrationContext.GetGhostTableName())
	return err
}

// DropChangelogTable drops the changelog table on the applier host
func (apl *Applier) DropChangelogTable() error {
	return apl.dropTable(apl.migrationContext.GetChangelogTableName())
}

// DropCheckpointTable drops the checkpoint table on applier host
func (apl *Applier) DropCheckpointTable() error {
	return apl.dropTable(apl.migrationContext.GetCheckpointTableName())
}

// DropOldTable drops the _Old table on the applier host
func (apl *Applier) DropOldTable() error {
	return apl.dropTable(apl.migrationContext.GetOldTableName())
}

// DropGhostTable drops the ghost table on the applier host
func (apl *Applier) DropGhostTable() error {
	return apl.dropTable(apl.migrationContext.GetGhostTableName())
}

// WriteChangelog writes a value to the changelog table.
// It returns the hint as given, for convenience
func (apl *Applier) WriteChangelog(hint, value string) (string, error) {
	return apl.writeChangelog(func(query string, args ...any) (gosql.Result, error) {
		return sqlutils.ExecNoPrepare(apl.db, query, args...)
	}, hint, value)
}

func (apl *Applier) writeChangelog(exec func(string, ...any) (gosql.Result, error), hint, value string) (string, error) {
	explicitId := 0
	switch hint {
	case "heartbeat":
		explicitId = 1
	case "state":
		explicitId = 2
	case "throttle":
		explicitId = 3
	}
	query := fmt.Sprintf(`
		insert /* gh-ost */
		into
			%s.%s
			(id, hint, value)
		values
			(NULLIF(?, 0), ?, ?)
		on duplicate key update
			last_update=NOW(),
			value=VALUES(value)`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetChangelogTableName()),
	)
	_, err := exec(query, explicitId, hint, value)
	return hint, err
}

func (apl *Applier) WriteAndLogChangelog(hint, value string) (string, error) {
	apl.WriteChangelog(hint, value)
	return apl.WriteChangelog(fmt.Sprintf("%s at %d", hint, time.Now().UnixNano()), value)
}

func (apl *Applier) WriteChangelogState(value string) (string, error) {
	return apl.WriteAndLogChangelog("state", value)
}

// writeCutOverChangelogState uses the check session before the RENAME starts.
func (apl *Applier) writeCutOverChangelogState(ctx context.Context, conn *gosql.Conn, value string) error {
	exec := func(query string, args ...any) (gosql.Result, error) {
		return conn.ExecContext(ctx, query, args...)
	}
	if _, err := apl.writeChangelog(exec, "state", value); err != nil {
		return err
	}
	_, err := apl.writeChangelog(exec, fmt.Sprintf("state at %d", time.Now().UnixNano()), value)
	return err
}

// WriteCheckpoint writes a checkpoint to the _ghk table.
func (apl *Applier) WriteCheckpoint(ctx context.Context, chk *Checkpoint) (int64, error) {
	var insertId int64
	uniqueKeyArgs := sqlutils.Args(chk.IterationRangeMin.AbstractValues()...)
	uniqueKeyArgs = append(uniqueKeyArgs, chk.IterationRangeMax.AbstractValues()...)
	query, uniqueKeyArgs, err := apl.checkpointInsertQueryBuilder.BuildQuery(uniqueKeyArgs)
	if err != nil {
		return insertId, err
	}
	args := sqlutils.Args(chk.LastTrxCoords.String(), chk.Iteration, chk.RowsCopied, chk.DMLApplied, chk.IsCutover)
	args = append(args, uniqueKeyArgs...)
	res, err := apl.db.ExecContext(ctx, query, args...)
	if err != nil {
		return insertId, err
	}
	return res.LastInsertId()
}

func (apl *Applier) ReadLastCheckpoint() (*Checkpoint, error) {
	row := apl.db.QueryRow(fmt.Sprintf(`select /* gh-ost */ * from %s.%s order by gh_ost_chk_id desc limit 1`, sql.EscapeName(apl.migrationContext.DatabaseName), sql.EscapeName(apl.migrationContext.GetCheckpointTableName())))
	chk := &Checkpoint{
		IterationRangeMin: sql.NewColumnValues(apl.migrationContext.UniqueKey.Columns.Len()),
		IterationRangeMax: sql.NewColumnValues(apl.migrationContext.UniqueKey.Columns.Len()),
	}

	var coordStr string
	var timestamp int64
	ptrs := []interface{}{&chk.Id, &timestamp, &coordStr, &chk.Iteration, &chk.RowsCopied, &chk.DMLApplied, &chk.IsCutover}
	ptrs = append(ptrs, chk.IterationRangeMin.ValuesPointers...)
	ptrs = append(ptrs, chk.IterationRangeMax.ValuesPointers...)
	err := row.Scan(ptrs...)
	if err != nil {
		if errors.Is(err, gosql.ErrNoRows) {
			return nil, ErrNoCheckpointFound
		}
		return nil, err
	}
	chk.Timestamp = time.Unix(timestamp, 0)
	if apl.migrationContext.UseGTIDs {
		gtidCoords, err := mysql.NewGTIDBinlogCoordinates(mysql.FlavorFor(apl.migrationContext.ApplierMySQLVersion), coordStr)
		if err != nil {
			return nil, err
		}
		chk.LastTrxCoords = gtidCoords
	} else {
		fileCoords, err := mysql.ParseFileBinlogCoordinates(coordStr)
		if err != nil {
			return nil, err
		}
		chk.LastTrxCoords = fileCoords
	}
	return chk, nil
}

// InitiateHeartbeat creates a heartbeat cycle, writing to the changelog table.
// Apl is done asynchronously
func (apl *Applier) InitiateHeartbeat() {
	var numSuccessiveFailures int64
	injectHeartbeat := func() error {
		if atomic.LoadInt64(&apl.migrationContext.HibernateUntil) > 0 {
			return nil
		}
		if _, err := apl.WriteChangelog("heartbeat", time.Now().Format(time.RFC3339Nano)); err != nil {
			numSuccessiveFailures++
			if numSuccessiveFailures > apl.migrationContext.MaxRetries() {
				return apl.migrationContext.Log.Errore(err)
			}
		} else {
			numSuccessiveFailures = 0
		}
		return nil
	}
	injectHeartbeat()

	ticker := time.NewTicker(time.Duration(apl.migrationContext.HeartbeatIntervalMilliseconds) * time.Millisecond)
	defer ticker.Stop()
	for {
		// Check for context cancellation each iteration
		ctx := apl.migrationContext.GetContext()
		select {
		case <-ctx.Done():
			apl.migrationContext.Log.Debugf("Heartbeat injection cancelled")
			return
		case <-ticker.C:
			// Process heartbeat
		}

		if atomic.LoadInt64(&apl.finishedMigrating) > 0 {
			return
		}

		if atomic.LoadInt64(&apl.migrationContext.CleanupImminentFlag) > 0 {
			return
		}

		// Generally speaking, we would issue a goroutine, but I'd actually rather
		// have this block the loop rather than spam the master in the event something
		// goes wrong
		if throttle, _, reasonHint := apl.migrationContext.IsThrottled(); throttle && (reasonHint == base.UserCommandThrottleReasonHint) {
			continue
		}
		if err := injectHeartbeat(); err != nil {
			// Use helper to prevent deadlock if listenOnPanicAbort already exited
			_ = base.SendWithContext(apl.migrationContext.GetContext(), apl.migrationContext.PanicAbort, fmt.Errorf("injectHeartbeat writing failed %d times, last error: %w", numSuccessiveFailures, err))
			return
		}
	}
}

// ExecuteThrottleQuery executes the `--throttle-query` and returns its results.
func (apl *Applier) ExecuteThrottleQuery() (int64, error) {
	throttleQuery := apl.migrationContext.GetThrottleQuery()

	if throttleQuery == "" {
		return 0, nil
	}
	var result int64
	if err := apl.db.QueryRow(throttleQuery).Scan(&result); err != nil {
		return 0, apl.migrationContext.Log.Errore(err)
	}
	return result, nil
}

// readMigrationMinValues returns the minimum values to be iterated on rowcopy
func (apl *Applier) readMigrationMinValues(tx *gosql.Tx, uniqueKey *sql.UniqueKey) error {
	apl.migrationContext.Log.Debugf("Reading migration range according to key: %s", uniqueKey.Name)
	query, err := sql.BuildUniqueKeyMinValuesPreparedQuery(apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName, uniqueKey)
	if err != nil {
		return err
	}

	rows, err := tx.Query(query)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		apl.migrationContext.MigrationRangeMinValues = sql.NewColumnValues(uniqueKey.Len())
		if err = rows.Scan(apl.migrationContext.MigrationRangeMinValues.ValuesPointers...); err != nil {
			return err
		}
	}
	apl.migrationContext.Log.Infof("Migration min values: [%s]", apl.migrationContext.MigrationRangeMinValues)

	return rows.Err()
}

// readMigrationMaxValues returns the maximum values to be iterated on rowcopy
func (apl *Applier) readMigrationMaxValues(tx *gosql.Tx, uniqueKey *sql.UniqueKey) error {
	apl.migrationContext.Log.Debugf("Reading migration range according to key: %s", uniqueKey.Name)
	query, err := sql.BuildUniqueKeyMaxValuesPreparedQuery(apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName, uniqueKey)
	if err != nil {
		return err
	}

	rows, err := tx.Query(query)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		apl.migrationContext.MigrationRangeMaxValues = sql.NewColumnValues(uniqueKey.Len())
		if err = rows.Scan(apl.migrationContext.MigrationRangeMaxValues.ValuesPointers...); err != nil {
			return err
		}
	}
	apl.migrationContext.Log.Infof("Migration max values: [%s]", apl.migrationContext.MigrationRangeMaxValues)

	return rows.Err()
}

// ReadMigrationRangeValues reads min/max values that will be used for rowcopy.
// Before read min/max, write a changelog state into the ghc table to avoid lost data in mysql two-phase commit.
/*
Detail description of the lost data in mysql two-phase commit issue by @Fanduzi:
	When using semi-sync and setting rpl_semi_sync_master_wait_point=AFTER_SYNC,
	if an INSERT statement is being committed but blocks due to an unmet ack count,
	the data inserted by the transaction is not visible to ReadMigrationRangeValues,
	so the copy of the existing data in the table does not include the new row inserted by the transaction.
	However, the binlog event for the transaction is already written to the binlog,
	so the addDMLEventsListener only captures the binlog event after the transaction,
	and thus the transaction's binlog event is not captured, resulting in data loss.

	If write a changelog into ghc table before ReadMigrationRangeValues, and the transaction commit blocks
	because the ack is not met, then the changelog will not be able to write, so the ReadMigrationRangeValues
	will not be run. When the changelog writes successfully, the ReadMigrationRangeValues will read the
	newly inserted data, thus Avoiding data loss due to the above problem.
*/
func (apl *Applier) ReadMigrationRangeValues() error {
	if _, err := apl.WriteChangelogState(string(ReadMigrationRangeValues)); err != nil {
		return err
	}

	tx, err := apl.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := apl.readMigrationMinValues(tx, apl.migrationContext.UniqueKey); err != nil {
		return err
	}
	if err := apl.readMigrationMaxValues(tx, apl.migrationContext.UniqueKey); err != nil {
		return err
	}

	return tx.Commit()
}

// CalculateNextIterationRangeEndValues reads the next-iteration-range-end unique key values,
// which will be used for copying the next chunk of rows. Ir returns "false" if there is
// no further chunk to work through, i.e. we're past the last chunk and are done with
// iterating the range (and thus done with copying row chunks)
func (apl *Applier) CalculateNextIterationRangeEndValues() (hasFurtherRange bool, err error) {
	for i := 0; i < 2; i++ {
		buildFunc := sql.BuildUniqueKeyRangeEndPreparedQueryViaOffset
		if i == 1 {
			buildFunc = sql.BuildUniqueKeyRangeEndPreparedQueryViaTemptable
		}
		query, explodedArgs, err := buildFunc(
			apl.migrationContext.DatabaseName,
			apl.migrationContext.OriginalTableName,
			apl.migrationContext.UniqueKey.Name,
			&apl.migrationContext.UniqueKey.Columns,
			apl.migrationContext.MigrationIterationRangeMinValues.AbstractValues(),
			apl.migrationContext.MigrationRangeMaxValues.AbstractValues(),
			atomic.LoadInt64(&apl.migrationContext.ChunkSize),
			apl.migrationContext.GetIteration() == 0,
			fmt.Sprintf("iteration:%d", apl.migrationContext.GetIteration()),
		)
		if err != nil {
			return hasFurtherRange, err
		}

		queryStartTime := time.Now()
		rows, err := apl.db.Query(query, explodedArgs...)
		if err != nil {
			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), err)
			return hasFurtherRange, err
		}
		defer rows.Close()

		iterationRangeMaxValues := sql.NewColumnValues(apl.migrationContext.UniqueKey.Len())
		for rows.Next() {
			if err = rows.Scan(iterationRangeMaxValues.ValuesPointers...); err != nil {
				metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), err)
				return hasFurtherRange, err
			}
			hasFurtherRange = true
		}
		if err = rows.Err(); err != nil {
			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), err)
			return hasFurtherRange, err
		}
		metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), nil)
		if hasFurtherRange {
			apl.migrationContext.MigrationIterationRangeMaxValues = iterationRangeMaxValues
			return hasFurtherRange, nil
		}
	}
	apl.migrationContext.Log.Debugf("Iteration complete: no further range to iterate")
	return hasFurtherRange, nil
}

// ApplyIterationInsertQuery issues a chunk-INSERT query on the ghost table. It is where
// data actually gets copied from original table.
func (apl *Applier) ApplyIterationInsertQuery() (chunkSize int64, rowsAffected int64, duration time.Duration, err error) {
	startTime := time.Now()
	chunkSize = atomic.LoadInt64(&apl.migrationContext.ChunkSize)

	query, explodedArgs, err := sql.BuildRangeInsertPreparedQuery(
		apl.migrationContext.DatabaseName,
		apl.migrationContext.OriginalTableName,
		apl.migrationContext.GetGhostTableName(),
		apl.migrationContext.SharedColumns.Names(),
		apl.migrationContext.MappedSharedColumns.Names(),
		apl.migrationContext.UniqueKey.Name,
		&apl.migrationContext.UniqueKey.Columns,
		apl.migrationContext.MigrationIterationRangeMinValues.AbstractValues(),
		apl.migrationContext.MigrationIterationRangeMaxValues.AbstractValues(),
		apl.migrationContext.GetIteration() == 0,
		apl.migrationContext.IsTransactionalTable(),
		// TODO: Don't hardcode this
		strings.HasPrefix(apl.migrationContext.ApplierMySQLVersion, "8."),
	)
	if err != nil {
		return chunkSize, rowsAffected, duration, err
	}

	sqlResult, err := func() (gosql.Result, error) {
		tx, err := apl.db.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return nil, err
		}
		queryStartTime := time.Now()
		result, err := tx.Exec(query, explodedArgs...)
		metrics.RecordQueryDuration(apl.migrationContext.Metrics, "target", "chunk_copy", time.Since(queryStartTime), err)
		if err != nil {
			return nil, err
		}

		if apl.migrationContext.PanicOnWarnings {
			rows, err := tx.Query("SHOW WARNINGS")
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			if err = rows.Err(); err != nil {
				return nil, err
			}

			// Compile regex once before loop to avoid performance penalty and handle errors properly
			migrationKeyRegex, err := apl.compileMigrationKeyWarningRegex()
			if err != nil {
				return nil, err
			}

			var sqlWarnings []string
			for rows.Next() {
				var level, message string
				var code int
				if err := rows.Scan(&level, &code, &message); err != nil {
					apl.migrationContext.Log.Warningf("Failed to read SHOW WARNINGS row")
					continue
				}
				if strings.Contains(message, "Duplicate entry") && migrationKeyRegex.MatchString(message) {
					continue
				}
				sqlWarnings = append(sqlWarnings, fmt.Sprintf("%s: %s (%d)", level, message, code))
			}
			apl.migrationContext.MigrationLastInsertSQLWarnings = sqlWarnings
		}

		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return result, nil
	}()

	if err != nil {
		return chunkSize, rowsAffected, duration, err
	}
	rowsAffected, _ = sqlResult.RowsAffected()
	duration = time.Since(startTime)
	apl.migrationContext.Log.Debugf(
		"Issued INSERT on range: [%s]..[%s]; iteration: %d; chunk-size: %d",
		apl.migrationContext.MigrationIterationRangeMinValues,
		apl.migrationContext.MigrationIterationRangeMaxValues,
		apl.migrationContext.GetIteration(),
		chunkSize)
	return chunkSize, rowsAffected, duration, nil
}

// LockOriginalTable places a write lock on the original table
func (apl *Applier) LockOriginalTable() error {
	query := fmt.Sprintf(`lock /* gh-ost */ tables %s.%s write`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.Log.Infof("Locking %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.LockTablesStartTime = time.Now()
	if _, err := sqlutils.ExecNoPrepare(apl.singletonDB, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Table locked")
	return nil
}

// UnlockTables makes tea. No wait, it unlocks tables.
func (apl *Applier) UnlockTables() error {
	query := `unlock /* gh-ost */ tables`
	apl.migrationContext.Log.Infof("Unlocking tables")
	if _, err := sqlutils.ExecNoPrepare(apl.singletonDB, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Tables unlocked")
	return nil
}

// SwapTablesQuickAndBumpy issues a two-step swap table operation:
// - rename original table to _old
// - rename ghost table to original
// There is a point in time in between where the table does not exist.
func (apl *Applier) SwapTablesQuickAndBumpy() error {
	query := fmt.Sprintf(`alter /* gh-ost */ table %s.%s rename %s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming original table")
	apl.migrationContext.RenameTablesStartTime = time.Now()
	if _, err := sqlutils.ExecNoPrepare(apl.singletonDB, query); err != nil {
		return err
	}
	query = fmt.Sprintf(`alter /* gh-ost */ table %s.%s rename %s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.Log.Infof("Renaming ghost table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.RenameTablesEndTime = time.Now()

	apl.migrationContext.Log.Infof("Tables renamed")
	return nil
}

// RenameTablesRollback renames back both table: original back to ghost,
// _old back to original. This is used by `--test-on-replica`
func (apl *Applier) RenameTablesRollback() (renameError error) {
	// Restoring tables to original names.
	// We prefer the single, atomic operation:
	query := fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s, %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.Log.Infof("Renaming back both tables")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err == nil {
		return nil
	}
	// But, if for some reason the above was impossible to do, we rename one by one.
	query = fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming back to ghost table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		renameError = err
	}
	query = fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.Log.Infof("Renaming back to original table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		renameError = err
	}
	return apl.migrationContext.Log.Errore(renameError)
}

// StopSlaveIOThread is applicable with --test-on-replica; it stops the IO thread, duh.
// We need to keep the SQL thread active so as to complete processing received events,
// and have them written to the binary log, so that we can then read them via streamer.
func (apl *Applier) StopSlaveIOThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("stop /* gh-ost */ %s io_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Stopping replication IO thread")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication IO thread stopped")
	return nil
}

// StartSlaveIOThread is applicable with --test-on-replica
func (apl *Applier) StartSlaveIOThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("start /* gh-ost */ %s io_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Starting replication IO thread")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication IO thread started")
	return nil
}

// StopSlaveSQLThread is applicable with --test-on-replica
func (apl *Applier) StopSlaveSQLThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("stop /* gh-ost */ %s sql_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Verifying SQL thread is stopped")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("SQL thread stopped")
	return nil
}

// StartSlaveSQLThread is applicable with --test-on-replica
func (apl *Applier) StartSlaveSQLThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("start /* gh-ost */ %s sql_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Verifying SQL thread is running")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("SQL thread started")
	return nil
}

// StopReplication is used by `--test-on-replica` and stops replication.
func (apl *Applier) StopReplication() error {
	if err := apl.StopSlaveIOThread(); err != nil {
		return err
	}
	if err := apl.StopSlaveSQLThread(); err != nil {
		return err
	}

	readBinlogCoordinates, executeBinlogCoordinates, err := mysql.GetReplicationBinlogCoordinates(apl.migrationContext.ApplierMySQLVersion, apl.db, apl.migrationContext.UseGTIDs)
	if err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication IO thread at %+v. SQL thread is at %+v", readBinlogCoordinates, executeBinlogCoordinates)
	return nil
}

// StartReplication is used by `--test-on-replica` on cut-over failure
func (apl *Applier) StartReplication() error {
	if err := apl.StartSlaveIOThread(); err != nil {
		return err
	}
	if err := apl.StartSlaveSQLThread(); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication started")
	return nil
}

// GetSessionLockName returns a name for the special hint session voluntary lock
func (apl *Applier) GetSessionLockName(sessionId int64) string {
	return fmt.Sprintf("gh-ost.%d.lock", sessionId)
}

// ReserveAtomicCutOverConns reserves the connections for an atomic cut-over attempt; see
// AtomicCutOverConns. Call it before locking anything: if the server is too busy to hand out
// connections, the attempt then fails without having locked the table. The sessions wait,
// idle, until they are used, the RENAME and check sessions until well after the table is
// locked, so their idle timeout is raised to cover that wait (see keepIdleSessionAlive and
// Refresh). The caller must Release them.
func (apl *Applier) ReserveAtomicCutOverConns(ctx context.Context) (*AtomicCutOverConns, error) {
	const count = 3
	if apl.cutOverDB == nil {
		db, err := mysql.OpenDB(apl.connectionConfig.GetDBUri(apl.migrationContext.DatabaseName))
		if err != nil {
			return nil, fmt.Errorf("failed to open cut-over connection pool: %w", err)
		}
		db.SetMaxOpenConns(count)
		db.SetMaxIdleConns(count)
		apl.cutOverDB = db
	}
	if apl.cutOverApplyDB == nil {
		db, err := mysql.OpenDB(apl.connectionConfig.GetDBUri(apl.migrationContext.DatabaseName) + "&multiStatements=true")
		if err != nil {
			return nil, fmt.Errorf("failed to open cut-over apply connection pool: %w", err)
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		apl.cutOverApplyDB = db
	}
	ctx, cancel := context.WithTimeout(ctx, reserveAtomicCutOverConnsTimeout)
	defer cancel()
	conns := &AtomicCutOverConns{}
	slots := []**gosql.Conn{&conns.Lock, &conns.Rename, &conns.Checks, &conns.Apply}
	var lastErr error
	for attempt := 0; len(slots) > 0 && attempt < 2*(count+1); attempt++ {
		db := apl.cutOverDB
		if slots[0] == &conns.Apply {
			db = apl.cutOverApplyDB
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			conns.release(ctx)
			return nil, fmt.Errorf("failed to reserve cut-over connections: %w", err)
		}
		// Check for an expired session and protect it while the others are reserved.
		var restore func(context.Context)
		if lastErr = conn.PingContext(ctx); lastErr == nil {
			restore, lastErr = keepIdleSessionAlive(ctx, conn, apl.reservedSessionIdleTimeoutSeconds())
		}
		if lastErr != nil {
			_ = conn.Close()
			continue
		}
		restore, err = apl.prepareCutOverThreadPoolPriority(ctx, conn, restore)
		if err != nil {
			_ = conn.Close()
			conns.release(ctx)
			return nil, fmt.Errorf("failed to configure cut-over connection priority: %w", err)
		}
		*slots[0] = conn
		slots = slots[1:]
		conns.restores = append(conns.restores, restore)
	}
	if len(slots) > 0 {
		conns.release(ctx)
		return nil, fmt.Errorf("failed to reserve cut-over connections: %w", lastErr)
	}
	return conns, nil
}

// ExpectUsedLock expects the special hint voluntary lock to exist on given session. The check
// runs on conn, and is bounded by timeout.
func (apl *Applier) ExpectUsedLock(ctx context.Context, conn rowQuerier, sessionId int64, timeout time.Duration) error {
	ctx, cancel, serverTimeoutMillis := checkQueryLimits(ctx, timeout)
	defer cancel()
	var result gosql.NullInt64
	query := fmt.Sprintf(`select /*+ MAX_EXECUTION_TIME(%d) */ /* gh-ost */ is_used_lock(?)`, serverTimeoutMillis)
	lockName := apl.GetSessionLockName(sessionId)
	apl.migrationContext.Log.Infof("Checking session lock: %s", lockName)
	if err := conn.QueryRowContext(ctx, query, lockName).Scan(&result); err != nil || result.Int64 != sessionId {
		return fmt.Errorf("session lock %s expected to be found but wasn't", lockName)
	}
	return nil
}

// ExpectProcess expects the given session to show up in the process list, in a state and
// running a statement that contain the given hints. The check runs on conn, and is bounded by
// timeout.
//
// When this account can read performance_schema.threads (see DetectProcessListSource), it
// looks the session up there by processlist_id, which is indexed from MySQL 8.0 on. Otherwise
// it reads information_schema.processlist, which builds a row for every connection while
// holding the server's thread-list lock: slow with thousands of connections, and it holds up
// new logins meanwhile.
func (apl *Applier) ExpectProcess(ctx context.Context, conn rowQuerier, sessionId int64, stateHint, infoHint string, timeout time.Duration) error {
	ctx, cancel, serverTimeoutMillis := checkQueryLimits(ctx, timeout)
	defer cancel()
	query := `
		select /*+ MAX_EXECUTION_TIME(%d) */ /* gh-ost */ 1
			from information_schema.processlist
			where id = ? and state like concat('%%', ?, '%%') and info like concat('%%', ?, '%%')
			limit 1`
	if apl.processListFromThreads.Load() {
		query = `
		select /*+ MAX_EXECUTION_TIME(%d) */ /* gh-ost */ 1
			from performance_schema.threads
			where processlist_id = ? and processlist_state like concat('%%', ?, '%%') and processlist_info like concat('%%', ?, '%%')
			limit 1`
	}
	var found int
	err := conn.QueryRowContext(ctx, fmt.Sprintf(query, serverTimeoutMillis), sessionId, stateHint, infoHint).Scan(&found)
	if errors.Is(err, gosql.ErrNoRows) {
		return notFoundError{fmt.Sprintf("process %d. Hints: %s, %s", sessionId, stateHint, infoHint)}
	}
	return err
}

// DropAtomicCutOverSentryTableIfExists checks if the "old" table name
// happens to be a cut-over magic table; if so, it drops it.
func (apl *Applier) DropAtomicCutOverSentryTableIfExists() error {
	apl.migrationContext.Log.Infof("Looking for magic cut-over table")
	tableName := apl.migrationContext.GetOldTableName()
	rowMap := apl.showTableStatus(tableName)
	if rowMap == nil {
		// Table does not exist
		return nil
	}
	if rowMap["Comment"].String != atomicCutOverMagicHint {
		return fmt.Errorf("expected magic comment on %s, did not find it", tableName)
	}
	apl.migrationContext.Log.Infof("Dropping magic cut-over table")
	return apl.dropTable(tableName)
}

// CreateAtomicCutOverSentryTable
func (apl *Applier) CreateAtomicCutOverSentryTable() error {
	if err := apl.DropAtomicCutOverSentryTableIfExists(); err != nil {
		return err
	}
	tableName := apl.migrationContext.GetOldTableName()

	query := fmt.Sprintf(`
		create /* gh-ost */ table %s.%s (
			id int auto_increment primary key
		) engine=%s comment='%s'`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(tableName),
		apl.migrationContext.TableEngine,
		atomicCutOverMagicHint,
	)
	apl.migrationContext.Log.Infof("Creating magic cut-over table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(tableName),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Magic cut-over table created")

	return nil
}

// InitAtomicCutOverWaitTimeout sets the cut-over session wait_timeout in order to reduce the
// time an unresponsive (but still connected) gh-ost process can hold the cut-over lock.
func (apl *Applier) InitAtomicCutOverWaitTimeout(tx *gosql.Tx) error {
	cutOverWaitTimeoutSeconds := apl.migrationContext.CutOverLockTimeoutSeconds * 3
	apl.migrationContext.Log.Infof("Setting cut-over idle timeout as %d seconds", cutOverWaitTimeoutSeconds)
	query := fmt.Sprintf(`set /* gh-ost */ session wait_timeout:=%d`, cutOverWaitTimeoutSeconds)
	_, err := tx.Exec(query)
	return err
}

// RevertAtomicCutOverWaitTimeout restores the original wait_timeout of the cut-over lock
// session, before its connection goes back to the pool.
func (apl *Applier) RevertAtomicCutOverWaitTimeout(tx *gosql.Tx) {
	apl.migrationContext.Log.Infof("Reverting cut-over idle timeout to %d seconds", apl.migrationContext.ApplierWaitTimeout)
	query := fmt.Sprintf(`set /* gh-ost */ session wait_timeout:=%d`, apl.migrationContext.ApplierWaitTimeout)
	if _, err := tx.Exec(query); err != nil {
		apl.migrationContext.Log.Errorf("failed to restore applier wait_timeout to %d seconds: %v",
			apl.migrationContext.ApplierWaitTimeout, err,
		)
	}
}

// AtomicCutOverMagicLock locks the original and magic tables, then waits on okToUnlockTable.
// Before releasing the lock, it makes sure that rename, if issued, either takes the original
// table ahead of any queued DML or can no longer run (see handOverLockToRename). A nil
// handoff is treated as an abort. It runs on conns.Lock, and checks on conns.Checks. If it
// had to release the lock without confirming that the RENAME was stopped, it reports
// ErrCutOverRenameNotStopped on tableUnlocked, and returns it. afterUnlock runs
// as soon as MySQL acknowledges UNLOCK TABLES, before session cleanup.
func (apl *Applier) AtomicCutOverMagicLock(sessionIdChan chan int64, tableLocked chan<- error, okToUnlockTable <-chan *AtomicCutOverRenameHandoff, tableUnlocked chan<- error, rename *atomicCutOverRename, conns *AtomicCutOverConns, prepareLock func(context.Context) error, afterUnlock func()) error {
	// However this ends, this session can no longer KILL the RENAME session afterwards.
	defer rename.releaseSession()

	// Not tied to the migration context: cancelling it would roll back the transaction, and
	// so release the lock, before the RENAME is dealt with.
	tx, err := conns.Lock.BeginTx(context.Background(), nil)
	if err != nil {
		tableLocked <- err
		return err
	}
	defer func() {
		sessionIdChan <- -1
		tableLocked <- fmt.Errorf("unexpected error in AtomicCutOverMagicLock(), injected to release blocking channel reads")
		tableUnlocked <- fmt.Errorf("unexpected error in AtomicCutOverMagicLock(), injected to release blocking channel reads")
		tx.Rollback()
		apl.DropAtomicCutOverSentryTableIfExists()
	}()

	var sessionId int64
	if err := tx.QueryRow(`select /* gh-ost */ connection_id()`).Scan(&sessionId); err != nil {
		tableLocked <- err
		return err
	}
	sessionIdChan <- sessionId

	lockResult := 0
	query := `select /* gh-ost */ get_lock(?, 0)`
	lockName := apl.GetSessionLockName(sessionId)
	apl.migrationContext.Log.Infof("Grabbing voluntary lock: %s", lockName)
	if err := tx.QueryRow(query, lockName).Scan(&lockResult); err != nil || lockResult != 1 {
		err := fmt.Errorf("unable to acquire lock %s", lockName)
		tableLocked <- err
		return err
	}

	tableLockTimeoutSeconds := apl.migrationContext.CutOverLockTimeoutSeconds * 2
	apl.migrationContext.Log.Infof("Setting LOCK timeout as %d seconds", tableLockTimeoutSeconds)
	query = fmt.Sprintf(`set /* gh-ost */ session lock_wait_timeout:=%d`, tableLockTimeoutSeconds)
	if _, err := tx.Exec(query); err != nil {
		tableLocked <- err
		return err
	}

	if err := apl.CreateAtomicCutOverSentryTable(); err != nil {
		tableLocked <- err
		return err
	}

	// Reserved before the table is locked, so that killing the RENAME never has to log in.
	killConn, restoreKillConn, err := apl.reserveKillConn()
	if err != nil {
		tableLocked <- err
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		restoreKillConn(ctx)
		_ = killConn.Close()
	}()

	refreshCtx, cancelRefresh := context.WithTimeout(apl.migrationContext.GetContext(), reserveAtomicCutOverConnsTimeout)
	err = prepareLock(refreshCtx)
	if err == nil {
		// The KILL session has been idle while the apply worker prepared.
		if pingErr := killConn.PingContext(refreshCtx); pingErr != nil {
			err = fmt.Errorf("reserved cut-over KILL connection was lost before locking the table: %w", pingErr)
		}
	}
	cancelRefresh()
	if err != nil {
		tableLocked <- err
		return err
	}

	if err := apl.InitAtomicCutOverWaitTimeout(tx); err != nil {
		tableLocked <- err
		return err
	}
	defer apl.RevertAtomicCutOverWaitTimeout(tx)

	query = fmt.Sprintf(`lock /* gh-ost */ tables %s.%s write, %s.%s write`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	apl.migrationContext.Log.Infof("Locking %s.%s, %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	apl.migrationContext.LockTablesStartTime = time.Now()
	if _, err := tx.Exec(query); err != nil {
		tableLocked <- err
		return err
	}
	apl.migrationContext.Log.Infof("Tables locked")
	tableLocked <- nil // No error.

	// From this point on, we are committed to UNLOCK TABLES. No matter what happens,
	// the UNLOCK must execute (or, alternatively, this connection dies, which gets the same impact)

	// The cut-over phase will proceed to apply remaining backlog onto ghost table,
	// and issue RENAME. We wait here until told to proceed.
	handoff := <-okToUnlockTable
	apl.migrationContext.Log.Infof("Will now proceed to drop magic table and unlock tables")

	// The magic table is here because we locked it. And we are the only ones allowed to drop it.
	// And in fact, we will:
	apl.migrationContext.Log.Infof("Dropping magic cut-over table")
	query = fmt.Sprintf(`drop /* gh-ost */ table if exists %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)

	if _, err := tx.Exec(query); err != nil {
		apl.migrationContext.Log.Errore(err)
		// We DO NOT return here because we must `UNLOCK TABLES`!
	}

	// Make sure the RENAME, not queued DML, gets the original table once it is unlocked.
	var handoffOutcome metrics.RenameHandoffOutcome
	var handoffDuration time.Duration
	renameSessionId := rename.SessionId()
	if renameSessionId > 0 {
		handoffStartTime := time.Now()
		switch {
		case handoff == nil || handoff.Abort:
			// Killing needs no metadata lock instrumentation, nor performance_schema at all, so
			// this holds with --skip-metadata-lock-check too.
			apl.migrationContext.Log.Infof("Cut-over attempt aborted; making sure rename session %d cannot run before releasing the lock", rename.SessionId())
			handoffOutcome = apl.killRenameSession(killConn, rename)
		case apl.migrationContext.IsOpenMetadataLockInstruments && !apl.migrationContext.SkipMetadataLockCheck:
			handoffOutcome = apl.handOverLockToRename(killConn, conns.Checks, rename, handoff.Deadline)
		}
		handoffDuration = time.Since(handoffStartTime)
	}
	// No KILL can follow, so the RENAME session may go back to the pool.
	rename.releaseSession()

	// Tables still locked
	apl.migrationContext.Log.Infof("Releasing lock from %s.%s, %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	query = `unlock /* gh-ost */ tables`
	_, err = tx.Exec(query)
	if err == nil && afterUnlock != nil {
		afterUnlock()
	}
	// Recorded after the unlock, so that emitting it does not extend the lock.
	if handoffOutcome != "" {
		metrics.RecordCutOverRenameHandoff(apl.migrationContext.Metrics, handoffOutcome, handoffDuration)
	}
	if handoffOutcome == metrics.RenameHandoffKillTimedOut {
		if err != nil {
			apl.migrationContext.Log.Errore(err)
		}
		err = fmt.Errorf("%w: rename session %d may have swapped, or may still swap, %s and %s after writes reached %s, and the new table would then be missing them; not retrying, check whether the tables were swapped before resuming or cleaning up",
			ErrCutOverRenameNotStopped, renameSessionId,
			sql.EscapeName(apl.migrationContext.OriginalTableName),
			sql.EscapeName(apl.migrationContext.GetGhostTableName()),
			sql.EscapeName(apl.migrationContext.OriginalTableName),
		)
		tableUnlocked <- err
		return apl.migrationContext.Log.Errore(err)
	}
	if err != nil {
		tableUnlocked <- err
		return apl.migrationContext.Log.Errore(err)
	}
	apl.migrationContext.Log.Infof("Tables unlocked")
	tableUnlocked <- nil
	return nil
}

// handOverLockToRename runs while the cut-over lock is still held and the magic table has
// been dropped. It makes sure that UNLOCK TABLES hands the original table to the RENAME rather
// than to queued DML, which would be lost once the RENAME swaps the tables (see
// https://github.com/github/gh-ost/pull/1536). It returns as soon as one of these holds:
//   - the RENAME is waiting for the metadata lock on the original table: unlocking is safe;
//   - the RENAME is known to have ended on the server, e.g. because it hit its
//     lock_wait_timeout: there is nothing to hand over, so the lock must be released right
//     away;
//   - the RENAME lost its connection, or the deadline passed, or the migration was aborted,
//     or checking failed in a way that repeating cannot fix (see isRetryableCheckError),
//     without either of the above: the RENAME session is killed, so that it cannot run after
//     DML has reached the original table.
//
// The RENAME is always checked at least once, and for at least renameHandoffMinWait, before
// it is killed for missing the deadline. A check may overrun the deadline by up to
// renameMetadataLockQueryTimeout. killConn is the connection to kill the RENAME on, if need
// be, and checks the connection to check on. It returns the outcome, one of the
// metrics.RenameHandoff* values.
func (apl *Applier) handOverLockToRename(killConn *gosql.Conn, checks rowQuerier, rename *atomicCutOverRename, deadline time.Time) metrics.RenameHandoffOutcome {
	ctx := apl.migrationContext.GetContext()
	sessionId := rename.SessionId()
	if minDeadline := time.Now().Add(renameHandoffMinWait); deadline.Before(minDeadline) {
		deadline = minDeadline
	}
	pollInterval := renameMetadataLockMinPollInterval
	var lastErr error
	for {
		if rename.hasReturned() {
			if rename.endedOnServer() {
				apl.migrationContext.Log.Infof("Rename session %d has already returned; releasing the lock without waiting for it", sessionId)
				return metrics.RenameHandoffRenameReturned
			}
			apl.migrationContext.Log.Errorf("Rename session %d lost its connection (%v), but the RENAME may still be running on the server; killing it before releasing the lock", sessionId, rename.err)
			return apl.killRenameSession(killConn, rename)
		}
		if lastErr = apl.ExpectMetadataLock(ctx, checks, sessionId, renameMetadataLockQueryTimeout); lastErr == nil {
			apl.migrationContext.Log.Infof("Rename session %d is pending lock on the original table", sessionId)
			return metrics.RenameHandoffConfirmed
		}
		untilDeadline := time.Until(deadline)
		if untilDeadline <= 0 || ctx.Err() != nil || !isRetryableCheckError(lastErr) {
			break
		}
		pause := time.NewTimer(min(pollInterval, untilDeadline))
		select {
		case <-rename.Returned():
		case <-ctx.Done():
		case <-pause.C:
		}
		pause.Stop()
		pollInterval = min(2*pollInterval, renameMetadataLockMaxPollInterval)
	}
	when := "by its deadline"
	switch {
	case ctx.Err() != nil:
		when = "before the migration was aborted"
	case !isRetryableCheckError(lastErr):
		when = "as checking failed"
	}
	apl.migrationContext.Log.Errorf("Could not confirm that rename session %d is pending lock on the original table %s (last check: %v); killing it before releasing the lock", sessionId, when, lastErr)
	return apl.killRenameSession(killConn, rename)
}

// reserveKillConn reserves the connection that the cut-over lock session kills the RENAME
// on, and checks that it is alive. It is called before the table is locked: so killing never
// has to log in, which can be slow on an overloaded server, nor wait for the applier's shared
// pool. And it is not the lock session's own connection, so that a KILL can be given a
// deadline: when one is reached, the driver closes the connection, which must not be the one
// holding the lock.
func (apl *Applier) reserveKillConn() (conn *gosql.Conn, restore func(context.Context), err error) {
	if apl.killDB == nil {
		return nil, nil, errors.New("the cut-over kill connection pool is not open; InitDBConnections was not called")
	}
	ctx, cancel := context.WithTimeout(context.Background(), reserveKillConnTimeout)
	defer cancel()
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		conn, err := apl.killDB.Conn(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to reserve the cut-over kill connection: %w", err)
		}
		// An idle connection may have been closed by the server meanwhile: find out now, before
		// the table is locked. A dead connection is discarded, and another one opened. The kill
		// connection then waits, idle, until the handoff, so its idle timeout is raised to
		// cover that wait.
		if lastErr = conn.PingContext(ctx); lastErr == nil {
			restore, lastErr = keepIdleSessionAlive(ctx, conn, apl.reservedSessionIdleTimeoutSeconds())
		}
		if lastErr != nil {
			_ = conn.Close()
			continue
		}
		restore, err = apl.prepareCutOverThreadPoolPriority(ctx, conn, restore)
		if err != nil {
			_ = conn.Close()
			return nil, nil, fmt.Errorf("failed to configure cut-over kill connection priority: %w", err)
		}
		return conn, restore, nil
	}
	return nil, nil, fmt.Errorf("failed to reserve the cut-over kill connection: %w", lastErr)
}

// killRenameSession kills the RENAME session on killConn, and returns once the server
// confirms that the session is gone, or after killedRenameGracePeriod. The RENAME returning
// to gh-ost is not enough: KILL closes the RENAME's connection, and a RENAME whose client is
// gone may still be on the server. Only ER_NO_SUCH_THREAD in reply to a KILL confirms it, so
// the KILL is repeated until then. The RENAME session stays out of the connection pool until
// the lock session is done (see AtomicCutoverRename), so these KILLs cannot reach unrelated
// work. It returns the outcome, one of the metrics.RenameHandoff* values.
func (apl *Applier) killRenameSession(killConn *gosql.Conn, rename *atomicCutOverRename) metrics.RenameHandoffOutcome {
	sessionId := rename.SessionId()
	if rename.hasReturned() && rename.endedOnServer() {
		apl.migrationContext.Log.Infof("Rename session %d has already returned; nothing to kill", sessionId)
		return metrics.RenameHandoffRenameReturned
	}
	query := fmt.Sprintf(`kill /* gh-ost */ %d`, sessionId)
	giveUp := time.Now().Add(killedRenameGracePeriod)
	killed := false
	var lastErr error
	for {
		remaining := time.Until(giveUp)
		if remaining <= 0 {
			apl.migrationContext.Log.Errorf("Rename session %d is still present %s after trying to kill it (last error: %v); releasing the lock anyway", sessionId, killedRenameGracePeriod, lastErr)
			return metrics.RenameHandoffKillTimedOut
		}
		// Each KILL is bounded by what is left of the grace period, even on a server that stops
		// answering. When the deadline is reached, the driver closes killConn, not the lock
		// session's connection, so the table stays locked until the lock session unlocks it.
		ctx, cancel := context.WithTimeout(context.Background(), remaining)
		err := execKill(ctx, killConn, query)
		cancel()
		var mysqlErr *drivermysql.MySQLError
		switch {
		case errors.As(err, &mysqlErr) && mysqlErr.Number == 1094: // ER_NO_SUCH_THREAD
			if killed {
				apl.migrationContext.Log.Infof("Rename session %d is gone after being killed", sessionId)
				return metrics.RenameHandoffRenameKilled
			}
			apl.migrationContext.Log.Infof("Rename session %d had already ended", sessionId)
			return metrics.RenameHandoffRenameReturned
		case err == nil:
			killed = true
		case errors.As(err, &mysqlErr):
			// The server refused the KILL, e.g. for lack of privileges: it did not run.
			lastErr = err
		default:
			// The KILL timed out, or killConn broke. It may have been sent, and may still arrive
			// after the RENAME's connection went back to the pool, so the RENAME must discard it.
			// killConn cannot be used anymore, so there is no point in trying again.
			rename.discardSession()
			apl.migrationContext.Log.Errorf("Could not kill rename session %d: %v; releasing the lock anyway", sessionId, err)
			return metrics.RenameHandoffKillTimedOut
		}
		time.Sleep(renameMetadataLockMinPollInterval)
	}
}

// setRenameLockWaitTimeout applies the RENAME session timeout. Tests replace it to
// simulate a stalled client socket while the lock and kill connections stay healthy.
var setRenameLockWaitTimeout = func(ctx context.Context, tx *gosql.Tx, seconds int64) error {
	_, err := tx.ExecContext(ctx, fmt.Sprintf(`set /* gh-ost */ session lock_wait_timeout:=%d`, seconds))
	return err
}

// AtomicCutoverRename issues the atomic RENAME, which is expected to block behind the
// cut-over lock, on conn, and reports on rename. It holds on to conn, and with it the RENAME
// session, until the lock session is done with it (see atomicCutOverRename.releaseSession),
// and discards conn if a KILL may still arrive (see atomicCutOverRename.discardSession): a
// KILL meant for the RENAME must never reach a session that was handed to other work. The
// caller releases conn.
func (apl *Applier) AtomicCutoverRename(ctx context.Context, sessionIdChan chan int64, tablesRenamed chan<- error, rename *atomicCutOverRename, conn *gosql.Conn) error {
	var tx *gosql.Tx
	var renameIssued bool
	var renameErr error
	defer func() {
		rename.finish(renameIssued, renameErr)
		sessionIdChan <- -1
		tablesRenamed <- fmt.Errorf("unexpected error in AtomicCutoverRename(), injected to release blocking channel reads")
		<-rename.lockSessionDone
		if tx != nil {
			tx.Rollback()
		}
		if ctx.Err() != nil || rename.discard.Load() {
			// Returning driver.ErrBadConn makes database/sql close the connection, rather than
			// give it back to the pool on release.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	var err error
	if tx, err = conn.BeginTx(ctx, nil); err != nil {
		return err
	}
	var sessionId int64
	if err := tx.QueryRowContext(ctx, `select /* gh-ost */ connection_id()`).Scan(&sessionId); err != nil {
		return err
	}
	rename.sessionId.Store(sessionId)
	sessionIdChan <- sessionId

	apl.migrationContext.Log.Infof("Setting RENAME timeout as %d seconds", apl.migrationContext.CutOverLockTimeoutSeconds)
	if err := setRenameLockWaitTimeout(ctx, tx, apl.migrationContext.CutOverLockTimeoutSeconds); err != nil {
		return err
	}

	query := fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s, %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.OriginalTableName),
	)
	apl.migrationContext.Log.Infof("Issuing and expecting this to block: %s", query)
	renameIssued = true
	if _, renameErr = tx.ExecContext(ctx, query); renameErr != nil {
		tablesRenamed <- renameErr
		return apl.migrationContext.Log.Errore(renameErr)
	}
	tablesRenamed <- nil
	apl.migrationContext.Log.Infof("Tables renamed")
	return nil
}

func (apl *Applier) ShowStatusVariable(variableName string) (result int64, err error) {
	query := fmt.Sprintf(`show /* gh-ost */ global status like '%s'`, variableName)
	if err := apl.db.QueryRow(query).Scan(&variableName, &result); err != nil {
		return 0, err
	}
	return result, nil
}

// updateModifiesUniqueKeyColumns checks whether a UPDATE DML event actually
// modifies values of the migration's unique key (the iterated key). This will call
// for special handling.
func (apl *Applier) updateModifiesUniqueKeyColumns(dmlEvent *binlog.BinlogDMLEvent) (modifiedColumn string, isModified bool) {
	for _, column := range apl.migrationContext.UniqueKey.Columns.Columns() {
		tableOrdinal := apl.migrationContext.OriginalTableColumns.Ordinals[column.Name]
		whereColumnValue := dmlEvent.WhereColumnValues.AbstractValues()[tableOrdinal]
		newColumnValue := dmlEvent.NewColumnValues.AbstractValues()[tableOrdinal]

		if !reflect.DeepEqual(whereColumnValue, newColumnValue) {
			return column.Name, true
		}
	}
	return "", false
}

// buildDMLEventQuery creates a query to operate on the ghost table, based on an intercepted binlog
// event entry on the original table.
func (apl *Applier) buildDMLEventQuery(dmlEvent *binlog.BinlogDMLEvent) []*dmlBuildResult {
	switch dmlEvent.DML {
	case binlog.DeleteDML:
		{
			query, uniqueKeyArgs, err := apl.dmlDeleteQueryBuilder.BuildQuery(dmlEvent.WhereColumnValues.AbstractValues())
			return []*dmlBuildResult{newDmlBuildResult(query, uniqueKeyArgs, -1, err)}
		}
	case binlog.InsertDML:
		{
			query, sharedArgs, err := apl.dmlInsertQueryBuilder.BuildQuery(dmlEvent.NewColumnValues.AbstractValues())
			return []*dmlBuildResult{newDmlBuildResult(query, sharedArgs, 1, err)}
		}
	case binlog.UpdateDML:
		{
			if _, isModified := apl.updateModifiesUniqueKeyColumns(dmlEvent); isModified {
				// Keep the original UPDATE intact so a rolled-back batch can be retried.
				event := *dmlEvent
				event.DML = binlog.DeleteDML
				results := apl.buildDMLEventQuery(&event)
				event.DML = binlog.InsertDML
				return append(results, apl.buildDMLEventQuery(&event)...)
			}
			query, updateArgs, err := apl.dmlUpdateQueryBuilder.BuildQuery(dmlEvent.NewColumnValues.AbstractValues(), dmlEvent.WhereColumnValues.AbstractValues())
			args := sqlutils.Args()
			args = append(args, updateArgs...)
			return []*dmlBuildResult{newDmlBuildResult(query, args, 0, err)}
		}
	}
	return []*dmlBuildResult{newDmlBuildResultError(fmt.Errorf("unknown dml event type: %+v", dmlEvent.DML))}
}

// executeBatchWithWarningChecking executes a batch of DML statements with SHOW WARNINGS
// interleaved after each statement to detect warnings from any statement in the batch.
// This is used when PanicOnWarnings is enabled to ensure warnings from middle statements
// are not lost (SHOW WARNINGS only shows warnings from the last statement in a multi-statement batch).
type dmlBatchQuerier interface {
	QueryContext(context.Context, string, ...any) (*gosql.Rows, error)
}

func (apl *Applier) executeBatchWithWarningChecking(ctx context.Context, tx dmlBatchQuerier, buildResults []*dmlBuildResult) (int64, error) {
	// Build query with interleaved SHOW WARNINGS: stmt1; SHOW WARNINGS; stmt2; SHOW WARNINGS; ...
	var queryBuilder strings.Builder
	args := make([]interface{}, 0)

	for _, buildResult := range buildResults {
		queryBuilder.WriteString(buildResult.query)
		queryBuilder.WriteString(";\nSHOW WARNINGS;\n")
		args = append(args, buildResult.args...)
	}

	query := queryBuilder.String()

	// Execute the multi-statement query
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("%w; query=%s; args=%+v", err, query, args)
	}
	defer rows.Close()

	var totalDelta int64

	// QueryContext with multi-statement queries returns rows positioned at the first result set
	// that produces rows (i.e., the first SHOW WARNINGS), automatically skipping DML results.
	// Verify we're at a SHOW WARNINGS result set (should have 3 columns: Level, Code, Message)
	cols, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("failed to get columns: %w", err)
	}

	// If somehow we're not at a result set with columns, try to advance
	if len(cols) == 0 {
		if !rows.NextResultSet() {
			return 0, fmt.Errorf("expected SHOW WARNINGS result set after first statement")
		}
	}

	// Compile regex once before loop to avoid performance penalty and handle errors properly
	migrationKeyRegex, err := apl.compileMigrationKeyWarningRegex()
	if err != nil {
		return 0, err
	}

	// Iterate through SHOW WARNINGS result sets.
	// DML statements don't create navigable result sets, so we move directly between SHOW WARNINGS.
	// Pattern: [at SHOW WARNINGS #1] -> read warnings -> NextResultSet() -> [at SHOW WARNINGS #2] -> ...
	for i := 0; i < len(buildResults); i++ {
		// We can't get exact rows affected with QueryContext (needed for reading SHOW WARNINGS).
		// Use the theoretical delta (+1 for INSERT, -1 for DELETE, 0 for UPDATE) as an approximation.
		// This may be inaccurate (e.g., INSERT IGNORE with duplicate affects 0 rows but we count +1).
		totalDelta += buildResults[i].rowsDelta

		// Read warnings from this statement's SHOW WARNINGS result set
		var sqlWarnings []string
		for rows.Next() {
			var level, message string
			var code int
			if err := rows.Scan(&level, &code, &message); err != nil {
				// Scan failure means we cannot reliably read warnings.
				// Since PanicOnWarnings is a safety feature, we must fail hard rather than silently skip.
				return 0, fmt.Errorf("failed to scan SHOW WARNINGS for statement %d: %w", i+1, err)
			}

			if strings.Contains(message, "Duplicate entry") && migrationKeyRegex.MatchString(message) {
				// Duplicate entry on migration unique key is expected during binlog replay
				// (row was already copied during bulk copy phase)
				continue
			}
			sqlWarnings = append(sqlWarnings, fmt.Sprintf("%s: %s (%d)", level, message, code))
		}

		// Check for errors that occurred while iterating through warnings
		if err := rows.Err(); err != nil {
			return 0, fmt.Errorf("error reading SHOW WARNINGS result set for statement %d: %w", i+1, err)
		}

		if len(sqlWarnings) > 0 {
			return 0, fmt.Errorf("warnings detected in statement %d of %d: %v", i+1, len(buildResults), sqlWarnings)
		}

		// Move to the next statement's SHOW WARNINGS result set
		// For the last statement, there's no next result set
		// DML statements don't create result sets, so we only need one NextResultSet call
		// to move from SHOW WARNINGS #N to SHOW WARNINGS #(N+1)
		if i < len(buildResults)-1 {
			if !rows.NextResultSet() {
				if err := rows.Err(); err != nil {
					return 0, fmt.Errorf("error moving to SHOW WARNINGS for statement %d: %w", i+2, err)
				}
				return 0, fmt.Errorf("expected SHOW WARNINGS result set for statement %d", i+2)
			}
		}
	}

	return totalDelta, nil
}

// ApplyDMLEventQueries applies multiple DML queries onto the _ghost_ table
func (apl *Applier) ApplyDMLEventQueries(dmlEvents [](*binlog.BinlogDMLEvent)) error {
	ctx := context.Background()
	conn, err := apl.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return apl.applyDMLEventQueries(ctx, conn, dmlEvents, nil)
}

func (apl *Applier) applyDMLEventQueries(ctx context.Context, conn *gosql.Conn, dmlEvents []*binlog.BinlogDMLEvent, apply *cutOverApply) error {
	var totalDelta int64
	err := func() error {
		sessionQuery := "SET /* gh-ost */ SESSION time_zone = '+00:00'"
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())
		if _, err := conn.ExecContext(ctx, sessionQuery); err != nil {
			return err
		}

		batch, commit, rollback, err := beginDMLBatch(ctx, conn, apply)
		if err != nil {
			return err
		}
		defer rollback()

		buildResults := make([]*dmlBuildResult, 0, len(dmlEvents))
		nArgs := 0
		for _, dmlEvent := range dmlEvents {
			for _, buildResult := range apl.buildDMLEventQuery(dmlEvent) {
				if buildResult.err != nil {
					return buildResult.err
				}
				nArgs += len(buildResult.args)
				buildResults = append(buildResults, buildResult)
			}
		}

		// When PanicOnWarnings is enabled, we need to check warnings after each statement
		// in the batch. SHOW WARNINGS only shows warnings from the last statement in a
		// multi-statement query, so we interleave SHOW WARNINGS after each DML statement.
		if apl.migrationContext.PanicOnWarnings {
			queryStartTime := time.Now()
			totalDelta, err = apl.executeBatchWithWarningChecking(ctx, batch, buildResults)
			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "target", "binlog_apply", time.Since(queryStartTime), err)
			if err != nil {
				return err
			}
		} else {
			// Fast path: batch together DML queries into multi-statements to minimize network trips.
			// We use the raw driver connection to access the rows affected for each statement.
			queryStartTime := time.Now()
			execErr := conn.Raw(func(driverConn any) error {
				ex := driverConn.(driver.ExecerContext)
				nvc := driverConn.(driver.NamedValueChecker)

				multiArgs := make([]driver.NamedValue, 0, nArgs)
				multiQueryBuilder := strings.Builder{}
				for _, buildResult := range buildResults {
					for _, arg := range buildResult.args {
						nv := driver.NamedValue{Value: driver.Value(arg)}
						nvc.CheckNamedValue(&nv)
						multiArgs = append(multiArgs, nv)
					}

					multiQueryBuilder.WriteString(buildResult.query)
					multiQueryBuilder.WriteString(";\n")
				}

				res, err := ex.ExecContext(ctx, multiQueryBuilder.String(), multiArgs)
				if err != nil {
					err = fmt.Errorf("%w; query=%s; args=%+v", err, multiQueryBuilder.String(), multiArgs)
					return err
				}

				mysqlRes := res.(drivermysql.Result)

				// each DML is either a single insert (delta +1), update (delta +0) or delete (delta -1).
				// multiplying by the rows actually affected (either 0 or 1) will give an accurate row delta for this DML event
				for i, rowsAffected := range mysqlRes.AllRowsAffected() {
					totalDelta += buildResults[i].rowsDelta * rowsAffected
				}
				return nil
			})

			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "target", "binlog_apply", time.Since(queryStartTime), execErr)
			if execErr != nil {
				return execErr
			}
		}

		return commit()
	}()

	if err != nil {
		return apl.migrationContext.Log.Errore(err)
	}
	// no error
	atomic.AddInt64(&apl.migrationContext.TotalDMLEventsApplied, int64(len(dmlEvents)))
	if apl.migrationContext.CountTableRows {
		atomic.AddInt64(&apl.migrationContext.RowsDeltaEstimate, totalDelta)
	}
	apl.migrationContext.Log.Debugf("ApplyDMLEventQueries() applied %d events in one transaction", len(dmlEvents))
	return nil
}

func (apl *Applier) Teardown() {
	apl.migrationContext.Log.Debugf("Tearing down...")
	apl.releaseMigrationLock()
	apl.db.Close()
	apl.singletonDB.Close()
	if apl.killDB != nil {
		apl.killDB.Close()
	}
	if apl.cutOverDB != nil {
		apl.cutOverDB.Close()
	}
	if apl.cutOverApplyDB != nil {
		apl.cutOverApplyDB.Close()
	}
	atomic.StoreInt64(&apl.finishedMigrating, 1)
}

// checkQueryLimits bounds a check query by timeout. It returns a context with that deadline,
// and a slightly shorter server-side limit, in milliseconds, for MAX_EXECUTION_TIME. The
// server then usually gives up first: it returns an error and the connection stays usable.
// When the context gives up first, the driver discards the connection, and opening a new one
// can be slow on an overloaded server.
func checkQueryLimits(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc, int64) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	return ctx, cancel, max((timeout * 4 / 5).Milliseconds(), 1)
}

// ExpectMetadataLock expects the given session to be waiting for an exclusive metadata lock
// on the original table. The check runs on conn, and is bounded by timeout.
func (apl *Applier) ExpectMetadataLock(ctx context.Context, conn rowQuerier, sessionId int64, timeout time.Duration) error {
	ctx, cancel, serverTimeoutMillis := checkQueryLimits(ctx, timeout)
	defer cancel()
	query := fmt.Sprintf(`
		select /*+ MAX_EXECUTION_TIME(%d) */ /* gh-ost */ m.owner_thread_id
			from performance_schema.metadata_locks m join performance_schema.threads t
			on m.owner_thread_id=t.thread_id
			where m.object_type = 'TABLE' and m.object_schema = ? and m.object_name = ?
			and m.lock_type = 'EXCLUSIVE' and m.lock_status = 'PENDING'
			and t.processlist_id = ?
			limit 1
	`, serverTimeoutMillis)
	var ownerThreadId int64
	err := conn.QueryRowContext(ctx, query, apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName, sessionId).Scan(&ownerThreadId)
	if errors.Is(err, gosql.ErrNoRows) {
		return notFoundError{fmt.Sprintf("PENDING metadata lock on original table: `%s`.`%s`", apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName)}
	}
	return err
}
