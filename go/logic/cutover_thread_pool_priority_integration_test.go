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
			db.SetMaxOpenConns(4)
			db.SetMaxIdleConns(4)
			killDB, err := gosql.Open("mysql", dsn)
			require.NoError(t, err)
			defer killDB.Close()
			killDB.SetMaxOpenConns(1)

			apl := NewApplier(newTestMigrationContext())
			apl.cutOverDB = db
			apl.cutOverApplyDB = db
			apl.killDB = killDB
			readMode := func(conn *gosql.Conn) string {
				var name, mode string
				err := conn.QueryRowContext(ctx, "SHOW SESSION VARIABLES LIKE 'thread_pool_high_prio_mode'").Scan(&name, &mode)
				if tc.image == "mysql:8.4" {
					require.ErrorIs(t, err, gosql.ErrNoRows)
				} else {
					require.NoError(t, err)
				}
				return mode
			}
			sessionID := func(conn *gosql.Conn) int64 {
				var id int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
				return id
			}
			reserve := func(pool *gosql.DB) *gosql.Conn {
				conn, err := pool.Conn(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			originalModes := make(map[int64]string)
			initial := []*gosql.Conn{reserve(db), reserve(db), reserve(db), reserve(db), reserve(killDB)}
			for _, conn := range initial {
				originalModes[sessionID(conn)] = readMode(conn)
				require.NoError(t, conn.Close())
			}
			for attempt := 0; attempt < 2; attempt++ {
				conns, err := apl.ReserveAtomicCutOverConns(ctx)
				require.NoError(t, err)
				t.Cleanup(conns.Release)
				kill, restoreKill, err := apl.reserveKillConn()
				require.NoError(t, err)
				t.Cleanup(func() { _ = kill.Close() })
				for _, conn := range []*gosql.Conn{conns.Lock, conns.Rename, conns.Checks, conns.Apply, kill} {
					original, reused := originalModes[sessionID(conn)]
					require.True(t, reused, "reservation must reuse a session with a recorded original value")
					want := original
					if tc.enabled {
						require.NotEqual(t, "statements", original)
						want = "statements"
					}
					require.Equal(t, want, readMode(conn))
				}
				conns.Release()
				restoreKill(ctx)
				require.NoError(t, kill.Close())

				released := []*gosql.Conn{reserve(db), reserve(db), reserve(db), reserve(db), reserve(killDB)}
				for _, conn := range released {
					original, reused := originalModes[sessionID(conn)]
					require.True(t, reused, "restoration must preserve a healthy session")
					require.Equal(t, original, readMode(conn))
					require.NoError(t, conn.Close())
				}
			}
		})
	}
}
