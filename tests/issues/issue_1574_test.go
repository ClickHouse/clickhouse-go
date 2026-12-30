package issues

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// faultConn1574 wraps net.Conn to inject deterministic pre-write failures or
// post-write read drops while keeping control over the underlying TCP socket.
type faultConn1574 struct {
	net.Conn
	raw net.Conn

	armReadDrop       atomic.Bool
	firstReadConsumed atomic.Bool
	armWriteFail      atomic.Bool

	wroteBytes atomic.Bool
}

func (c *faultConn1574) Write(p []byte) (int, error) {
	if c.armWriteFail.CompareAndSwap(true, false) {
		return 0, &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}
	}
	if c.armReadDrop.Load() && len(p) > 0 {
		c.wroteBytes.Store(true)
	}
	return c.Conn.Write(p)
}

func (c *faultConn1574) dropErr() error {
	return &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
}

func (c *faultConn1574) Read(p []byte) (int, error) {
	if c.armReadDrop.Load() && c.wroteBytes.Load() {
		if c.firstReadConsumed.CompareAndSwap(false, true) {
			// Wait for the server to finish and begin replying before dropping
			// the read side, so server-side execution (e.g. INSERT) completes.
			_, _ = c.Conn.Read(p)
		}
		return 0, c.dropErr()
	}
	n, err := c.Conn.Read(p)
	// Also intercept a Peek/Read that entered c.Conn.Read before armReadDrop was set
	// (e.g. net/http's idle persistConn.readLoop waiting on Peek(1) across queries).
	if c.armReadDrop.Load() && c.wroteBytes.Load() {
		c.firstReadConsumed.Store(true)
		return 0, c.dropErr()
	}
	return n, err
}

func (c *faultConn1574) startBreakOnRead() {
	c.wroteBytes.Store(false)
	c.firstReadConsumed.Store(false)
	c.armReadDrop.Store(true)
}

func issue1574OpenTestDB(
	t *testing.T,
	env clickhouse_tests.ClickHouseTestEnvironment,
	protocol clickhouse.Protocol,
	onDial func(dialNum int32, conn *faultConn1574),
) *sql.DB {
	t.Helper()
	return issue1574OpenTestDBWithDialErr(t, env, protocol, onDial, nil)
}

func issue1574OpenFaultDB(t *testing.T, ctx context.Context, env clickhouse_tests.ClickHouseTestEnvironment, protocol clickhouse.Protocol) (*sql.DB, *faultConn1574, *atomic.Int32) {
	t.Helper()

	var (
		dialCount atomic.Int32
		first     atomic.Pointer[faultConn1574]
	)
	db := issue1574OpenTestDB(t, env, protocol, func(dialNum int32, fc *faultConn1574) {
		dialCount.Store(dialNum)
		if dialNum == 1 {
			first.Store(fc)
		}
	})
	require.NoError(t, db.PingContext(ctx))
	require.Equal(t, int32(1), dialCount.Load())
	return db, first.Load(), &dialCount
}

func issue1574CheckReadDrop(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.NotErrorIs(t, err, driver.ErrBadConn)
	require.ErrorIs(t, err, syscall.ECONNRESET)
}

func issue1574CheckPool(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var one uint64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT 1").Scan(&one))
	assert.Equal(t, uint64(1), one)
}

func issue1574OpenTestDBWithDialErr(
	t *testing.T,
	env clickhouse_tests.ClickHouseTestEnvironment,
	protocol clickhouse.Protocol,
	onDial func(dialNum int32, conn *faultConn1574),
	beforeDial func(dialNum int32) error,
) *sql.DB {
	t.Helper()

	opts := clickhouse_tests.ClientOptionsFromEnv(
		env,
		clickhouse_tests.TestClientDefaultSettings(env),
		protocol == clickhouse.HTTP,
	)

	var dials atomic.Int32
	opts.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
		dialNum := dials.Add(1)
		if beforeDial != nil {
			if err := beforeDial(dialNum); err != nil {
				return nil, err
			}
		}
		raw, err := (&net.Dialer{Timeout: opts.DialTimeout}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}

		// DialContext replaces opts.TLS on Native; wrap after TLS handshake so
		// handshake packets aren't intercepted by Read/Write fault flags.
		netConn := net.Conn(raw)
		if opts.Protocol == clickhouse.Native && opts.TLS != nil {
			cfg := opts.TLS.Clone()
			if cfg.ServerName == "" {
				host, _, splitErr := net.SplitHostPort(addr)
				if splitErr != nil {
					host = addr
				}
				cfg.ServerName = host
			}
			tlsConn := tls.Client(raw, cfg)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = raw.Close()
				return nil, err
			}
			netConn = tlsConn
		}

		fc := &faultConn1574{Conn: netConn, raw: raw}
		if onDial != nil {
			onDial(dialNum, fc)
		}
		return fc, nil
	}

	db := sql.OpenDB(clickhouse.Connector(&opts))
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func issue1574OpenAdminDB(
	t *testing.T,
	env clickhouse_tests.ClickHouseTestEnvironment,
	protocol clickhouse.Protocol,
) *sql.DB {
	t.Helper()

	opts := clickhouse_tests.ClientOptionsFromEnv(
		env,
		clickhouse_tests.TestClientDefaultSettings(env),
		protocol == clickhouse.HTTP,
	)
	db := clickhouse.OpenDB(&opts)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func issue1574PrepareTable(t *testing.T, ctx context.Context, adminDB *sql.DB, table string) {
	t.Helper()
	_, err := adminDB.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
	require.NoError(t, err)
	_, err = adminDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (a UInt64, b UInt8) ENGINE = MergeTree ORDER BY tuple()", table))
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = adminDB.ExecContext(cleanupCtx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
	})
}

// issue1574Context returns a context with a deadline of its own for one subtest, so the
// time that the earlier subtests took does not count against it.
func issue1574Context(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func Test1574_NoRetryAfterQuerySent(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%s Protocol", protocol), func(t *testing.T) {
			adminDB := issue1574OpenAdminDB(t, env, protocol)

			t.Run("ExecContext does not retry after query sent", func(t *testing.T) {
				ctx := issue1574Context(t)
				table := fmt.Sprintf("issue_1574_exec_%s", protocol)
				issue1574PrepareTable(t, ctx, adminDB, table)
				db, conn, dials := issue1574OpenFaultDB(t, ctx, env, protocol)
				conn.startBreakOnRead()

				_, err := db.ExecContext(ctx, fmt.Sprintf(
					"INSERT INTO %s SELECT number, toUInt8(number) FROM numbers(10)", table,
				))
				issue1574CheckReadDrop(t, err)
				assert.Equal(t, int32(1), dials.Load())

				var rows uint64
				require.NoError(t, adminDB.QueryRowContext(ctx, fmt.Sprintf("SELECT count() FROM %s", table)).Scan(&rows))
				assert.LessOrEqual(t, rows, uint64(10))
				issue1574CheckPool(t, ctx, db)
			})

			t.Run("ExecContext async insert does not retry after query sent", func(t *testing.T) {
				t.Setenv("CLICKHOUSE_QUORUM_INSERT", "0")
				ctx := issue1574Context(t)
				table := fmt.Sprintf("issue_1574_async_%s", protocol)
				issue1574PrepareTable(t, ctx, adminDB, table)
				db, conn, dials := issue1574OpenFaultDB(t, ctx, env, protocol)
				conn.startBreakOnRead()

				asyncCtx := clickhouse.Context(ctx, clickhouse.WithAsync(true))
				_, err := db.ExecContext(asyncCtx, fmt.Sprintf(
					"INSERT INTO %s (a, b) VALUES (1, 1), (2, 2), (3, 3)", table,
				))
				issue1574CheckReadDrop(t, err)
				assert.Equal(t, int32(1), dials.Load())

				var rows uint64
				require.NoError(t, adminDB.QueryRowContext(ctx, fmt.Sprintf("SELECT count() FROM %s", table)).Scan(&rows))
				assert.LessOrEqual(t, rows, uint64(3))
				issue1574CheckPool(t, ctx, db)
			})

			t.Run("QueryContext does not retry after query sent", func(t *testing.T) {
				ctx := issue1574Context(t)
				db, conn, dials := issue1574OpenFaultDB(t, ctx, env, protocol)
				conn.startBreakOnRead()

				rows, err := db.QueryContext(ctx, "SELECT number FROM numbers(10)")
				if rows != nil {
					require.NoError(t, rows.Close())
				}
				issue1574CheckReadDrop(t, err)
				assert.Equal(t, int32(1), dials.Load())
				issue1574CheckPool(t, ctx, db)
			})

			t.Run("QueryContext without result set runs once and keeps the connection", func(t *testing.T) {
				ctx := issue1574Context(t)
				table := fmt.Sprintf("issue_1574_noresult_%s", protocol)
				issue1574PrepareTable(t, ctx, adminDB, table)
				db, _, dials := issue1574OpenFaultDB(t, ctx, env, protocol)

				rows, err := db.QueryContext(ctx, fmt.Sprintf(
					"INSERT INTO %s SELECT number, toUInt8(number) FROM numbers(10)", table,
				))
				if err == nil {
					require.NoError(t, rows.Close())
				} else {
					require.ErrorIs(t, err, io.EOF)
				}

				var count uint64
				require.NoError(t, adminDB.QueryRowContext(ctx, fmt.Sprintf("SELECT count() FROM %s", table)).Scan(&count))
				assert.Equal(t, uint64(10), count)
				issue1574CheckPool(t, ctx, db)
				assert.Equal(t, int32(1), dials.Load())
			})

			t.Run("PrepareContext does not retry after query sent", func(t *testing.T) {
				ctx := issue1574Context(t)
				table := fmt.Sprintf("issue_1574_prepare_%s", protocol)
				issue1574PrepareTable(t, ctx, adminDB, table)
				db, conn, dials := issue1574OpenFaultDB(t, ctx, env, protocol)
				conn.startBreakOnRead()

				stmt, err := db.PrepareContext(ctx, fmt.Sprintf("INSERT INTO %s (a, b) VALUES (?, ?)", table))
				if stmt != nil {
					require.NoError(t, stmt.Close())
				}
				issue1574CheckReadDrop(t, err)
				assert.Equal(t, int32(1), dials.Load())
				issue1574CheckPool(t, ctx, db)
			})

			t.Run("Commit returns original error after batch sent", func(t *testing.T) {
				ctx := issue1574Context(t)
				table := fmt.Sprintf("issue_1574_commit_%s", protocol)
				issue1574PrepareTable(t, ctx, adminDB, table)
				db, conn, dials := issue1574OpenFaultDB(t, ctx, env, protocol)

				tx, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				t.Cleanup(func() {
					if err := tx.Rollback(); err != nil {
						require.ErrorIs(t, err, sql.ErrTxDone)
					}
				})
				stmt, err := tx.PrepareContext(ctx, fmt.Sprintf("INSERT INTO %s (a, b) VALUES (?, ?)", table))
				require.NoError(t, err)
				for i := range 5 {
					_, err := stmt.ExecContext(ctx, uint64(i), uint8(i))
					require.NoError(t, err)
				}
				conn.startBreakOnRead()
				issue1574CheckReadDrop(t, tx.Commit())
				assert.Equal(t, int32(1), dials.Load())
				issue1574CheckPool(t, ctx, db)
			})

			t.Run("Pre-write failure before any bytes sent still retries", func(t *testing.T) {
				table := fmt.Sprintf("issue_1574_prewrite_%s", protocol)
				issue1574PrepareTable(t, issue1574Context(t), adminDB, table)

				runPreWriteCase := func(t *testing.T, op func(ctx context.Context, db *sql.DB) error) {
					t.Helper()
					ctx := issue1574Context(t)
					var (
						dialCount    atomic.Int32
						failNextDial atomic.Bool
						latest       *faultConn1574
					)
					db := issue1574OpenTestDBWithDialErr(t, env, protocol, func(dialNum int32, fc *faultConn1574) {
						dialCount.Store(dialNum)
						latest = fc
					}, func(dialNum int32) error {
						dialCount.Store(dialNum)
						if failNextDial.CompareAndSwap(true, false) {
							return &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
						}
						return nil
					})

					require.NoError(t, db.PingContext(ctx))
					require.Equal(t, int32(1), dialCount.Load())

					if protocol == clickhouse.Native {
						// Fail first Write of next query on idle pooled conn (0 bytes sent).
						latest.armWriteFail.Store(true)
					} else {
						// Close the idle HTTP TCP connection so http.Transport must dial (dial 2),
						// and fail that dial before connection establishment so stdDriver sees a
						// dial error and returns driver.ErrBadConn to retry on dial 3.
						_ = latest.raw.Close()
						failNextDial.Store(true)
					}

					require.NoError(t, op(ctx, db))
					if protocol == clickhouse.Native {
						assert.Equal(t, int32(2), dialCount.Load())
					} else {
						assert.Equal(t, int32(3), dialCount.Load())
					}
				}

				t.Run("ExecContext", func(t *testing.T) {
					runPreWriteCase(t, func(ctx context.Context, db *sql.DB) error {
						_, err := db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (42, 1)", table))
						return err
					})
				})

				t.Run("QueryContext", func(t *testing.T) {
					runPreWriteCase(t, func(ctx context.Context, db *sql.DB) error {
						var v uint64
						return db.QueryRowContext(ctx, "SELECT 1").Scan(&v)
					})
				})

				t.Run("PrepareContext", func(t *testing.T) {
					runPreWriteCase(t, func(ctx context.Context, db *sql.DB) error {
						stmt, err := db.PrepareContext(ctx, fmt.Sprintf("INSERT INTO %s (a, b) VALUES (?, ?)", table))
						if err != nil {
							return err
						}
						return stmt.Close()
					})
				})
			})
		})
	}
}
