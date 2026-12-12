package tests

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

const insertInputDDL = `
	CREATE TABLE %s (
		  ts       DateTime64(9)
		, id       UInt64
		, severity LowCardinality(String)
		, body     String
		, attrs    Map(LowCardinality(String), String)
		, CONSTRAINT id_limit CHECK id < 1000000
	) Engine MergeTree() ORDER BY tuple()
`

// insertInputColumns are ch-go columns that match insertInputDDL.
type insertInputColumns struct {
	ts       *chproto.ColDateTime64
	id       *chproto.ColUInt64
	severity *chproto.ColLowCardinality[string]
	body     *chproto.ColStr
	attrs    *chproto.ColMap[string, string]
}

func newInsertInputColumns() *insertInputColumns {
	return &insertInputColumns{
		ts:       new(chproto.ColDateTime64).WithPrecision(chproto.PrecisionNano),
		id:       new(chproto.ColUInt64),
		severity: chproto.NewLowCardinality(new(chproto.ColStr)),
		body:     new(chproto.ColStr),
		attrs:    chproto.NewMap[string, string](chproto.NewLowCardinality(new(chproto.ColStr)), new(chproto.ColStr)),
	}
}

func (c *insertInputColumns) input() chproto.Input {
	return chproto.Input{
		{Name: "ts", Data: c.ts},
		{Name: "id", Data: c.id},
		{Name: "severity", Data: c.severity},
		{Name: "body", Data: c.body},
		{Name: "attrs", Data: c.attrs},
	}
}

var insertInputBase = time.Date(2026, 12, 10, 12, 0, 0, 123456789, time.UTC)

func (c *insertInputColumns) appendRow(id uint64) {
	c.ts.Append(insertInputBase.Add(time.Duration(id) * time.Nanosecond))
	c.id.Append(id)
	c.severity.Append([]string{"INFO", "WARN", "ERROR"}[id%3])
	c.body.Append("message " + strconv.FormatUint(id, 10))
	c.attrs.Append(map[string]string{"service.name": "svc", "k" + strconv.FormatUint(id%5, 10): "v"})
}

func createInsertInputTable(t *testing.T, conn driver.Conn) string {
	t.Helper()
	ctx := context.Background()
	table := fmt.Sprintf("test_insert_input_%s", RandAsciiString(8))
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf(insertInputDDL, table)))
	t.Cleanup(func() {
		if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)); err != nil {
			t.Logf("DROP TABLE %s failed: %v", table, err)
		}
	})
	return table
}

func countRows(t *testing.T, conn driver.Conn, table string) uint64 {
	t.Helper()
	var count uint64
	require.NoError(t, conn.QueryRow(context.Background(), fmt.Sprintf("SELECT count() FROM %s", table)).Scan(&count))
	return count
}

// inserter returns conn as a driver.InputInserter. HTTP test connections are
// wrapped in retryConn, which does not forward InsertInput, so it is unwrapped
// first.
func inserter(t *testing.T, conn driver.Conn) driver.InputInserter {
	t.Helper()
	if r, ok := conn.(*retryConn); ok {
		conn = r.Conn
	}
	ins, ok := conn.(driver.InputInserter)
	require.True(t, ok, "%T does not implement driver.InputInserter", conn)
	return ins
}

func TestInsertInputTypeAssertion(t *testing.T) {
	// A wrapper that only embeds driver.Conn does not implement InputInserter.
	conn, err := GetNativeConnection(t, clickhouse.Native, nil, nil, nil)
	require.NoError(t, err)
	_, ok := conn.(driver.InputInserter)
	assert.True(t, ok)
	var wrapped driver.Conn = struct{ driver.Conn }{conn}
	_, ok = wrapped.(driver.InputInserter)
	assert.False(t, ok)
}

func insertInputCompressions(protocol clickhouse.Protocol) []clickhouse.CompressionMethod {
	methods := []clickhouse.CompressionMethod{clickhouse.CompressionNone, clickhouse.CompressionLZ4, clickhouse.CompressionZSTD}
	if protocol == clickhouse.HTTP {
		methods = append(methods, clickhouse.CompressionGZIP, clickhouse.CompressionDeflate, clickhouse.CompressionBrotli)
	}
	return methods
}

func TestInsertInput(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		for _, method := range insertInputCompressions(protocol) {
			t.Run(method.String(), func(t *testing.T) {
				conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{Method: method})
				require.NoError(t, err)
				ctx := context.Background()
				table := createInsertInputTable(t, conn)

				cols := newInsertInputColumns()
				input := cols.input()
				for i := range 1000 {
					cols.appendRow(uint64(i))
				}
				require.NoError(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" "+input.Columns(), input))

				// The caller can reuse the columns after Reset.
				input.Reset()
				for i := 1000; i < 1500; i++ {
					cols.appendRow(uint64(i))
				}
				require.NoError(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" "+input.Columns(), input))

				rows, err := conn.Query(ctx, fmt.Sprintf("SELECT ts, id, severity, body, attrs FROM %s ORDER BY id", table))
				require.NoError(t, err)
				t.Cleanup(func() { rows.Close() })
				var n uint64
				for rows.Next() {
					var (
						ts       time.Time
						id       uint64
						severity string
						body     string
						attrs    map[string]string
					)
					require.NoError(t, rows.Scan(&ts, &id, &severity, &body, &attrs))
					require.Equal(t, n, id)
					assert.True(t, insertInputBase.Add(time.Duration(id)*time.Nanosecond).Equal(ts), "ts of row %d", id)
					assert.Equal(t, []string{"INFO", "WARN", "ERROR"}[id%3], severity)
					assert.Equal(t, "message "+strconv.FormatUint(id, 10), body)
					assert.Equal(t, map[string]string{"service.name": "svc", "k" + strconv.FormatUint(id%5, 10): "v"}, attrs)
					n++
				}
				require.NoError(t, rows.Err())
				assert.Equal(t, uint64(1500), n)
			})
		}
	})
}

func TestInsertInputColumnOrder(t *testing.T) {
	// The input can use a different column order than the table, as long as
	// the statement lists the same order.
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, nil)
		require.NoError(t, err)
		table := createInsertInputTable(t, conn)

		cols := newInsertInputColumns()
		cols.appendRow(7)
		full := cols.input()
		input := chproto.Input{full[4], full[3], full[1], full[2], full[0]}
		require.NoError(t, inserter(t, conn).InsertInput(context.Background(), "INSERT INTO "+table+" "+input.Columns(), input))

		var (
			id   uint64
			body string
		)
		require.NoError(t, conn.QueryRow(context.Background(), fmt.Sprintf("SELECT id, body FROM %s", table)).Scan(&id, &body))
		assert.Equal(t, uint64(7), id)
		assert.Equal(t, "message 7", body)
	})
}

func TestInsertInputInvalid(t *testing.T) {
	// Invalid calls fail before a connection is acquired, so table t does not
	// need to exist.
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, nil)
		require.NoError(t, err)
		ctx := context.Background()

		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO t", nil), "input has no columns")

		cols := newInsertInputColumns()
		cols.appendRow(1)
		input := cols.input()
		input[1].Data.(*chproto.ColUInt64).Append(2)
		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, input.Into("t"), input), `column "id" has 2 rows`)

		input = newInsertInputColumns().input()
		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO t (ts, id)", input), "lists 2 columns")
		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO t (id, ts, severity, body, attrs)", input), `is "id", but column 0 of input is "ts"`)
		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, "SELECT 1", input), "invalid INSERT query")
		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO t", input), "must list the columns of input")
		dup := chproto.Input{input[1], input[1]}
		require.ErrorContains(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO t (id, id)", dup), `more than one column "id"`)

		// An empty input sends nothing, so the missing table does not matter.
		require.NoError(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO table_that_does_not_exist "+input.Columns(), input))
	})
}

// openInsertInputPool opens a pool of one connection, so a connection that is
// never released makes the next call fail with ErrAcquireConnTimeout.
func openInsertInputPool(t *testing.T, protocol clickhouse.Protocol, method clickhouse.CompressionMethod) driver.Conn {
	t.Helper()
	env, err := GetNativeTestEnvironment()
	require.NoError(t, err)
	opts := ClientOptionsFromEnv(env, nil, protocol == clickhouse.HTTP)
	opts.Compression = &clickhouse.Compression{Method: method}
	opts.MaxOpenConns = 1
	opts.MaxIdleConns = 1
	opts.DialTimeout = 5 * time.Second
	conn, err := clickhouse.Open(&opts)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestInsertInputServerError(t *testing.T) {
	// The second entry makes the HTTP server fail the insert after the 200
	// status line.
	settings := []clickhouse.Settings{
		nil,
		{"send_progress_in_http_headers": 1, "http_headers_progress_interval_ms": 0, "async_insert": 0},
	}
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		for _, method := range insertInputCompressions(protocol) {
			t.Run(method.String(), func(t *testing.T) {
				conn := openInsertInputPool(t, protocol, method)
				table := createInsertInputTable(t, conn)

				for _, s := range settings {
					ctx := clickhouse.Context(context.Background(), clickhouse.WithSettings(s))
					cols := newInsertInputColumns()
					input := cols.input()
					cols.appendRow(1)
					cols.appendRow(1_000_001) // violates CONSTRAINT id_limit
					err := inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" "+input.Columns(), input)
					require.Error(t, err)
					var ex *clickhouse.Exception
					require.ErrorAs(t, err, &ex, "settings %v", s)
					assert.Equal(t, int32(469), ex.Code)
				}

				cols := newInsertInputColumns()
				cols.appendRow(1)
				input := cols.input()
				require.NoError(t, inserter(t, conn).InsertInput(context.Background(), "INSERT INTO "+table+" "+input.Columns(), input))
				assert.Equal(t, uint64(1), countRows(t, conn, table))
			})
		}
	})
}

func TestInsertInputUnknownColumnName(t *testing.T) {
	// The client normalizes the column `a``b` to ab, so the client-side check
	// accepts an input column named ab. The insert must still fail rather than
	// drop the column.
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn := openInsertInputPool(t, protocol, clickhouse.CompressionNone)
		ctx := context.Background()
		table := fmt.Sprintf("test_insert_input_%s", RandAsciiString(8))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (`a``b` UInt64) Engine MergeTree() ORDER BY tuple()", table)))
		t.Cleanup(func() {
			if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)); err != nil {
				t.Logf("DROP TABLE %s failed: %v", table, err)
			}
		})

		ab := new(chproto.ColUInt64)
		ab.Append(1)
		err := inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" (`a``b`)", chproto.Input{{Name: "ab", Data: ab}})
		require.Error(t, err)
		assert.Zero(t, countRows(t, conn, table))
	})
}

func TestInsertInputCompressedFrames(t *testing.T) {
	// A small MaxCompressionBuffer splits the block into many compressed
	// frames.
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		for _, method := range []clickhouse.CompressionMethod{clickhouse.CompressionLZ4, clickhouse.CompressionZSTD} {
			t.Run(method.String(), func(t *testing.T) {
				env, err := GetNativeTestEnvironment()
				require.NoError(t, err)
				opts := ClientOptionsFromEnv(env, clickhouse.Settings{"async_insert": 0}, protocol == clickhouse.HTTP)
				opts.Compression = &clickhouse.Compression{Method: method}
				opts.MaxCompressionBuffer = 64 << 10
				conn, err := clickhouse.Open(&opts)
				require.NoError(t, err)
				t.Cleanup(func() { conn.Close() })
				table := createInsertInputTable(t, conn)

				cols := newInsertInputColumns()
				input := cols.input()
				const rows = 20000 // about 900 KiB encoded
				for i := range rows {
					cols.appendRow(uint64(i))
				}
				require.NoError(t, inserter(t, conn).InsertInput(context.Background(), "INSERT INTO "+table+" "+input.Columns(), input))

				var count, sumID, bodyBytes uint64
				require.NoError(t, conn.QueryRow(context.Background(), fmt.Sprintf("SELECT count(), sum(id), sum(length(body)) FROM %s", table)).Scan(&count, &sumID, &bodyBytes))
				assert.Equal(t, uint64(rows), count)
				assert.Equal(t, uint64(rows*(rows-1)/2), sumID)
				var wantBody uint64
				for i := range rows {
					wantBody += uint64(len("message " + strconv.Itoa(i)))
				}
				assert.Equal(t, wantBody, bodyBytes)
			})
		}
	})
}

// panicColumn panics in EncodeColumn after writing part of its data.
type panicColumn struct{ chproto.ColUInt64 }

func (c *panicColumn) EncodeColumn(b *chproto.Buffer) {
	b.PutUInt64(1)
	panic("panicColumn")
}

func TestInsertInputPanicReturnsError(t *testing.T) {
	// On the native protocol the panic leaves the INSERT open on the
	// connection, so the connection must be closed, not returned to the pool.
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn := openInsertInputPool(t, protocol, clickhouse.CompressionNone)
		ctx := context.Background()
		table := createInsertInputTable(t, conn)

		col := new(panicColumn)
		col.Append(1)
		err := inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" (id)", chproto.Input{{Name: "id", Data: col}})
		require.ErrorContains(t, err, "panic: panicColumn")

		var one uint8
		require.NoError(t, conn.QueryRow(ctx, "SELECT 1").Scan(&one))
		cols := newInsertInputColumns()
		cols.appendRow(1)
		input := cols.input()
		require.NoError(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" "+input.Columns(), input))
		assert.Equal(t, uint64(1), countRows(t, conn, table))
	})
}

func TestInsertInputCancelDuringInsert(t *testing.T) {
	// Deadlines expire at random points of concurrent inserts. Each failed
	// insert must return the context error, not a network error, and the pool
	// must stay usable.
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		env, err := GetNativeTestEnvironment()
		require.NoError(t, err)
		opts := ClientOptionsFromEnv(env, clickhouse.Settings{"async_insert": 0}, protocol == clickhouse.HTTP)
		opts.MaxOpenConns = 2
		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		ctx := context.Background()
		table := fmt.Sprintf("test_insert_input_%s", RandAsciiString(8))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (a UInt64, s String) Engine MergeTree() ORDER BY tuple()", table)))
		t.Cleanup(func() {
			if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)); err != nil {
				t.Logf("DROP TABLE %s failed: %v", table, err)
			}
		})

		ins := inserter(t, conn)
		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			canceled int
			others   []error
		)
		for g := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := rand.New(rand.NewPCG(uint64(g), 1))
				a, s := new(chproto.ColUInt64), new(chproto.ColStr)
				input := chproto.Input{{Name: "a", Data: a}, {Name: "s", Data: s}}
				for range 15 {
					input.Reset()
					for i := range 20_000 + r.IntN(200_000) {
						a.Append(uint64(i))
						s.Append("some string payload")
					}
					cctx, cancel := context.WithTimeout(ctx, time.Duration(r.IntN(40))*time.Millisecond)
					err := ins.InsertInput(cctx, "INSERT INTO "+table+" (a, s)", input)
					cancel()
					mu.Lock()
					switch {
					case err == nil:
					case errors.Is(err, context.DeadlineExceeded):
						canceled++
					default:
						others = append(others, err)
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		t.Logf("%d of 120 inserts canceled", canceled)
		require.Empty(t, others, "errors other than the context error")
		require.NotZero(t, canceled, "no insert was canceled during the test")

		a := new(chproto.ColUInt64)
		s := new(chproto.ColStr)
		a.Append(1)
		s.Append("x")
		require.NoError(t, inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" (a, s)", chproto.Input{{Name: "a", Data: a}, {Name: "s", Data: s}}))
	})
}

func TestInsertInputCanceledContext(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn := openInsertInputPool(t, protocol, clickhouse.CompressionLZ4)
		table := createInsertInputTable(t, conn)

		cols := newInsertInputColumns()
		cols.appendRow(1)
		input := cols.input()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := inserter(t, conn).InsertInput(ctx, "INSERT INTO "+table+" "+input.Columns(), input)
		require.True(t, errors.Is(err, context.Canceled), "got %v", err)

		require.NoError(t, inserter(t, conn).InsertInput(context.Background(), "INSERT INTO "+table+" "+input.Columns(), input))
		assert.Equal(t, uint64(1), countRows(t, conn, table))
	})
}

func TestInsertInputConcurrent(t *testing.T) {
	// Many goroutines share one pooled driver.Conn.
	const (
		goroutines = 16
		inserts    = 10
		rows       = 100
	)
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		env, err := GetNativeTestEnvironment()
		require.NoError(t, err)
		// A waited async insert can take up to the server flush timeout.
		opts := ClientOptionsFromEnv(env, clickhouse.Settings{"async_insert": 0}, protocol == clickhouse.HTTP)
		opts.MaxOpenConns = 4
		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		table := createInsertInputTable(t, conn)

		ins := inserter(t, conn)
		var wg sync.WaitGroup
		errs := make(chan error, goroutines*inserts)
		for g := range goroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cols := newInsertInputColumns()
				input := cols.input()
				for i := range inserts {
					input.Reset()
					for r := range rows {
						cols.appendRow(uint64((g*inserts+i)*rows + r))
					}
					errs <- ins.InsertInput(context.Background(), "INSERT INTO "+table+" "+input.Columns(), input)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
		assert.Equal(t, uint64(goroutines*inserts*rows), countRows(t, conn, table))
		stats := conn.Stats()
		assert.LessOrEqual(t, stats.Open, 4)
	})
}
