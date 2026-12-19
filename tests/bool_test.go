package tests

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestBool(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 12, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
			CREATE TABLE test_bool (
				  Col1 Bool
				, Col2 Bool
				, Col3 Array(Bool)
				, Col4 Nullable(Bool)
				, Col5 Array(Nullable(Bool))
				, Col6 Bool
				, Col7 Nullable(Bool)
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_bool")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_bool")
		require.NoError(t, err)
		var val bool
		require.NoError(t, batch.Append(true, false, []bool{true, false, true}, nil, []*bool{&val, nil, &val}, sql.NullBool{
			Bool:  true,
			Valid: true,
		}, sql.NullBool{
			Bool:  false,
			Valid: false,
		}))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 bool
			col2 bool
			col3 []bool
			col4 *bool
			col5 []*bool
			col6 sql.NullBool
			col7 sql.NullBool
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_bool").Scan(&col1, &col2, &col3, &col4, &col5, &col6, &col7))
		assert.Equal(t, true, col1)
		assert.Equal(t, false, col2)
		assert.Equal(t, []bool{true, false, true}, col3)
		require.Nil(t, col4)
		assert.Equal(t, []*bool{&val, nil, &val}, col5)
		assert.Equal(t, sql.NullBool{
			Bool:  true,
			Valid: true,
		}, col6)
		assert.Equal(t, sql.NullBool{
			Bool:  false,
			Valid: false,
		}, col7)
	})
}

func TestColumnarBool(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 12, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
			CREATE TABLE test_bool (
				  ID   UInt64
				, Col1 Bool
				, Col2 Bool
				, Col3 Array(Bool)
				, Col4 Nullable(Bool)
				, Col5 Array(Nullable(Bool))
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_bool")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		val := true
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_bool")
		require.NoError(t, err)
		var (
			id   []uint64
			col1 []bool
			col2 []bool
			col3 [][]bool
			col4 []*bool
			col5 [][]*bool
		)
		for i := 0; i < 1000; i++ {
			id = append(id, uint64(i))
			col1 = append(col1, true)
			col2 = append(col2, false)
			col3 = append(col3, []bool{true, false, true})
			col4 = append(col4, nil)
			col5 = append(col5, []*bool{&val, nil, &val})
		}
		{
			require.NoError(t, batch.Column(0).Append(id))
			require.NoError(t, batch.Column(1).Append(col1))
			require.NoError(t, batch.Column(2).Append(col2))
			require.NoError(t, batch.Column(3).Append(col3))
			require.NoError(t, batch.Column(4).Append(col4))
			require.NoError(t, batch.Column(5).Append(col5))
			require.Equal(t, 1000, batch.Rows())
			require.NoError(t, batch.Send())
			var (
				id   uint64
				col1 bool
				col2 bool
				col3 []bool
				col4 *bool
				col5 []*bool
			)
			require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_bool WHERE ID = $1", 42).Scan(&id, &col1, &col2, &col3, &col4, &col5))
			assert.Equal(t, true, col1)
			assert.Equal(t, false, col2)
			assert.Equal(t, []bool{true, false, true}, col3)
			require.Nil(t, col4)
			assert.Equal(t, []*bool{&val, nil, &val}, col5)
		}
	})
}

func TestColumnarNullBool(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 12, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
			CREATE TABLE test_columnar_null_bool (
				  ID UInt8
				, Value Nullable(Bool)
				, Pointer Nullable(Bool)
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_columnar_null_bool")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))

		valid := sql.NullBool{Bool: false, Valid: true}
		invalid := sql.NullBool{Bool: true, Valid: false}
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_columnar_null_bool")
		require.NoError(t, err)
		require.NoError(t, batch.Column(0).Append([]uint8{1, 2, 3}))
		require.NoError(t, batch.Column(1).Append([]sql.NullBool{
			{Bool: true, Valid: true},
			{Bool: true, Valid: false},
			{Bool: false, Valid: true},
		}))
		require.NoError(t, batch.Column(2).Append([]*sql.NullBool{&valid, &invalid, nil}))
		require.Equal(t, 3, batch.Rows())
		require.NoError(t, batch.Send())

		rows, err := conn.Query(ctx, "SELECT Value, Pointer FROM test_columnar_null_bool ORDER BY ID")
		require.NoError(t, err)
		expected := [][2]sql.NullBool{
			{{Bool: true, Valid: true}, {Bool: false, Valid: true}},
			{{Bool: false, Valid: false}, {Bool: false, Valid: false}},
			{{Bool: false, Valid: true}, {Bool: false, Valid: false}},
		}
		actual := make([][2]sql.NullBool, 0, len(expected))
		for rows.Next() {
			var value, pointer sql.NullBool
			require.NoError(t, rows.Scan(&value, &pointer))
			actual = append(actual, [2]sql.NullBool{value, pointer})
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		assert.Equal(t, expected, actual)
	})
}

func TestBoolFlush(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		SkipOnHTTP(t, protocol, "Flush")
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS bool_flush")
		}()
		const ddl = `
		CREATE TABLE bool_flush (
			  Col1 Bool
		) Engine MergeTree() ORDER BY tuple()
		`
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO bool_flush")
		require.NoError(t, err)
		vals := [1000]bool{}

		for i := 0; i < 1000; i++ {
			vals[i] = rand.IntN(2) != 0
			require.NoError(t, batch.Append(vals[i]))
			require.Equal(t, 1, batch.Rows())
			require.NoError(t, batch.Flush())
		}
		require.Equal(t, 0, batch.Rows())
		batch.Send()
		rows, err := conn.Query(ctx, "SELECT * FROM bool_flush")
		require.NoError(t, err)
		i := 0
		for rows.Next() {
			var col1 bool
			require.NoError(t, rows.Scan(&col1))
			assert.Equal(t, vals[i], col1)
			i += 1
		}
		require.NoError(t, rows.Close())
		require.NoError(t, rows.Err())
	})
}

type testBoolSerializer struct {
	val bool
}

func (c testBoolSerializer) Value() (driver.Value, error) {
	return c.val, nil
}

func (c *testBoolSerializer) Scan(src any) error {
	if t, ok := src.(bool); ok {
		*c = testBoolSerializer{val: t}
		return nil
	}
	return fmt.Errorf("cannot scan %T into testBoolSerializer", src)
}

func TestBoolValuer(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS bool_flush")
		}()
		const ddl = `
		CREATE TABLE bool_flush (
			  Col1 Bool
		) Engine MergeTree() ORDER BY tuple()
		`
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO bool_flush")
		require.NoError(t, err)
		vals := [1000]bool{}

		for i := 0; i < 1000; i++ {
			vals[i] = rand.IntN(2) != 0
			require.NoError(t, batch.Append(testBoolSerializer{val: vals[i]}))
		}
		batch.Send()
		rows, err := conn.Query(ctx, "SELECT * FROM bool_flush")
		require.NoError(t, err)
		i := 0
		for rows.Next() {
			var col1 bool
			require.NoError(t, rows.Scan(&col1))
			assert.Equal(t, vals[i], col1)
			i += 1
		}
		require.NoError(t, rows.Close())
		require.NoError(t, rows.Err())
	})
}

type CustomBool bool

func (cb *CustomBool) Scan(src any) error {
	if t, ok := src.(bool); ok {
		*cb = CustomBool(t)
		return nil
	}
	return fmt.Errorf("cannot scan %T into CustomBool", src)
}

func TestCustomBool(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		require.NoError(t, err)
		ctx := context.Background()
		table := fmt.Sprintf("bool_custom_%s", protocol)
		ddl := fmt.Sprintf(`
		CREATE TABLE %s (
			  Col1 Bool
		) Engine MergeTree() ORDER BY tuple()
		`, table)
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)))
		t.Cleanup(func() {
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)))
		})
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", table))
		require.NoError(t, err)
		require.NoError(t, batch.Append(true))
		require.NoError(t, batch.Send())
		row := conn.QueryRow(ctx, fmt.Sprintf("SELECT * FROM %s", table))
		var col1 CustomBool
		require.NoError(t, row.Scan(&col1))
		require.Equal(t, true, bool(col1))
	})
}
