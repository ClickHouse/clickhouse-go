package tests

import (
	"context"
	"database/sql/driver"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/stretchr/testify/assert"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestSimpleEnum(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_enum (
				  Col1 Enum  ('hello'   = 1,  'world' = 2)
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_enum")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_enum")
		require.NoError(t, err)
		var (
			col1Data = "hello"
		)
		require.NoError(t, batch.Append(
			col1Data,
		))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 string
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum").Scan(&col1))
		assert.Equal(t, col1Data, col1)
	})
}

func TestCustomEnum(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_enum (
				  Col1 Enum ('hello'   = 1,  'world' = 2),
				  Col2 Enum8 ('hello'   = 1,  'world' = 2),
				  Col3 Enum16 ('hello'   = 1,  'world' = 2)
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_enum")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_enum")
		require.NoError(t, err)
		var (
			col1Data = customStr("hello")
			col2Data = customStr("world")
			col3Data = customStr("hello")
		)
		require.NoError(t, batch.Append(
			col1Data,
			col2Data,
			col3Data,
		))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 customStr
			col2 customStr
			col3 customStr
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum").Scan(&col1, &col2, &col3))
		assert.Equal(t, col1Data, col1)
		assert.Equal(t, col2Data, col2)
		assert.Equal(t, col3Data, col3)
	})
}

func TestEnum(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_enum (
				  Col1 Enum  ('hello,hello'   = 1,  'world' = 2)
				, Col2 Enum8 ('click'   = 5,  'house' = 25)
				, Col3 Enum16('house' = 10,   'value' = 50)
				, Col4 Array(Enum8  ('click' = 1, 'house' = 2))
				, Col5 Array(Enum16 ('click' = 1, 'house' = 2))
				, Col6 Array(Nullable(Enum8  ('click' = 1, 'house' = 2)))
				, Col7 Array(Nullable(Enum16 ('click' = 1, 'house' = 2)))
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_enum")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_enum")
		require.NoError(t, err)
		var (
			col1Data = "hello,hello"
			col2Data = "click"
			col3Data = "house"
			col4Data = []string{"click", "house"}
			col5Data = []string{"house", "click"}
			col6Data = []*string{&col2Data, nil, &col3Data}
			col7Data = []*string{&col3Data, nil, &col2Data}
		)
		require.NoError(t, batch.Append(
			col1Data,
			col2Data,
			col3Data,
			col4Data,
			col5Data,
			col6Data,
			col7Data,
		))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 string
			col2 string
			col3 string
			col4 []string
			col5 []string
			col6 []*string
			col7 []*string
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum").Scan(
			&col1, &col2, &col3, &col4,
			&col5, &col6, &col7,
		))
		assert.Equal(t, col1Data, col1)
		assert.Equal(t, col2Data, col2)
		assert.Equal(t, col3Data, col3)
		assert.Equal(t, col4Data, col4)
		assert.Equal(t, col5Data, col5)
		assert.Equal(t, col6Data, col6)
		assert.Equal(t, col7Data, col7)
	})
}

func TestNullableEnum(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_enum (
				  Col1 Nullable(Enum  ('hello'   = 1,  'world' = 2))
				, Col2 Nullable(Enum8 ('click'   = 5,  'house' = 25))
				, Col3 Nullable(Enum16('default' = 10, 'value' = 50))
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_enum")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_enum")
		require.NoError(t, err)
		require.NoError(t, batch.Append("hello", "click", "value"))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 string
			col2 string
			col3 string
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum").Scan(&col1, &col2, &col3))
		assert.Equal(t, "hello", col1)
		assert.Equal(t, "click", col2)
		assert.Equal(t, "value", col3)
		require.NoError(t, conn.Exec(ctx, "TRUNCATE TABLE test_enum"))
		batch, err = conn.PrepareBatch(ctx, "INSERT INTO test_enum")
		require.NoError(t, err)
		require.NoError(t, batch.Append("hello", nil, "value"))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		{
			var (
				col1 *string
				col2 *string
				col3 *string
			)
			require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum").Scan(&col1, &col2, &col3))
			require.Nil(t, col2)
			assert.Equal(t, "hello", *col1)
			assert.Equal(t, "value", *col3)
		}
	})
}

func TestNullableEnumNilIntPointer(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_nullable_enum_nil_int_ptr (
				  ID   UInt8
				, Col1 Nullable(Enum8 ('click'   = 5,  'house' = 25))
				, Col2 Nullable(Enum16('default' = 10, 'value' = 50))
			) Engine MergeTree() ORDER BY tuple()
		`
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_nullable_enum_nil_int_ptr"))
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_nullable_enum_nil_int_ptr")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))

		type enumRow struct {
			ID   uint8
			Col1 *int8
			Col2 *int16
		}

		v8 := int8(25)
		v16 := int16(50)

		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_nullable_enum_nil_int_ptr")
		require.NoError(t, err)
		require.NoError(t, batch.Append(uint8(1), (*int8)(nil), (*int16)(nil)))
		require.NoError(t, batch.Append(uint8(2), &v8, &v16))
		require.NoError(t, batch.AppendStruct(&enumRow{ID: 3, Col1: nil, Col2: nil}))
		require.NoError(t, batch.AppendStruct(&enumRow{ID: 4, Col1: &v8, Col2: &v16}))
		require.Equal(t, 4, batch.Rows())
		require.NoError(t, batch.Send())

		rows, err := conn.Query(ctx, "SELECT ID, Col1, Col2 FROM test_nullable_enum_nil_int_ptr ORDER BY ID")
		require.NoError(t, err)
		defer rows.Close()

		var got []enumRow
		for rows.Next() {
			seed8 := int8(5)
			seed16 := int16(10)
			row := enumRow{Col1: &seed8, Col2: &seed16}
			require.NoError(t, rows.Scan(&row.ID, &row.Col1, &row.Col2))
			got = append(got, row)
		}
		require.NoError(t, rows.Err())
		require.Len(t, got, 4)

		assert.Equal(t, uint8(1), got[0].ID)
		assert.Nil(t, got[0].Col1)
		assert.Nil(t, got[0].Col2)

		assert.Equal(t, uint8(2), got[1].ID)
		require.NotNil(t, got[1].Col1)
		require.NotNil(t, got[1].Col2)
		assert.Equal(t, int8(25), *got[1].Col1)
		assert.Equal(t, int16(50), *got[1].Col2)

		assert.Equal(t, uint8(3), got[2].ID)
		assert.Nil(t, got[2].Col1)
		assert.Nil(t, got[2].Col2)

		assert.Equal(t, uint8(4), got[3].ID)
		require.NotNil(t, got[3].Col1)
		require.NotNil(t, got[3].Col2)
		assert.Equal(t, int8(25), *got[3].Col1)
		assert.Equal(t, int16(50), *got[3].Col2)
	})
}

func TestColumnarEnum(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_enum (
				  Col1 Enum  ('hello'   = 1,  'world' = 2)
				, Col2 Enum8 ('click'   = 5,  'house' = 25)
				, Col3 Enum16('house' = 10,   'value' = 50)
				, Col4 Array(Enum8  ('click' = 1, 'house' = 2))
				, Col5 Array(Enum16 ('click' = 1, 'house' = 2))
				, Col6 Array(Nullable(Enum8  ('click' = 1, 'house' = 2)))
				, Col7 Array(Nullable(Enum16 ('click' = 1, 'house' = 2)))
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_enum")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_enum")
		require.NoError(t, err)
		var (
			col1Data = "hello"
			col2Data = "click"
			col3Data = "house"
			col4Data = []string{"click", "house"}
			col5Data = []string{"house", "click"}
			col6Data = []*string{&col2Data, nil, &col3Data}
			col7Data = []*string{&col3Data, nil, &col2Data}
		)

		require.NoError(t, batch.Column(0).Append([]string{
			col1Data, col1Data, col1Data,
		}))
		require.NoError(t, batch.Column(1).Append([]string{
			col2Data, col2Data, col2Data,
		}))
		require.NoError(t, batch.Column(2).Append([]string{
			col3Data, col3Data, col3Data,
		}))
		require.NoError(t, batch.Column(3).Append([][]string{
			col4Data, col4Data, col4Data,
		}))
		require.NoError(t, batch.Column(4).Append([][]string{
			col5Data, col5Data, col5Data,
		}))
		require.NoError(t, batch.Column(5).Append([][]*string{
			col6Data, col6Data, col6Data,
		}))
		require.NoError(t, batch.Column(6).Append([][]*string{
			col7Data, col7Data, col7Data,
		}))
		require.Equal(t, 3, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 string
			col2 string
			col3 string
			col4 []string
			col5 []string
			col6 []*string
			col7 []*string
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum LIMIT 1").Scan(
			&col1, &col2, &col3, &col4,
			&col5, &col6, &col7,
		))
		assert.Equal(t, col1Data, col1)
		assert.Equal(t, col2Data, col2)
		assert.Equal(t, col3Data, col3)
		assert.Equal(t, col4Data, col4)
		assert.Equal(t, col5Data, col5)
		assert.Equal(t, col6Data, col6)
		assert.Equal(t, col7Data, col7)
	})
}

type testEnumSerializer struct {
	val []string
}

func (c testEnumSerializer) Value() (driver.Value, error) {
	return c.val, nil
}

func (c *testEnumSerializer) Scan(src any) error {
	if t, ok := src.([]string); ok {
		*c = testEnumSerializer{val: t}
		return nil
	}
	return fmt.Errorf("cannot scan %T into testEnum8Serializer", src)
}

func TestEnumValuer(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		const ddl = `
			CREATE TABLE test_enum_valuer (
				  Col1 Enum  ('hello'   = 1,  'world' = 2)
				, Col2 Enum8 ('click'   = 5,  'house' = 25)
				, Col3 Enum16('house' = 10,   'value' = 50)
				, Col4 Array(Enum8  ('click' = 1, 'house' = 2))
				, Col5 Array(Enum16 ('click' = 1, 'house' = 2))
				, Col6 Array(Nullable(Enum8  ('click' = 1, 'house' = 2)))
				, Col7 Array(Nullable(Enum16 ('click' = 1, 'house' = 2)))
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_enum_valuer")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_enum_valuer")
		require.NoError(t, err)
		var (
			col1Data = "hello"
			col2Data = "click"
			col3Data = "house"
			col4Data = []string{"click", "house"}
			col5Data = []string{"house", "click"}
			col6Data = []*string{&col2Data, nil, &col3Data}
			col7Data = []*string{&col3Data, nil, &col2Data}
		)
		require.NoError(t, batch.Append(
			col1Data,
			col2Data,
			col3Data,
			testEnumSerializer{val: col4Data},
			testEnumSerializer{val: col5Data},
			col6Data,
			col7Data,
		))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 string
			col2 string
			col3 string
			col4 []string
			col5 []string
			col6 []*string
			col7 []*string
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_enum_valuer").Scan(
			&col1, &col2, &col3, &col4,
			&col5, &col6, &col7,
		))
		assert.Equal(t, col1Data, col1)
		assert.Equal(t, col2Data, col2)
		assert.Equal(t, col3Data, col3)
		assert.Equal(t, col4Data, col4)
		assert.Equal(t, col5Data, col5)
		assert.Equal(t, col6Data, col6)
		assert.Equal(t, col7Data, col7)
	})
}
