package tests

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"

	"github.com/stretchr/testify/require"

	"github.com/stretchr/testify/assert"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestMap(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, clickhouse.Settings{}, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map (
			  Col1 Map(String, UInt64)
			, Col2 Map(String, UInt64)
			, Col3 Map(String, UInt64)
			, Col4 Array(Map(String, String))
			, Col5 Map(LowCardinality(String), LowCardinality(String))
			, Col6 Map(String, Map(String,UInt64))
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map")
		require.NoError(t, err)
		var (
			col1Data = map[string]uint64{
				"key_col_1_1": 1,
				"key_col_1_2": 2,
			}
			col2Data = map[string]uint64{
				"key_col_2_1": 10,
				"key_col_2_2": 20,
			}
			col3Data = map[string]uint64{}
			col4Data = []map[string]string{
				{"A": "B"},
				{"C": "D"},
			}
			col5Data = map[string]string{
				"key_col_5_1": "100",
				"key_col_5_2": "200",
			}
			col6Data = map[string]map[string]uint64{
				"key_col_6_1": {
					"key_col_6_1_1": 100,
					"key_col_6_1_2": 200,
				},
				"key_col_6_2": {
					"key_col_6_2_1": 100,
					"key_col_6_2_2": 200,
				},
			}
		)
		require.NoError(t, batch.Append(col1Data, col2Data, col3Data, col4Data, col5Data, col6Data))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 map[string]uint64
			col2 map[string]uint64
			col3 map[string]uint64
			col4 []map[string]string
			col5 map[string]string
			col6 map[string]map[string]uint64
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_map").Scan(&col1, &col2, &col3, &col4, &col5, &col6))
		assert.Equal(t, col1Data, col1)
		assert.Equal(t, col2Data, col2)
		assert.Equal(t, col3Data, col3)
		assert.Equal(t, col4Data, col4)
		assert.Equal(t, col5Data, col5)
		assert.Equal(t, col6Data, col6)
	})
}

func TestMapParameterizedKey(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetConnection(testSet, t, protocol, clickhouse.Settings{}, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		if !CheckMinServerServerVersion(t, conn, 24, 5, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}

		const ddl = `
		CREATE TABLE test_map_parameterized_key (
			  Col1 Map(DateTime64(3, 'UTC'), String)
		) Engine MergeTree() ORDER BY tuple()
		`
		const table = "test_map_parameterized_key"
		ctx := context.Background()
		t.Cleanup(func() {
			if err := conn.Exec(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
				t.Logf("failed to drop %s: %v", table, err)
			}
		})

		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
		require.NoError(t, err)
		input := map[time.Time]string{
			time.Date(2020, 1, 2, 3, 4, 5, 123000000, time.UTC): "value",
		}
		require.NoError(t, batch.Append(input))
		require.NoError(t, batch.Send())

		var output map[time.Time]string
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM "+table).Scan(&output))
		assert.Equal(t, input, output)
	})
}

func TestColumnarMap(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map (
			  Col1 Map(String, UInt64)
			, Col2 Map(String, UInt64)
			, Col3 Map(String, UInt64)
			, Col4 Map(Enum16('one' = 1, 'two' = 2), UInt64)
			, Col5 Map(String, Enum16('one' = 1, 'two' = 2))
			, Col6 Map(Enum8('one' = 1, 'two' = 2), Enum8('red' = 1, 'blue' = 2))
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map")
		require.NoError(t, err)
		var (
			col1Data = []map[string]uint64{}
			col2Data = []map[string]uint64{}
			col3Data = []map[string]uint64{}
			col4Data = []map[string]uint64{}
			col5Data = []map[string]string{}
			col6Data = []map[string]string{}
		)
		for i := 0; i < 100; i++ {
			col1Data = append(col1Data, map[string]uint64{
				fmt.Sprintf("key_col_1_%d_1", i): uint64(i),
				fmt.Sprintf("key_col_1_%d_2", i): uint64(i),
			})
			col2Data = append(col2Data, map[string]uint64{
				fmt.Sprintf("key_col_2_%d_1", i): uint64(i),
				fmt.Sprintf("key_col_2_%d_2", i): uint64(i),
			})
			col3Data = append(col3Data, map[string]uint64{})
			col4Data = append(col4Data, map[string]uint64{
				"one": uint64(i),
				"two": uint64(i),
			})
			col5Data = append(col5Data, map[string]string{
				fmt.Sprintf("key_col_2_%d_1", i): "one",
				fmt.Sprintf("key_col_2_%d_2", i): "two",
			})
			col6Data = append(col6Data, map[string]string{
				"one": "red",
				"two": "blue",
			})
		}
		require.NoError(t, batch.Column(0).Append(col1Data))
		require.NoError(t, batch.Column(1).Append(col2Data))
		require.NoError(t, batch.Column(2).Append(col3Data))
		require.NoError(t, batch.Column(3).Append(col4Data))
		require.NoError(t, batch.Column(4).Append(col5Data))
		require.NoError(t, batch.Column(5).Append(col6Data))
		require.Equal(t, 100, batch.Rows())
		require.NoError(t, batch.Send())
		{
			var (
				col1     map[string]uint64
				col2     map[string]uint64
				col3     map[string]uint64
				col4     map[string]uint64
				col5     map[string]string
				col6     map[string]string
				col1Data = map[string]uint64{
					"key_col_1_10_1": 10,
					"key_col_1_10_2": 10,
				}
				col2Data = map[string]uint64{
					"key_col_2_10_1": 10,
					"key_col_2_10_2": 10,
				}
				col3Data = map[string]uint64{}
				col4Data = map[string]uint64{
					"one": 10,
					"two": 10,
				}
				col5Data = map[string]string{
					"key_col_2_10_1": "one",
					"key_col_2_10_2": "two",
				}
				col6Data = map[string]string{
					"one": "red",
					"two": "blue",
				}
			)
			require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_map WHERE Col1['key_col_1_10_1'] = $1", 10).Scan(&col1, &col2, &col3, &col4, &col5, &col6))
			assert.Equal(t, col1Data, col1)
			assert.Equal(t, col2Data, col2)
			assert.Equal(t, col3Data, col3)
			assert.Equal(t, col4Data, col4)
			assert.Equal(t, col5Data, col5)
			assert.Equal(t, col6Data, col6)
		}
	})
}

func TestMapFlush(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		SkipOnHTTP(t, protocol, "Flush")
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map_flush (
			  Col1 Map(String, UInt64)
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map_flush")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map_flush")
		require.NoError(t, err)
		vals := [1000]map[string]uint64{}
		for i := 0; i < 1000; i++ {
			vals[i] = map[string]uint64{
				"i": uint64(i),
			}
			require.NoError(t, batch.Append(vals[i]))
			require.Equal(t, 1, batch.Rows())
			require.NoError(t, batch.Flush())
		}
		require.Equal(t, 0, batch.Rows())
		require.NoError(t, batch.Send())
		rows, err := conn.Query(ctx, "SELECT * FROM test_map_flush")
		require.NoError(t, err)
		i := 0
		for rows.Next() {
			var col1 map[string]uint64
			require.NoError(t, rows.Scan(&col1))
			require.Equal(t, vals[i], col1)
			i += 1
		}
		require.NoError(t, rows.Close())
		require.NoError(t, rows.Err())
		require.Equal(t, 1000, i)
	})
}

// a simple (non thread safe) ordered map
type OrderedMap struct {
	keys       []any
	values     map[any]any
	valuesIter []any
}

func NewOrderedMap() *OrderedMap {
	om := OrderedMap{}
	om.keys = []any{}
	om.values = map[any]any{}
	return &om
}

func (om *OrderedMap) Get(key any) (any, bool) {
	if value, present := om.values[key]; present {
		return value, present
	}
	return nil, false
}

func (om *OrderedMap) Put(key any, value any) {
	if _, present := om.values[key]; present {
		om.values[key] = value
		return
	}
	om.keys = append(om.keys, key)
	om.values[key] = value
	om.valuesIter = append(om.valuesIter, value)
}

func (om *OrderedMap) Keys() <-chan any {
	ch := make(chan any)
	go func() {
		defer close(ch)
		for _, key := range om.keys {
			ch <- key
		}
	}()
	return ch
}

func TestOrderedMap(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map_ordered (
			  Col1 Map(String, String)
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map_ordered")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map_ordered")
		values := make([]*OrderedMap, 1000)
		for i := 0; i < 1000; i++ {
			om := NewOrderedMap()
			om.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
			om.Put(fmt.Sprintf("k%d", i+1), fmt.Sprintf("v%d", i+1))
			values[i] = om
			require.NoError(t, batch.Append(om))
		}
		require.NoError(t, batch.Flush())
		require.NoError(t, batch.Send())
		rows, err := conn.Query(ctx, "SELECT * FROM test_map_ordered")
		require.NoError(t, err)
		i := 0
		for rows.Next() {
			col1 := NewOrderedMap()
			require.NoError(t, rows.Scan(col1))
			require.Equal(t, values[i], col1)
			i += 1
		}
		require.NoError(t, rows.Close())
		require.NoError(t, rows.Err())
		require.Equal(t, 1000, i)
	})
}

func TestInsertMapNil(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map_nil (
			  Col1 Map(String, UInt64)
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map_nil")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map_nil")
		require.NoError(t, err)
		// NOTE: We support ingesting nil for Map type.
		// see https://github.com/ClickHouse/clickhouse-go/pull/1667
		assert.NoError(t, batch.Append(nil))
	})
}

type testMapSerializer struct {
	val map[string]uint64
}

func (c testMapSerializer) Value() (driver.Value, error) {
	return c.val, nil
}

func (c *testMapSerializer) Scan(src any) error {
	if t, ok := src.(map[string]uint64); ok {
		*c = testMapSerializer{val: t}
		return nil
	}
	return fmt.Errorf("cannot scan %T into testTupleSerializer", src)
}

func TestMapValuer(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map_flush (
			  Col1 Map(String, UInt64)
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map_flush")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map_flush")
		require.NoError(t, err)
		vals := [1000]map[string]uint64{}
		for i := 0; i < 1000; i++ {
			vals[i] = map[string]uint64{
				"i": uint64(i),
			}
			require.NoError(t, batch.Append(testMapSerializer{val: vals[i]}))
		}
		require.NoError(t, batch.Send())
		rows, err := conn.Query(ctx, "SELECT * FROM test_map_flush")
		require.NoError(t, err)
		i := 0
		for rows.Next() {
			var col1 map[string]uint64
			require.NoError(t, rows.Scan(&col1))
			require.Equal(t, vals[i], col1)
			i += 1
		}
		require.NoError(t, rows.Close())
		require.NoError(t, rows.Err())
		require.Equal(t, 1000, i)
	})
}

func (om *OrderedMap) KeysUseChanNoGo() <-chan any {
	ch := make(chan any, len(om.keys))
	for _, key := range om.keys {
		ch <- key
	}
	close(ch)
	return ch
}

func (om *OrderedMap) KeysUseSlice() []any {
	return om.keys
}

func (om *OrderedMap) Iter() column.MapIterator {
	return &mapIter{om: om, iterIndex: -1}
}

type mapIter struct {
	om        *OrderedMap
	iterIndex int
}

func (i *mapIter) Next() bool {
	i.iterIndex++
	return i.iterIndex < len(i.om.keys)
}

func (i *mapIter) Key() any {
	return i.om.keys[i.iterIndex]
}

func (i *mapIter) Value() any {
	return i.om.valuesIter[i.iterIndex]
}

func TestSQLScannerMap(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, clickhouse.Settings{}, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		ctx := context.Background()
		require.NoError(t, err)
		if !CheckMinServerServerVersion(t, conn, 21, 9, 0) {
			t.Skip(fmt.Errorf("unsupported clickhouse version"))
			return
		}
		const ddl = `
		CREATE TABLE test_map (
			  Col1 Map(String, UInt64)
		) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_map")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_map")
		require.NoError(t, err)
		var (
			col1Data = map[string]uint64{
				"key_col_1_1": 1,
				"key_col_1_2": 2,
			}
		)
		require.NoError(t, batch.Append(col1Data))
		require.Equal(t, 1, batch.Rows())
		require.NoError(t, batch.Send())
		var (
			col1 sqlScannerMap
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT * FROM test_map").Scan(&col1))
		assert.Equal(t, col1Data, col1.value)
	})
}

type sqlScannerMap struct {
	value any
}

func (s *sqlScannerMap) Scan(src any) error {
	s.value = src
	return nil
}

func BenchmarkOrderedMapUseChanGo(b *testing.B) {
	m := NewOrderedMap()
	for i := 0; i < 10; i++ {
		m.Put(i, i)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for key := range m.Keys() {
			_, _ = m.Get(key)
		}
	}
}

func BenchmarkOrderedMapKeysUseChanNoGo(b *testing.B) {
	m := NewOrderedMap()
	for i := 0; i < 10; i++ {
		m.Put(i, i)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for key := range m.KeysUseChanNoGo() {
			_, _ = m.Get(key)
		}
	}
}

func BenchmarkOrderedMapKeysUseSlice(b *testing.B) {
	m := NewOrderedMap()
	for i := 0; i < 10; i++ {
		m.Put(i, i)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for key := range m.KeysUseSlice() {
			_, _ = m.Get(key)
		}
	}
}

func BenchmarkOrderedMapKeysUseIter(b *testing.B) {
	m := NewOrderedMap()
	for i := 0; i < 10; i++ {
		m.Put(i, i)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		iter := m.Iter()
		for iter.Next() {
			_ = iter.Key()
			_ = iter.Value()
		}
	}
}

func BenchmarkOrderedMapReflectMapIter(b *testing.B) {
	m := NewOrderedMap()
	for i := 0; i < 10; i++ {
		m.Put(i, i)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		value := reflect.Indirect(reflect.ValueOf(m.values))
		iter := value.MapRange()
		for iter.Next() {
			_ = iter.Key().Interface()
			_ = iter.Value().Interface()
		}
	}
}

func TestOrderedMaps(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		env, err := GetTestEnvironment(testSet)
		require.NoError(t, err)
		opts := ClientOptionsFromEnv(env, clickhouse.Settings{}, protocol == clickhouse.HTTP)
		opts.OrderedMaps = true
		conn, err := GetConnectionWithOptions(&opts)
		require.NoError(t, err)
		CleanupNativeConn(t, conn)
		ctx := context.Background()

		var (
			repeated  []column.MapEntry
			nested    [][]column.MapEntry
			tupleKeys []column.MapEntry
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT map('b', 1, 'a', 2, 'b', 3), [map('y', 1, 'y', 2)], map((1, 'x'), 1)").
			Scan(&repeated, &nested, &tupleKeys))
		assert.Equal(t, []column.MapEntry{{Key: "b", Value: uint8(1)}, {Key: "a", Value: uint8(2)}, {Key: "b", Value: uint8(3)}}, repeated)
		assert.Equal(t, [][]column.MapEntry{{{Key: "y", Value: uint8(1)}, {Key: "y", Value: uint8(2)}}}, nested)
		assert.Equal(t, []column.MapEntry{{Key: []any{uint8(1), "x"}, Value: uint8(1)}}, tupleKeys)

		var (
			inTuple   []any
			inVariant chcol.Variant
			inDynamic chcol.Dynamic
		)
		require.NoError(t, conn.QueryRow(ctx, "SELECT tuple(map('a', 1, 'a', 2)), map('a', 1, 'a', 2)::Variant(Map(String, UInt8), String), map('a', 1, 'a', 2)::Dynamic").
			Scan(&inTuple, &inVariant, &inDynamic))
		twice := []column.MapEntry{{Key: "a", Value: uint8(1)}, {Key: "a", Value: uint8(2)}}
		assert.Equal(t, []any{twice}, inTuple)
		assert.Equal(t, twice, inVariant.Any())
		assert.Equal(t, twice, inDynamic.Any())

		const table = "test_ordered_maps"
		t.Cleanup(func() {
			if err := conn.Exec(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
				t.Logf("failed to drop %s: %v", table, err)
			}
		})
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+" (Col1 Map(String, UInt64)) Engine MergeTree() ORDER BY tuple()"))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
		require.NoError(t, err)
		input := []column.MapEntry{{Key: "z", Value: uint64(1)}, {Key: "a", Value: uint64(2)}, {Key: "z", Value: uint64(3)}}
		require.NoError(t, batch.Append(input))
		require.NoError(t, batch.Send())
		var output []column.MapEntry
		require.NoError(t, conn.QueryRow(ctx, "SELECT Col1 FROM "+table).Scan(&output))
		assert.Equal(t, input, output)
		var text string
		require.NoError(t, conn.QueryRow(ctx, "SELECT toString(Col1) FROM "+table).Scan(&text))
		assert.Equal(t, "{'z':1,'a':2,'z':3}", text)
	})
}
