package issues

import (
	"bytes"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2426
//
// A real server does not send a key outside the dictionary, so the test builds the column bytes.
func Test2426(t *testing.T) {
	const (
		additionalKeys = 1 << 9
		rows           = 3
	)
	keyTypes := []struct {
		name string
		put  func(buffer *proto.Buffer, key uint64)
	}{
		{"UInt8", func(b *proto.Buffer, key uint64) { b.PutUInt8(uint8(key)) }},
		{"UInt16", func(b *proto.Buffer, key uint64) { b.PutUInt16(uint16(key)) }},
		{"UInt32", func(b *proto.Buffer, key uint64) { b.PutUInt32(uint32(key)) }},
		{"UInt64", func(b *proto.Buffer, key uint64) { b.PutUInt64(key) }},
	}
	// Each dictionary has 2 entries: the default value and "a".
	dictionaries := []struct {
		chType column.Type
		data   []byte
	}{
		{"LowCardinality(String)", []byte("\x00\x01a")},
		{"LowCardinality(Nullable(String))", []byte("\x00\x01a")},
		{"LowCardinality(FixedString(1))", []byte("\x00a")},
	}
	decode := func(t *testing.T, chType column.Type, data []byte, keyType int, lastKey uint64) (column.Interface, error) {
		t.Helper()
		var buffer proto.Buffer
		buffer.PutUInt64(additionalKeys | uint64(keyType))
		buffer.PutInt64(2)
		buffer.PutRaw(data)
		buffer.PutInt64(rows)
		for _, key := range []uint64{0, 1, lastKey} {
			keyTypes[keyType].put(&buffer, key)
		}
		col, err := chType.Column("test", nil)
		require.NoError(t, err)
		return col, col.Decode(proto.NewReader(bytes.NewReader(buffer.Buf)), rows)
	}

	for _, dictionary := range dictionaries {
		for i, keyType := range keyTypes {
			t.Run(string(dictionary.chType)+"/"+keyType.name, func(t *testing.T) {
				col, err := decode(t, dictionary.chType, dictionary.data, i, 1)
				require.NoError(t, err)
				var value string
				require.NoError(t, col.ScanRow(&value, rows-1))
				require.Equal(t, "a", value)

				// 2 is the first key outside the dictionary.
				badKeys := []uint64{2, 48}
				if keyType.name == "UInt64" {
					// This key is negative when it is converted to an int.
					badKeys = append(badKeys, 1<<63)
				}
				for _, key := range badKeys {
					_, err := decode(t, dictionary.chType, dictionary.data, i, key)
					var columnErr *column.Error
					require.ErrorAs(t, err, &columnErr, "key %d", key)
					require.ErrorContains(t, err, "out of range")
				}
			})
		}
	}
}
