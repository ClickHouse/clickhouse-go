package column

import (
	"bytes"
	"encoding/binary"
	"math"
	"runtime"
	"strconv"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"
)

// untrustedCounts are counts that a broken or hostile reply can put in a
// state prefix, each followed by the end of the stream.
var untrustedCounts = []uint64{1 << 22, 1 << 40, 1 << 62, math.MaxInt64 + 1, math.MaxUint64}

// requireBoundedDecode runs decode and checks that it fails at the end of the
// stream without reserving memory for the count it read (#2216).
func requireBoundedDecode(t *testing.T, count uint64, decode func() error) {
	t.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err := decode()
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "count %d", count)
}

// statePrefix returns a state prefix: the serialization version, the uvarints
// given, and then nothing.
func statePrefix(version uint64, uvarints ...uint64) []byte {
	b := binary.LittleEndian.AppendUint64(nil, version)
	for _, v := range uvarints {
		b = binary.AppendUvarint(b, v)
	}
	return b
}

func TestDynamicReadStatePrefixUntrustedTypeCount(t *testing.T) {
	for name, version := range map[string][]uint64{
		"v3": {DynamicSerializationVersion},
		"v1": {DynamicDeprecatedSerializationVersion, 32}, // max_types = 32
	} {
		t.Run(name, func(t *testing.T) {
			// Counts in ascending order: the first failure stops the subtest
			// before a larger count can stop the test binary.
			for _, count := range untrustedCounts {
				payload := statePrefix(version[0], append(version[1:], count)...)
				col, err := Type("Dynamic").Column("d", &ServerContext{})
				require.NoError(t, err)
				requireBoundedDecode(t, count, func() error {
					return col.(*Dynamic).ReadStatePrefix(proto.NewReader(bytes.NewReader(payload)))
				})
			}
		})
	}
}

func TestJSONReadStatePrefixUntrustedPathCount(t *testing.T) {
	for name, version := range map[string][]uint64{
		"v3": {JSONObjectSerializationVersion},
		"v0": {JSONDeprecatedObjectSerializationVersion, 1024}, // max_dynamic_paths = 1024
	} {
		t.Run(name, func(t *testing.T) {
			for _, count := range untrustedCounts {
				payload := statePrefix(version[0], append(version[1:], count)...)
				col := newTestJSONColumn(t)
				requireBoundedDecode(t, count, func() error {
					return col.ReadStatePrefix(proto.NewReader(bytes.NewReader(payload)))
				})
			}
		})
	}
}

// TestDynamicReadStatePrefixManyTypes checks that a type list longer than the
// capacity reserved up front is still read in full.
func TestDynamicReadStatePrefixManyTypes(t *testing.T) {
	const n = maxCountAllocHint + 3
	payload := statePrefix(DynamicSerializationVersion, n)
	for i := 1; i <= n; i++ {
		typ := "FixedString(" + strconv.Itoa(i) + ")"
		payload = binary.AppendUvarint(payload, uint64(len(typ)))
		payload = append(payload, typ...)
	}
	col, err := Type("Dynamic").Column("d", &ServerContext{})
	require.NoError(t, err)
	dyn := col.(*Dynamic)
	require.NoError(t, dyn.ReadStatePrefix(proto.NewReader(bytes.NewReader(payload))))
	require.Len(t, dyn.columns, n)
}

// TestJSONReadStatePrefixManyPaths checks that a path list longer than the
// capacity reserved up front is still read in full.
func TestJSONReadStatePrefixManyPaths(t *testing.T) {
	const n = maxCountAllocHint + 3
	payload := statePrefix(JSONObjectSerializationVersion, n)
	for i := 0; i < n; i++ {
		path := "p" + strconv.Itoa(i)
		payload = binary.AppendUvarint(payload, uint64(len(path)))
		payload = append(payload, path...)
	}
	// Each dynamic path has a Dynamic state prefix with no types.
	for i := 0; i < n; i++ {
		payload = binary.LittleEndian.AppendUint64(payload, DynamicSerializationVersion)
		payload = binary.AppendUvarint(payload, 0)
	}
	col := newTestJSONColumn(t)
	require.NoError(t, col.ReadStatePrefix(proto.NewReader(bytes.NewReader(payload))))
	require.Len(t, col.dynamicPaths, n)
	require.Len(t, col.dynamicColumns, n)
	require.Equal(t, n, col.totalDynamicPaths)
}
