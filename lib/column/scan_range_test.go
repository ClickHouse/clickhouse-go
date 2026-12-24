package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestArrayScanRejectsOutOfRangeIntegerConversions(t *testing.T) {
	testCases := []struct {
		name    string
		chType  string
		value   any
		dest    any
		wantErr bool
	}{
		{
			name:    "int64 into int16",
			chType:  "Array(Int64)",
			value:   []int64{4294967301},
			dest:    new([]int16),
			wantErr: true,
		},
		{
			name:    "uint64 into int64",
			chType:  "Array(UInt64)",
			value:   []uint64{18446744073709551615},
			dest:    new([]int64),
			wantErr: true,
		},
		{
			name:    "negative int64 into uint8",
			chType:  "Array(Int64)",
			value:   []int64{-1},
			dest:    new([]uint8),
			wantErr: true,
		},
		{
			name:    "float64 into int64",
			chType:  "Array(Float64)",
			value:   []float64{1e30},
			dest:    new([]int64),
			wantErr: true,
		},
		{
			name:   "int64 fits in int16",
			chType: "Array(Int64)",
			value:  []int64{-32768},
			dest:   new([]int16),
		},
		{
			name:   "int64 fits in uint8",
			chType: "Array(Int64)",
			value:  []int64{255},
			dest:   new([]uint8),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			col, err := Type(tc.chType).Column("arr", nil)
			require.NoError(t, err)
			require.NoError(t, col.AppendRow(tc.value))

			err = col.ScanRow(tc.dest, 0)
			if tc.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "does not fit")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestNestedArrayScanRejectsOutOfRangeIntegerConversion(t *testing.T) {
	col, err := Type("Array(Array(Int64))").Column("arr", nil)
	require.NoError(t, err)
	require.NoError(t, col.AppendRow([][]int64{{4294967301}}))

	var got [][]int16
	err = col.ScanRow(&got, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not fit")
}

func TestTupleScanRejectsOutOfRangeIntegerConversion(t *testing.T) {
	col, err := Type("Tuple(a Int64)").Column("tuple", nil)
	require.NoError(t, err)
	require.NoError(t, col.AppendRow(map[string]any{"a": int64(4294967301)}))

	var got struct {
		A int16 `ch:"a"`
	}
	err = col.ScanRow(&got, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not fit")

	valid, err := Type("Tuple(a Int64)").Column("tuple", nil)
	require.NoError(t, err)
	require.NoError(t, valid.AppendRow(map[string]any{"a": int64(30000)}))
	require.NoError(t, valid.ScanRow(&got, 0))
	require.Equal(t, int16(30000), got.A)
}
