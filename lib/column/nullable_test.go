package column

import (
	"database/sql"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nullScanner records whether Scan(nil) was called and must not be zeroed beforehand.
type nullScanner struct {
	calls int
}

func (s *nullScanner) Scan(src any) error {
	if src == nil {
		s.calls++
	}
	return nil
}

func TestNullableScanRowNullResetsDestination(t *testing.T) {
	ptr := func(v any) any { return &v }

	tests := []struct {
		name  string
		dest  func() any
		check func(t *testing.T, dest any)
	}{
		{"**int64", func() any { v := new(int64); *v = 42; return &v },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**int64)) }},
		{"**int", func() any { v := new(int); *v = 42; return &v },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**int)) }},
		{"**string", func() any { v := new(string); *v = "stale"; return &v },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**string)) }},
		{"**time.Time", func() any { v := new(time.Time); *v = time.Now(); return &v },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**time.Time)) }},
		{"**decimal.Decimal", func() any { v := decimal.RequireFromString("123.1"); p := &v; return &p },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**decimal.Decimal)) }},
		{"**uuid.UUID", func() any { v := uuid.New(); p := &v; return &p },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**uuid.UUID)) }},
		{"**big.Int", func() any { p := big.NewInt(42); return &p },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**big.Int)) }},
		{"**net.IP", func() any { v := net.ParseIP("127.0.0.1"); p := &v; return &p },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(**net.IP)) }},
		{"*any", func() any { return ptr(int64(42)) },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(*any)) }},
		{"*[]byte", func() any { v := []byte("stale"); return &v },
			func(t *testing.T, dest any) { assert.Nil(t, *dest.(*[]byte)) }},
		{"*sql.NullString", func() any { return &sql.NullString{String: "stale", Valid: true} },
			func(t *testing.T, dest any) { assert.False(t, dest.(*sql.NullString).Valid) }},
		{"*sql.NullInt64", func() any { return &sql.NullInt64{Int64: 42, Valid: true} },
			func(t *testing.T, dest any) { assert.False(t, dest.(*sql.NullInt64).Valid) }},
		{"sql.Scanner is delegated, not reset", func() any { return &nullScanner{calls: 10} },
			func(t *testing.T, dest any) { assert.Equal(t, 11, dest.(*nullScanner).calls) }},
		{"*uuid.UUID keeps its value because UUID.Scan(nil) is a no-op", func() any { v := uuid.MustParse("00000000-0000-0000-0000-000000000001"); return &v },
			func(t *testing.T, dest any) {
				assert.Equal(t, uuid.MustParse("00000000-0000-0000-0000-000000000001"), *dest.(*uuid.UUID))
			}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			col := &Nullable{enable: true}
			col.nulls.Append(1)

			dest := tt.dest()
			require.NoError(t, col.ScanRow(dest, 0))
			tt.check(t, dest)
		})
	}
}

// *decimal.Decimal implements sql.Scanner, so its own Scan(nil) error is returned unchanged.
func TestNullableScanRowNullScannerError(t *testing.T) {
	col := &Nullable{enable: true}
	col.nulls.Append(1)

	dest := decimal.RequireFromString("123.1")
	require.Error(t, col.ScanRow(&dest, 0))
}

func TestNullableScanRowNullErrorsOnNonNillableDestination(t *testing.T) {
	var nilPtr *int64
	tests := []struct {
		name string
		dest any
		want string
	}{
		{"*int64", new(int64), "converting NULL to *int64 is unsupported. try using **int64"},
		{"*string", new(string), "converting NULL to *string is unsupported. try using **string"},
		{"*time.Time", new(time.Time), "converting NULL to *time.Time is unsupported. try using **time.Time"},
		{"*bool", new(bool), "converting NULL to *bool is unsupported. try using **bool"},
		{"nil", nil, "destination must be a non-nil pointer"},
		{"non-pointer", int64(42), "destination must be a non-nil pointer"},
		{"nil *int64", nilPtr, "destination must be a non-nil pointer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			col := &Nullable{enable: true}
			col.nulls.Append(1)

			err := col.ScanRow(tt.dest, 0)
			var convErr *ColumnConverterError
			require.ErrorAs(t, err, &convErr)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestNullableScanRowNullErrorKeepsDestination(t *testing.T) {
	col := &Nullable{enable: true}
	col.nulls.Append(1)

	dest := int64(42)
	require.Error(t, col.ScanRow(&dest, 0))
	assert.Equal(t, int64(42), dest)
}

func TestNullableDateTypesAppendRowEmptyStringPointer(t *testing.T) {
	sc := &ServerContext{Timezone: time.UTC}
	empty := ""
	var nilStr *string

	tests := []struct {
		name     string
		colType  Type
		valid    string
		expected time.Time
	}{
		{
			name:     "Date",
			colType:  "Date",
			valid:    "2024-05-06",
			expected: time.Date(2024, 5, 6, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "DateTime",
			colType:  "DateTime",
			valid:    "2024-05-06 07:08:09 +00:00",
			expected: time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC),
		},
		{
			name:     "Date32",
			colType:  "Date32",
			valid:    "2024-05-06",
			expected: time.Date(2024, 5, 6, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run("Nullable("+tt.name+")", func(t *testing.T) {
			raw, err := Type("Nullable("+tt.colType+")").Column("test", sc)
			require.NoError(t, err)
			col := raw.(*Nullable)

			require.NoError(t, col.AppendRow(&empty))
			require.NoError(t, col.AppendRow(nil))
			require.NoError(t, col.AppendRow(nilStr))
			valid := tt.valid
			require.NoError(t, col.AppendRow(&valid))
			require.Error(t, col.AppendRow(""))

			assert.Equal(t, uint8(1), col.nulls.Row(0))
			assert.Nil(t, col.Row(0, false))
			assert.Equal(t, uint8(1), col.nulls.Row(1))
			assert.Nil(t, col.Row(1, false))
			assert.Equal(t, uint8(1), col.nulls.Row(2))
			assert.Nil(t, col.Row(2, false))
			assert.Equal(t, uint8(0), col.nulls.Row(3))
			got := col.Row(3, false).(*time.Time)
			require.NotNil(t, got)
			assert.True(t, got.Equal(tt.expected), "expected %v, got %v", tt.expected, *got)
		})

		t.Run("Bare "+tt.name, func(t *testing.T) {
			col, err := tt.colType.Column("test", sc)
			require.NoError(t, err)

			require.Error(t, col.AppendRow(&empty))
			require.Error(t, col.AppendRow(""))
			require.NoError(t, col.AppendRow(nilStr))
			valid := tt.valid
			require.NoError(t, col.AppendRow(&valid))

			// Nil *string on a bare date type stores the Unix epoch (1970-01-01 00:00:00 UTC).
			assert.True(t, col.Row(0, false).(time.Time).Equal(time.Unix(0, 0).UTC()))
			assert.True(t, col.Row(1, false).(time.Time).Equal(tt.expected))
		})

		t.Run("Array(Nullable("+tt.name+"))", func(t *testing.T) {
			raw, err := Type("Array(Nullable("+tt.colType+"))").Column("test", sc)
			require.NoError(t, err)
			arrCol := raw.(*Array)
			nullableCol := arrCol.values.(*Nullable)

			valid := tt.valid
			require.NoError(t, arrCol.AppendRow([]*string{&empty, &valid, nil}))

			assert.Equal(t, uint8(1), nullableCol.nulls.Row(0))
			assert.Equal(t, uint8(0), nullableCol.nulls.Row(1))
			assert.Equal(t, uint8(1), nullableCol.nulls.Row(2))

			row := arrCol.Row(0, false).([]*time.Time)
			require.Len(t, row, 3)
			assert.Nil(t, row[0])
			require.NotNil(t, row[1])
			assert.True(t, row[1].Equal(tt.expected))
			assert.Nil(t, row[2])
		})
	}

	t.Run("Nullable(String) keeps empty string", func(t *testing.T) {
		raw, err := Type("Nullable(String)").Column("test", sc)
		require.NoError(t, err)
		col := raw.(*Nullable)

		require.NoError(t, col.AppendRow(&empty))
		assert.Equal(t, uint8(0), col.nulls.Row(0))
		got := col.Row(0, false).(*string)
		require.NotNil(t, got)
		assert.Equal(t, "", *got)
	})
}
