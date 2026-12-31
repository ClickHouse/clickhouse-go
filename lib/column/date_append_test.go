package column

import (
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDate32AppendTimeOfDayBefore1970(t *testing.T) {
	noon := time.Date(1965, time.May, 1, 12, 0, 0, 0, time.UTC)
	col := &Date32{location: time.UTC}

	for _, v := range []any{noon, &noon, sql.NullTime{Time: noon, Valid: true}, &sql.NullTime{Time: noon, Valid: true}} {
		require.NoError(t, col.AppendRow(v))
	}
	for _, v := range []any{[]time.Time{noon}, []*time.Time{&noon}} {
		_, err := col.Append(v)
		require.NoError(t, err)
	}

	require.Equal(t, 6, col.Rows())
	for i := range col.Rows() {
		assert.Equal(t, "1965-05-01", col.row(i).Format(time.DateOnly))
	}
}

func TestDateStringIgnoresLocation(t *testing.T) {
	loc, err := time.LoadLocation("Pacific/Apia")
	require.NoError(t, err)

	// Pacific/Apia skipped this whole day
	const day = "2011-12-30"
	date := &Date{location: loc}
	require.NoError(t, date.AppendRow(day))
	assert.Equal(t, day, date.col.Row(0).Format(time.DateOnly))

	date32 := &Date32{location: loc}
	require.NoError(t, date32.AppendRow(day))
	assert.Equal(t, day, date32.col.Row(0).Format(time.DateOnly))
}
