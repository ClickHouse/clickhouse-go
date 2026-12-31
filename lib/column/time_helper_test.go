package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetTimeWithDifferentLocation(t *testing.T) {
	tests := []struct {
		in   string
		loc  *time.Location
		want string
	}{
		{
			in:   "2023-02-15 14:02:12.321 +00:00",
			loc:  time.FixedZone("", 60*60),
			want: "2023-02-15 14:02:12.321 +01:00",
		},
		{
			in:   "2023-02-15 14:02:12.321 +03:00",
			loc:  time.FixedZone("", -4*60*60),
			want: "2023-02-15 14:02:12.321 -04:00",
		},
		{
			in:   "2024-02-29 02:01:12 -06:00",
			loc:  time.FixedZone("", -4*60*60),
			want: "2024-02-29 02:01:12 -04:00",
		},
		{
			in:   "2023-02-15 04:02:12.321 +02:00",
			loc:  time.UTC,
			want: "2023-02-15 04:02:12.321 +00:00",
		},
		{
			in:   "2023-02-15 04:02:12.321 +00:00",
			loc:  time.UTC,
			want: "2023-02-15 04:02:12.321 +00:00",
		},
	}
	for _, tt := range tests {
		in, _ := time.Parse(defaultDateTime64FormatWithZone, tt.in)
		got := getTimeWithDifferentLocation(in, tt.loc)
		assert.Equal(t, tt.want, got.Format(defaultDateTime64FormatWithZone))
	}
}

func TestGetDateInLocation(t *testing.T) {
	tests := []struct {
		zone string
		date string
		want string
	}{
		{zone: "UTC", date: "2026-09-06", want: "2026-09-06T00:00:00Z"},
		{zone: "America/Santiago", date: "2026-09-05", want: "2026-09-05T00:00:00-04:00"},
		// the clocks go from 00:00 to 01:00, west and east of UTC
		{zone: "America/Santiago", date: "2026-09-06", want: "2026-09-06T01:00:00-03:00"},
		{zone: "Asia/Beirut", date: "2026-03-29", want: "2026-03-29T01:00:00+03:00"},
		// the clocks go from 01:00 back to 00:00
		{zone: "America/Havana", date: "2026-11-01", want: "2026-11-01T00:00:00-04:00"},
		// the zone skips the whole day, so its start is the start of the next one
		{zone: "Pacific/Apia", date: "2011-12-30", want: "2011-12-31T00:00:00+14:00"},
	}
	for _, tt := range tests {
		t.Run(tt.zone+" "+tt.date, func(t *testing.T) {
			loc, err := time.LoadLocation(tt.zone)
			require.NoError(t, err)
			date, err := time.Parse(time.DateOnly, tt.date)
			require.NoError(t, err)

			assert.Equal(t, tt.want, getDateInLocation(date, loc).Format(time.RFC3339))
		})
	}
}

var benchmarkResultTime time.Time

func BenchmarkGetTimeWithDifferentLocation(b *testing.B) {
	t := time.Date(2023, time.April, 12, 1, 12, 33, 0, time.UTC)
	loc := time.FixedZone("", 4*60*60)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchmarkResultTime = getTimeWithDifferentLocation(t, loc)
	}
}
