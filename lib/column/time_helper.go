package column

import "time"

// getTimeWithDifferentLocation returns the same time but with different location, e.g.
// "2024-08-15 13:22:34 -03:00" will become "2024-08-15 13:22:34 +04:00".
func getTimeWithDifferentLocation(t time.Time, loc *time.Location) time.Time {
	year, month, day := t.Date()
	hour, minute, sec := t.Clock()

	return time.Date(year, month, day, hour, minute, sec, t.Nanosecond(), loc)
}

// getDateInLocation returns the start of the calendar date of t in loc. This is midnight, except where the clocks of loc
// skip midnight, as at the start of daylight saving time in America/Santiago. There, time.Date can return a time on the
// day before, so the date starts where the skipped period ends.
func getDateInLocation(t time.Time, loc *time.Location) time.Time {
	year, month, day := t.Date()
	date := time.Date(year, month, day, 0, 0, 0, 0, loc)
	if date.Day() != day {
		_, date = date.ZoneBounds()
	}

	return date
}
