package calendarsync

import "time"

// dateEpochDay returns the days since 1970-01-01 of a YYYYMMDD date; ok is false when it is not a real date.
func dateEpochDay(date int32) (int, bool) {
	y, m, d := int(date/10000), time.Month(date/100%100), int(date%100)
	if date <= 0 || m < 1 || m > 12 || d < 1 || d > 31 {
		return 0, false
	}
	t := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	if t.Year() != y || t.Month() != m || t.Day() != d {
		return 0, false
	}
	return int(t.Unix() / 86400), true
}

// epochDayDate returns the YYYYMMDD date of days since 1970-01-01.
func epochDayDate(z int) int32 {
	t := time.Unix(int64(z)*86400, 0).UTC()
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// addDays shifts a valid YYYYMMDD date by n calendar days.
func addDays(date int32, n int) int32 {
	z, _ := dateEpochDay(date)
	return epochDayDate(z + n)
}

// dateOfMS returns the calendar date (YYYYMMDD) of a UTC millisecond time in loc.
func dateOfMS(ms int64, loc *time.Location) int32 {
	t := time.UnixMilli(ms).In(loc)
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// dateMidnightMS returns the UTC milliseconds of 00:00 in loc of a valid YYYYMMDD date.
func dateMidnightMS(date int32, loc *time.Location) int64 {
	return time.Date(int(date/10000), time.Month(date/100%100), int(date%100), 0, 0, 0, 0, loc).UnixMilli()
}
