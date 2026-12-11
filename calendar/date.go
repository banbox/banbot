package calendar

const (
	secsDay   = 86400
	secsWeek  = 7 * secsDay
	secsMonth = 30 * secsDay
	secsYear  = 365 * secsDay
	msDay     = int64(secsDay) * 1000
)

// floorDiv is integer division rounding towards negative infinity (b > 0).
func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b < 0 {
		q--
	}
	return q
}

// ceilDiv is integer division rounding towards positive infinity (b > 0).
func ceilDiv(a, b int64) int64 {
	q := a / b
	if a%b > 0 {
		q++
	}
	return q
}

// epochDay returns the days since 1970-01-01 of a proleptic Gregorian date.
func epochDay(y, m, d int) int {
	if m <= 2 {
		y--
	}
	era := int(floorDiv(int64(y), 400))
	yoe := y - era*400
	mp := m - 3
	if m <= 2 {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// civil is the inverse of epochDay.
func civil(z int) (y, m, d int) {
	z += 719468
	era := int(floorDiv(int64(z), 146097))
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = doy - (153*mp+2)/5 + 1
	if mp < 10 {
		m = mp + 3
	} else {
		m = mp - 9
	}
	if m <= 2 {
		y++
	}
	return
}

// splitDate splits a YYYYMMDD date. ok is false when it is not a real calendar date.
func splitDate(date int32) (y, m, d int, ok bool) {
	y, m, d = int(date/10000), int(date/100%100), int(date%100)
	if date <= 0 || m < 1 || m > 12 || d < 1 || d > 31 {
		return y, m, d, false
	}
	y2, m2, d2 := civil(epochDay(y, m, d))
	return y, m, d, y == y2 && m == m2 && d == d2
}

// dateOfEpochDay returns the YYYYMMDD date of days since 1970-01-01.
func dateOfEpochDay(z int) int32 {
	y, m, d := civil(z)
	return int32(y*10000 + m*100 + d)
}

// epochDayOf returns the days since 1970-01-01 of a valid YYYYMMDD date.
func epochDayOf(date int32) int {
	return epochDay(int(date/10000), int(date/100%100), int(date%100))
}

// weekdayOf returns the weekday (0 = Sunday, as time.Weekday) of days since 1970-01-01.
func weekdayOf(z int) int {
	w := (z + 4) % 7
	if w < 0 {
		w += 7
	}
	return w
}

// weekSeq numbers Monday-based calendar weeks; the week of Monday 1970-01-05 is 0.
func weekSeq(z int) int {
	return int(floorDiv(int64(z-4), 7))
}
