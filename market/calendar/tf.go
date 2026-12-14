package calendar

import (
	"fmt"
	"math"
)

func RoundSecsTF(secs int) string {
	if secs < 60 {
		if secs >= 45 {
			return "1m"
		} else if secs > 23 {
			return "30s"
		} else if secs > 17 {
			return "20s"
		} else if secs > 12 {
			return "15s"
		} else if secs > 7 {
			return "10s"
		} else if secs > 3 {
			return "5s"
		}
		return fmt.Sprintf("%ds", secs)
	}
	var tf = ""
	unitHours := float64(secs) / 3600
	unitHoursRd := int(math.Round(unitHours))
	if unitHoursRd >= 24*22 {
		mons := int(math.Round(float64(unitHoursRd) / 24 / 30))
		tf = fmt.Sprintf("%dM", mons)
	} else if unitHoursRd >= 24*5.5 {
		weeks := int(math.Round(float64(unitHoursRd) / 24 / 7))
		tf = fmt.Sprintf("%dw", weeks)
	} else if unitHoursRd >= 19 {
		days := int(math.Round(float64(unitHoursRd) / 24))
		tf = fmt.Sprintf("%dd", days)
	} else if unitHoursRd >= 4 {
		tf = fmt.Sprintf("%dh", int(math.Round(float64(unitHoursRd)/4))*4)
	} else if unitHoursRd >= 1 && unitHours >= 0.7 {
		tf = fmt.Sprintf("%dh", unitHoursRd)
	} else if unitHours >= 0.4 {
		tf = "30m"
	} else if unitHours >= 0.19 {
		tf = "15m"
	} else if unitHours >= 0.066 {
		minutes := max(1, int(math.Round(unitHours*12))) * 5
		tf = fmt.Sprintf("%dm", minutes)
	} else {
		minutes := max(1, int(math.Round(unitHours*60)))
		tf = fmt.Sprintf("%dm", minutes)
	}
	return tf
}

func SecsToTfNum(secs int) (string, int) {
	if secs%secsDay == 0 {
		return "1d", secs / secsDay
	} else if secs%3600 == 0 {
		return "1h", secs / 3600
	} else if secs%(60*15) == 0 {
		return "15m", secs / 60 / 15
	} else if secs%(60*5) == 0 {
		return "5m", secs / 60 / 5
	} else if secs%60 == 0 {
		return "1m", secs / 60
	}
	return "1m", secs / 60
}
