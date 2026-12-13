// Package report reads the files a finished backtest leaves in its report directory.
package report

import (
	"bytes"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/banbox/banbot/core"
	"gopkg.in/yaml.v3"
)

const (
	// LogPageBytes is the largest log page.
	LogPageBytes = 32 << 10
	// LogLineLookback is how far back a filtered page looks for a line boundary.
	LogLineLookback = 64 << 10
)

// LogQuery selects a log page: End is the byte offset the page ends at (zero means the end of the
// file), Limit the page size in bytes, StartMS and EndMS an optional replay-time window.
type LogQuery struct {
	End, Limit     int64
	StartMS, EndMS int64
}

// Filtered reports whether the query selects a replay-time window.
func (q LogQuery) Filtered() bool { return q.StartMS != 0 || q.EndMS != 0 }

// LogPage is one page of log text; Start is the offset the page begins at.
type LogPage struct {
	Data   string
	Start  int64
	Status string
}

func pageLimit(value, fallback, maximum int64) int64 {
	if value <= 0 {
		return fallback
	}
	return min(value, maximum)
}

// ReadLogPage reads one page of a log file, walking backwards from q.End (the end of file when zero).
// With a replay-time window the page keeps only the lines whose replay time falls inside it.
func ReadLogPage(file *os.File, args LogQuery, location *time.Location) (LogPage, error) {
	var page LogPage
	info, err := file.Stat()
	if err != nil {
		return page, err
	}
	size := info.Size()
	if size == 0 {
		page.Status = "empty"
		return page, nil
	}
	end := args.End
	if end == 0 {
		end = size
	} else if end < 0 {
		end = size + end + 1
	}
	end = min(max(end, 0), size)
	start := max(0, end-pageLimit(args.Limit, 10240, LogPageBytes))
	readStart := start
	if args.Filtered() {
		readStart = max(0, start-LogLineLookback)
	}
	data := make([]byte, end-readStart)
	if len(data) > 0 {
		if _, err := file.ReadAt(data, readStart); err != nil {
			return page, err
		}
	}
	page.Start = start
	if !args.Filtered() {
		page.Data, page.Status = string(data), "ok"
		return page, nil
	}
	// Align the cursor to a line boundary when possible. Oversized lines are
	// skipped in bounded chunks, so a page always advances toward byte zero.
	if start > 0 {
		split := start - readStart
		if boundary := bytes.LastIndexByte(data[:split], '\n'); boundary >= 0 || readStart == 0 {
			page.Start = readStart + int64(boundary+1)
			data = data[boundary+1:]
		} else if _, rest, ok := bytes.Cut(data[split:], []byte{'\n'}); ok {
			data = rest
		} else {
			data = nil
		}
	}
	if end < size {
		data = data[:bytes.LastIndexByte(data, '\n')+1]
	}
	page.Status = "unparseable"
	var matches bytes.Buffer
	for len(data) > 0 {
		line, rest, newline := bytes.Cut(data, []byte{'\n'})
		data = rest
		stamp := ReplayTime(line, location)
		if stamp <= 0 {
			continue
		}
		if stamp < args.StartMS || args.EndMS > 0 && stamp >= args.EndMS {
			if page.Status == "unparseable" {
				page.Status = "no_match"
			}
			continue
		}
		page.Status = "ok"
		matches.Write(line)
		if newline {
			matches.WriteByte('\n')
		}
	}
	page.Data = matches.String()
	return page, nil
}

var (
	backtestLogPrefix      = regexp.MustCompile(`^\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d{3}( [+-]\d\d:\d\d)? (?:DEBUG|INFO|WARN|ERROR|DPANIC|PANIC|FATAL) (?:[^ ]+\.go:\d+ )?`)
	backtestLogDerivedTime = regexp.MustCompile(`^late derived leg sid=\d+ time_ms=(\d+)\s*$`)
	backtestLogWalletTime  = regexp.MustCompile(`^(?:runtime )?stake amount changed by stake_pct d=(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d{3}(?: [+-]\d\d:\d\d)?) old=`)
	backtestLogLocalTime   = regexp.MustCompile(`^(?:refreshed pairs at date=|RefreshPairJobs date=|ensure third-party series after pair refresh date=|wallet \S+ BOMB at |wallet equity \S+ <= 0 at )(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)(?:[\s,(]|$)`)
)

// The log prefix is process time. Only known message fields identify replay time.
// ReplayTime extracts the replay time of a log line from its known message fields, or zero.
func ReplayTime(line []byte, location *time.Location) int64 {
	prefix := backtestLogPrefix.FindSubmatchIndex(line)
	if prefix == nil {
		return 0
	}
	message := line[prefix[1]:]
	legacy := prefix[2] == -1
	if legacy {
		// Before configurable display timezones, Banbot set time.Local to UTC.
		location = time.UTC
	}
	if match := backtestLogDerivedTime.FindSubmatch(message); match != nil {
		ms, err := strconv.ParseInt(string(match[1]), 10, 64)
		if err == nil {
			return ms
		}
	}
	if match := backtestLogWalletTime.FindSubmatch(message); match != nil {
		layout := "2006/01/02 15:04:05.000 -07:00"
		if legacy {
			layout = "2006/01/02 15:04:05.000"
		}
		if stamp, err := time.Parse(layout, string(match[1])); err == nil {
			return stamp.UnixMilli()
		}
	}
	if location != nil {
		if match := backtestLogLocalTime.FindSubmatch(message); match != nil {
			return localTimeMS(string(match[1]), location)
		}
	}
	return 0
}

func localTimeMS(value string, location *time.Location) int64 {
	stamp, err := time.ParseInLocation(core.DefaultDateFmt, value, location)
	if err != nil || stamp.Format(core.DefaultDateFmt) != value {
		return 0
	}
	// Reject clock times repeated when a zone changes its UTC offset.
	_, offset := stamp.Zone()
	for _, probe := range []time.Time{stamp.Add(-24 * time.Hour), stamp.Add(24 * time.Hour)} {
		_, other := probe.Zone()
		if other != offset && stamp.Add(time.Duration(offset-other)*time.Second).Format(core.DefaultDateFmt) == value {
			return 0
		}
	}
	return stamp.UnixMilli()
}

// DisplayLocation is the display_timezone a stored configuration names, or nil when it names none or
// the text is unusable.
func DisplayLocation(configYAML string) *time.Location {
	if len(configYAML) > 1<<20 {
		return nil
	}
	var cfg struct {
		DisplayTimezone string `yaml:"display_timezone"`
	}
	if yaml.Unmarshal([]byte(configYAML), &cfg) != nil || cfg.DisplayTimezone == "" || cfg.DisplayTimezone == "Local" {
		return nil
	}
	location, _ := time.LoadLocation(cfg.DisplayTimezone)
	return location
}
