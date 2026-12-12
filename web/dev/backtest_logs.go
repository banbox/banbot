package dev

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

const (
	backtestLogPageBytes    = 32 << 10
	backtestLogLineLookback = 64 << 10
)

type backtestLogArgs struct {
	TaskID  int64 `query:"task_id" json:"task_id" validate:"required"`
	End     int64 `query:"end" json:"end,omitempty"`
	Limit   int64 `query:"limit" json:"limit,omitempty"`
	StartMS int64 `query:"start_ms" json:"start_ms,omitempty"`
	EndMS   int64 `query:"end_ms" json:"end_ms,omitempty"`
}

func (a backtestLogArgs) filtered() bool { return a.StartMS != 0 || a.EndMS != 0 }

type backtestLogPage struct {
	Data   string `json:"data"`
	Start  int64  `json:"start"`
	Status string `json:"status"`
}

func (s *DevServer) getBtLogs(c *fiber.Ctx) error {
	var args backtestLogArgs
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	if args.TaskID <= 0 || args.StartMS < 0 || args.EndMS < 0 || args.EndMS > 0 && args.StartMS > args.EndMS {
		return fiber.NewError(fiber.StatusBadRequest, "invalid task_id or log time window")
	}
	queries, conn, err := s.Conn()
	if err != nil {
		return err
	}
	task, lookupErr := queries.GetTask(c.UserContext(), args.TaskID)
	conn.Close()
	if errors.Is(lookupErr, sql.ErrNoRows) || lookupErr == nil && task.Mode != "backtest" {
		return fiber.ErrNotFound
	}
	if lookupErr != nil {
		return lookupErr
	}
	file, openErr := s.openBacktestLog(task, !args.filtered())
	if openErr != nil {
		return openErr
	}
	if file == nil {
		page := backtestLogPage{Status: "missing"}
		if !args.filtered() {
			page.Data = "no logs"
		}
		return c.JSON(page)
	}
	defer file.Close()
	var location *time.Location
	if args.filtered() && len(task.Config) <= 1<<20 {
		var cfg struct {
			DisplayTimezone string `yaml:"display_timezone"`
		}
		if yaml.Unmarshal([]byte(task.Config), &cfg) == nil && cfg.DisplayTimezone != "" && cfg.DisplayTimezone != "Local" {
			location, _ = time.LoadLocation(cfg.DisplayTimezone)
		}
	}
	page, readErr := readBacktestLogPage(file, args, location)
	if readErr != nil {
		return fmt.Errorf("read backtest log: %w", readErr)
	}
	return c.JSON(page)
}

func (s *DevServer) openBacktestLog(task *ormu.Task, preferFailure bool) (*os.File, error) {
	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return nil, err
	}
	taskDir, err := s.taskBaseDir(task)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(dirs, taskDir) {
		dirs = append(dirs, taskDir)
	}
	rootDir, err := filepath.Abs(s.BacktestDir())
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(rootDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	taskPath, err := filepath.Rel(rootDir, taskDir)
	if err != nil {
		return nil, err
	}
	info, err := root.Lstat(taskPath)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("backtest task path is not a directory")
	}
	taskRoot, err := root.OpenRoot(taskPath)
	if err != nil {
		return nil, err
	}
	defer taskRoot.Close()
	var candidates []string
	if preferFailure && task.Status == ormu.BtStatusFail {
		candidates = append(candidates, filepath.Join(taskDir, backtestFailureLog))
	}
	for _, dir := range dirs {
		candidates = append(candidates, filepath.Join(dir, "out.log"))
	}
	for _, candidate := range candidates {
		path, err := filepath.Rel(taskDir, candidate)
		if err != nil {
			return nil, err
		}
		info, err := taskRoot.Stat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("backtest log is not a regular file")
		}
		if path == backtestFailureLog && info.Size() == 0 {
			continue
		}
		return taskRoot.Open(path)
	}
	return nil, nil
}

func readBacktestLogPage(file *os.File, args backtestLogArgs, location *time.Location) (backtestLogPage, error) {
	var page backtestLogPage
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
	start := max(0, end-pageLimit(args.Limit, 10240, backtestLogPageBytes))
	readStart := start
	if args.filtered() {
		readStart = max(0, start-backtestLogLineLookback)
	}
	data := make([]byte, end-readStart)
	if len(data) > 0 {
		if _, err := file.ReadAt(data, readStart); err != nil {
			return page, err
		}
	}
	page.Start = start
	if !args.filtered() {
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
		stamp := backtestLogReplayTime(line, location)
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
func backtestLogReplayTime(line []byte, location *time.Location) int64 {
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
			return backtestLogLocalTimeMS(string(match[1]), location)
		}
	}
	return 0
}

func backtestLogLocalTimeMS(value string, location *time.Location) int64 {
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
