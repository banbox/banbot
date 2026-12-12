package dev

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

const (
	backtestSignalsScanBytes = 1 << 20
	backtestSignalsLineBytes = 64 << 10
)

type backtestSignalArgs struct {
	TaskID    int64  `query:"task_id" json:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
	Symbol    string `query:"symbol" json:"symbol,omitempty"`
	Timeframe string `query:"timeframe" json:"timeframe,omitempty"`
	StartMS   int64  `query:"start_ms" json:"start_ms,omitempty" jsonschema:"Inclusive event timestamp in milliseconds"`
	EndMS     int64  `query:"end_ms" json:"end_ms,omitempty" jsonschema:"Exclusive event timestamp in milliseconds"`
	Cursor    string `query:"cursor" json:"cursor,omitempty" jsonschema:"Continuation cursor from the previous page"`
	Limit     int64  `query:"limit" json:"limit,omitempty" jsonschema:"Maximum records per page (default 100, at most 500)"`
}

type backtestSignalPage struct {
	Available  bool                       `json:"available"`
	Version    int                        `json:"version,omitempty"`
	Items      []biz.BacktestSignalRecord `json:"items"`
	NextCursor string                     `json:"next_cursor,omitempty"`
}

// Next lets the MCP adapter report the continuation cursor.
func (p backtestSignalPage) Next() string { return p.NextCursor }

type backtestSignalArgError struct {
	field   string
	message string
}

func (e *backtestSignalArgError) Error() string { return e.field + ": " + e.message }

func invalidBacktestSignalCursor() error {
	return &backtestSignalArgError{"cursor", "expected a cursor from this report"}
}

func (s *DevServer) btSignalPage(ctx context.Context, args backtestSignalArgs) (backtestSignalPage, error) {
	taskID := args.TaskID
	op.SourceFrom(ctx).TaskID = &taskID
	queries, conn, err := s.Conn()
	if err != nil {
		return backtestSignalPage{}, err
	}
	task, lookupErr := queries.GetTask(ctx, args.TaskID)
	conn.Close()
	if errors.Is(lookupErr, sql.ErrNoRows) || lookupErr == nil && task.Mode != "backtest" {
		return backtestSignalPage{}, fiber.ErrNotFound
	}
	if lookupErr != nil {
		return backtestSignalPage{}, lookupErr
	}
	page, readErr := s.backtestSignals(ctx, task, args)
	var invalid *backtestSignalArgError
	if errors.As(readErr, &invalid) {
		return backtestSignalPage{}, op.Invalid(invalid.field, invalid.message)
	}
	return page, readErr
}

func (s *DevServer) backtestSignals(ctx context.Context, task *ormu.Task, args backtestSignalArgs) (backtestSignalPage, error) {
	page := backtestSignalPage{Items: []biz.BacktestSignalRecord{}}
	var cursor int64
	if args.Cursor != "" {
		var err error
		cursor, err = strconv.ParseInt(args.Cursor, 10, 64)
		if err != nil || cursor <= 0 || strconv.FormatInt(cursor, 10) != args.Cursor {
			return page, invalidBacktestSignalCursor()
		}
	}
	if args.StartMS < 0 || (args.EndMS > 0 && args.StartMS > args.EndMS) {
		return page, &backtestSignalArgError{"start_ms", "expected a nonnegative timestamp no later than end_ms"}
	}
	if args.EndMS < 0 {
		return page, &backtestSignalArgError{"end_ms", "expected a nonnegative timestamp"}
	}
	if args.Limit < 0 {
		return page, &backtestSignalArgError{"limit", "expected a nonnegative limit"}
	}

	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return page, err
	}
	rootDir, err := filepath.Abs(s.BacktestDir())
	if err != nil {
		return page, err
	}
	root, err := os.OpenRoot(rootDir)
	if os.IsNotExist(err) {
		return page, nil
	}
	if err != nil {
		return page, err
	}
	defer root.Close()
	for _, dir := range dirs {
		path, err := filepath.Rel(rootDir, filepath.Join(dir, biz.BacktestSignalsFile))
		if err != nil {
			return page, err
		}
		info, err := root.Stat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return page, err
		}
		if !info.Mode().IsRegular() {
			return page, fmt.Errorf("backtest signals report is not a regular file")
		}
		file, err := root.Open(path)
		if err != nil {
			return page, err
		}
		defer file.Close()
		return readBacktestSignalPage(ctx, file, args, cursor)
	}
	return page, nil
}

func readBacktestSignalPage(ctx context.Context, file *os.File, args backtestSignalArgs, cursor int64) (backtestSignalPage, error) {
	var page backtestSignalPage
	info, err := file.Stat()
	if err != nil {
		return page, err
	}
	size := info.Size()
	headerReader := bufio.NewReaderSize(io.NewSectionReader(file, 0, size), backtestSignalsLineBytes)
	header, err := headerReader.ReadSlice('\n')
	if err != nil && err != io.EOF {
		return page, fmt.Errorf("read backtest signals header: %w", err)
	}
	var version struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(header, &version); err != nil || version.Version == 0 {
		return page, fmt.Errorf("malformed backtest signals header")
	}
	if version.Version != biz.BacktestSignalsVersion {
		return page, fmt.Errorf("unsupported backtest signals version %d", version.Version)
	}
	offset := int64(len(header))
	if cursor != 0 {
		if cursor < offset || cursor > size {
			return page, invalidBacktestSignalCursor()
		}
		var previous [1]byte
		if _, err := file.ReadAt(previous[:], cursor-1); err != nil {
			return page, err
		}
		if previous[0] != '\n' {
			return page, invalidBacktestSignalCursor()
		}
		offset = cursor
	}

	page.Available = true
	page.Version = version.Version
	page.Items = []biz.BacktestSignalRecord{}
	scanEnd := offset + min(size-offset, backtestSignalsScanBytes)
	reader := bufio.NewReaderSize(io.NewSectionReader(file, offset, scanEnd-offset), backtestSignalsLineBytes)
	limit := int(pageLimit(args.Limit, 100, 500))
	for offset < scanEnd && len(page.Items) < limit {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		line, err := reader.ReadSlice('\n')
		if err == io.EOF {
			if offset+int64(len(line)) < scanEnd {
				return page, io.ErrUnexpectedEOF
			}
			if scanEnd < size {
				// The scan budget can end inside a row. Resume at that row.
				break
			}
		}
		if err != nil && err != io.EOF {
			return page, fmt.Errorf("read backtest signals record at byte %d: %w", offset, err)
		}
		var record biz.BacktestSignalRecord
		if err := json.Unmarshal(line, &record); err != nil || (record.Kind != "signal" && record.Kind != "fill") {
			return page, fmt.Errorf("malformed backtest signals record at byte %d", offset)
		}
		offset += int64(len(line))
		if (args.Symbol == "" || record.Symbol == args.Symbol) &&
			(args.Timeframe == "" || record.Timeframe == args.Timeframe) &&
			(args.StartMS == 0 || record.TimeMS >= args.StartMS) &&
			(args.EndMS == 0 || record.TimeMS < args.EndMS) {
			page.Items = append(page.Items, record)
		}
	}
	if offset < size {
		page.NextCursor = strconv.FormatInt(offset, 10)
	}
	return page, nil
}
