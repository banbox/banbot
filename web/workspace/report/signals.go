package report

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/orm/ormu"
)

const (
	signalsScanBytes = 1 << 20
	signalsLineBytes = 64 << 10
	// SignalPageMax is the largest page of signal records.
	SignalPageMax = 500
	// SignalPageDefault is the page size used when the query names none.
	SignalPageDefault = 100
)

// SignalQuery filters and pages the recorded signals and fills of a backtest. Offset is a byte
// offset into the signals file taken from a previous page's Next (zero starts at the first record).
type SignalQuery struct {
	Symbol, Timeframe string
	StartMS, EndMS    int64
	Offset            int64
	Limit             int
}

// SignalPage is one page of signal records; Next is the offset of the following page, zero after
// the last record.
type SignalPage struct {
	Available bool
	Version   int
	Items     []orders.BacktestSignalRecord
	Next      int64
}

func invalidSignalCursor() error {
	return &ArgError{"cursor", "expected a cursor from this report"}
}

// Signals reads one page of the signals file a backtest recorded.
func (l Layout) Signals(ctx context.Context, task *ormu.Task, q SignalQuery) (SignalPage, error) {
	page := SignalPage{Items: []orders.BacktestSignalRecord{}}
	if q.StartMS < 0 || (q.EndMS > 0 && q.StartMS > q.EndMS) {
		return page, &ArgError{"start_ms", "expected a nonnegative timestamp no later than end_ms"}
	}
	if q.EndMS < 0 {
		return page, &ArgError{"end_ms", "expected a nonnegative timestamp"}
	}
	if q.Limit < 0 {
		return page, &ArgError{"limit", "expected a nonnegative limit"}
	}
	dirs, err := l.ReportDirs(task)
	if err != nil {
		return page, err
	}
	root, rootDir, err := l.OpenBacktestRoot()
	if err != nil || root == nil {
		return page, err
	}
	defer root.Close()
	for _, dir := range dirs {
		path, err := filepath.Rel(rootDir, filepath.Join(dir, orders.BacktestSignalsFile))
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
		return readSignalPage(ctx, file, q)
	}
	return page, nil
}

func readSignalPage(ctx context.Context, file *os.File, q SignalQuery) (SignalPage, error) {
	var page SignalPage
	info, err := file.Stat()
	if err != nil {
		return page, err
	}
	size := info.Size()
	headerReader := bufio.NewReaderSize(io.NewSectionReader(file, 0, size), signalsLineBytes)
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
	if version.Version != orders.BacktestSignalsVersion {
		return page, fmt.Errorf("unsupported backtest signals version %d", version.Version)
	}
	offset := int64(len(header))
	if cursor := q.Offset; cursor != 0 {
		if cursor < offset || cursor > size {
			return page, invalidSignalCursor()
		}
		var previous [1]byte
		if _, err := file.ReadAt(previous[:], cursor-1); err != nil {
			return page, err
		}
		if previous[0] != '\n' {
			return page, invalidSignalCursor()
		}
		offset = cursor
	}

	page.Available = true
	page.Version = version.Version
	page.Items = []orders.BacktestSignalRecord{}
	scanEnd := offset + min(size-offset, signalsScanBytes)
	reader := bufio.NewReaderSize(io.NewSectionReader(file, offset, scanEnd-offset), signalsLineBytes)
	limit := q.Limit
	if limit <= 0 {
		limit = SignalPageDefault
	}
	limit = min(limit, SignalPageMax)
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
		var record orders.BacktestSignalRecord
		if err := json.Unmarshal(line, &record); err != nil || (record.Kind != "signal" && record.Kind != "fill") {
			return page, fmt.Errorf("malformed backtest signals record at byte %d", offset)
		}
		offset += int64(len(line))
		if (q.Symbol == "" || record.Symbol == q.Symbol) &&
			(q.Timeframe == "" || record.Timeframe == q.Timeframe) &&
			(q.StartMS == 0 || record.TimeMS >= q.StartMS) &&
			(q.EndMS == 0 || record.TimeMS < q.EndMS) {
			page.Items = append(page.Items, record)
		}
	}
	if offset < size {
		page.Next = offset
	}
	return page, nil
}
