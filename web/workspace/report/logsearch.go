package report

import (
	"fmt"
	"os"
	"strings"

	"github.com/banbox/banbot/utils"
)

// SearchLog returns the lines of one byte window of a log file that contain query. The window is limit
// bytes ending at before (the end of the file when zero); next is the offset to continue from for older
// lines, zero at the start of the file.
func SearchLog(file *os.File, query string, before, limit int64) (lines []string, next int64, err error) {
	if before < 0 {
		return nil, 0, fmt.Errorf("log cursor must be nonnegative")
	}
	if before == 0 {
		before = -1
	}
	contents, next, err := utils.ReadFileObjRange(file, -limit, before)
	if err != nil {
		return nil, 0, fmt.Errorf("read backtest log: %w", err)
	}
	lines = make([]string, 0)
	for _, line := range strings.Split(strings.TrimRight(string(contents), "\n"), "\n") {
		if line != "" && strings.Contains(line, query) {
			lines = append(lines, line)
		}
	}
	return lines, next, nil
}
