package opt

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

const (
	backtestLifecycleEnv  = "BANBOT_BT_ORDER_LIFECYCLE"
	BacktestLifecycleFile = "order-lifecycle.jsonl"
)

type BacktestLifecycleEvent struct {
	OrderID int64  `json:"order_id,string"`
	Kind    string `json:"kind"`
	TimeMS  *int64 `json:"time_ms"`
}

type backtestLifecycle struct {
	mu      sync.Mutex
	file    *os.File
	buffer  *bufio.Writer
	err     error
	restore func()
}

func (b *BackTest) startOrderLifecycle() *backtestLifecycle {
	if b.isOpt || b.dataPrep || b.OutDir == "" {
		return nil
	}
	if os.Getenv(backtestLifecycleEnv) != "1" {
		return nil
	}
	sidecar, err := newBacktestLifecycle(b.OutDir)
	if err != nil {
		b.Logger().Warn("open order lifecycle sidecar", zap.Error(err))
		return nil
	}
	sidecar.restore, err = biz.ObserveLocalBacktestOrders(b.RuntimeDependencies(), sidecar.observe)
	if err != nil {
		_ = sidecar.finish(false)
		b.Logger().Warn("attach order lifecycle observer", zap.Error(err))
		return nil
	}
	return sidecar
}

func newBacktestLifecycle(dir string) (*backtestLifecycle, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(dir, "."+BacktestLifecycleFile+"-*")
	if err != nil {
		return nil, err
	}
	buffer := bufio.NewWriterSize(file, 64*1024)
	return &backtestLifecycle{file: file, buffer: buffer}, nil
}

func (s *backtestLifecycle) observe(_ string, order *ormo.InOutOrder, change int) {
	if order == nil || order.IOrder == nil || order.ID <= 0 {
		return
	}
	var kind string
	var ms int64
	switch change {
	case strat.OdChgEnter:
		kind = "entry_created"
		ms = strat.OrderEventTime(order, change)
	case strat.OdChgEnterFill:
		if order.Enter == nil || order.Enter.Filled <= 0 {
			return
		}
		kind = "entry_filled"
		ms = strat.OrderEventTime(order, change)
	case strat.OdChgExit:
		kind = "exit_created"
		ms = strat.OrderEventTime(order, change)
	case strat.OdChgExitFill:
		if order.Exit == nil || order.Status < ormo.InOutStatusFullExit {
			return
		}
		kind = "closed_unfilled"
		if order.Exit.Filled > 0 {
			kind = "exit_filled"
		}
		// Local protection/expiry exits can reuse a leg whose UpdateAt
		// still describes its creation. ExitAt is the engine's close time.
		ms = order.ExitAt
	default:
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buffer != nil && s.err == nil {
		// Kind is a constant selected above. Both other fields contain only digits.
		var scratch [128]byte
		line := append(scratch[:0], `{"order_id":"`...)
		line = strconv.AppendInt(line, order.ID, 10)
		line = append(line, `","kind":"`...)
		line = append(line, kind...)
		line = append(line, `","time_ms":`...)
		if ms > 0 {
			line = strconv.AppendInt(line, ms, 10)
		} else {
			line = append(line, "null"...)
		}
		line = append(line, '}', '\n')
		_, s.err = s.buffer.Write(line)
	}
}

// finish publishes only a complete sidecar. The runtime owns the strategy
// subscription and can discard it after this releases the writer.
func (s *backtestLifecycle) finish(publish bool) error {
	if s.restore != nil {
		s.restore()
		s.restore = nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	name := s.file.Name()
	defer os.Remove(name)
	if publish && s.err == nil {
		s.err = s.buffer.Flush()
	}
	closeErr := s.file.Close()
	s.file, s.buffer = nil, nil
	if !publish {
		return nil
	}
	if s.err != nil {
		return s.err
	}
	if closeErr != nil {
		return closeErr
	}
	// The sidecar must be newer than the core report even when it is empty
	// or its final buffer was already flushed during the run.
	now := time.Now()
	if err := os.Chtimes(name, now, now); err != nil {
		return err
	}
	return os.Rename(name, filepath.Join(filepath.Dir(name), BacktestLifecycleFile))
}
