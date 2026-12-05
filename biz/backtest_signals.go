package biz

import (
	"bufio"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/mailru/easyjson/jwriter"
)

const BacktestSignalsFile = "signals.jsonl"
const BacktestSignalsVersion = 1

type BacktestSignalRecord struct {
	Kind      string   `json:"kind"`
	Symbol    string   `json:"symbol"`
	Timeframe string   `json:"timeframe"`
	Strategy  string   `json:"strategy"`
	Account   string   `json:"account"`
	Direction string   `json:"direction"`
	Action    string   `json:"action"`
	Reason    string   `json:"reason"`
	Status    string   `json:"status,omitempty"`
	Rejection string   `json:"rejection,omitempty"`
	TimeMS    int64    `json:"time_ms"`
	BarMS     int64    `json:"bar_ms,omitempty"`
	OrderIDs  []string `json:"order_ids,omitempty"`
	Price     float64  `json:"price,omitempty"`
	Amount    float64  `json:"amount,omitempty"`
}

// BacktestSignalLog is owned by a single serial backtest run.
type BacktestSignalLog struct {
	file   *os.File
	buffer *bufio.Writer
	err    error
	// The capacity stays off the JSON writer's power-of-two chunk pool when
	// a larger record spills past the scratch buffer.
	row [1023]byte
}

func OpenBacktestSignalLog(dir string) (*BacktestSignalLog, error) {
	file, err := os.CreateTemp(dir, ".signals-*.tmp")
	if err != nil {
		return nil, err
	}
	buffer := bufio.NewWriterSize(file, 256<<10)
	log := &BacktestSignalLog{file: file, buffer: buffer}
	header := `{"version":` + strconv.Itoa(BacktestSignalsVersion) + "}\n"
	if _, err := buffer.WriteString(header); err != nil {
		_ = log.Close(false)
		return nil, err
	}
	return log, nil
}

func (s *BacktestSignalLog) write(record BacktestSignalRecord, orderID int64) {
	if s.err != nil {
		return
	}
	if math.IsNaN(record.Price) || math.IsInf(record.Price, 0) || math.IsNaN(record.Amount) || math.IsInf(record.Amount, 0) {
		s.err = errors.New("non-finite backtest fill value")
		return
	}
	w := jwriter.Writer{NoEscapeHTML: true}
	w.Buffer.Buf = s.row[:0]
	w.RawString(`{"kind":`)
	w.String(record.Kind)
	w.RawString(`,"symbol":`)
	w.String(record.Symbol)
	w.RawString(`,"timeframe":`)
	w.String(record.Timeframe)
	w.RawString(`,"strategy":`)
	w.String(record.Strategy)
	w.RawString(`,"account":`)
	w.String(record.Account)
	w.RawString(`,"direction":`)
	w.String(record.Direction)
	w.RawString(`,"action":`)
	w.String(record.Action)
	w.RawString(`,"reason":`)
	w.String(record.Reason)
	w.RawString(`,"time_ms":`)
	w.Int64(record.TimeMS)
	if record.Kind == "signal" {
		w.RawString(`,"status":`)
		w.String(record.Status)
		if record.Rejection != "" {
			w.RawString(`,"rejection":`)
			w.String(record.Rejection)
		}
		if record.BarMS != 0 {
			w.RawString(`,"bar_ms":`)
			w.Int64(record.BarMS)
		}
	} else {
		w.RawString(`,"price":`)
		w.Float64(record.Price)
		w.RawString(`,"amount":`)
		w.Float64(record.Amount)
	}
	if orderID > 0 {
		w.RawString(`,"order_ids":[`)
		w.Int64Str(orderID)
		w.RawByte(']')
	} else if len(record.OrderIDs) > 0 {
		w.RawString(`,"order_ids":[`)
		for i, id := range record.OrderIDs {
			if i > 0 {
				w.RawByte(',')
			}
			w.String(id)
		}
		w.RawByte(']')
	}
	w.RawString("}\n")
	if w.Size() == len(w.Buffer.Buf) {
		_, s.err = s.buffer.Write(w.Buffer.Buf)
	} else {
		_, s.err = w.DumpTo(s.buffer)
	}
}

// Close exposes the file atomically once the completed report is available.
func (s *BacktestSignalLog) Close(publish bool) error {
	if s == nil || s.file == nil {
		return nil
	}
	file := s.file
	s.file = nil
	defer os.Remove(file.Name())
	err := s.err
	if publish && err == nil {
		err = s.buffer.Flush()
	}
	err = errors.Join(err, file.Close())
	if publish && err == nil {
		err = os.Rename(file.Name(), filepath.Join(filepath.Dir(file.Name()), BacktestSignalsFile))
	}
	return err
}

// SetBacktestSignalLog binds collection before replay and detaches it after
// the run. Historical order processing is serial within a backtest runtime.
func (o *LocalOrderMgr) SetBacktestSignalLog(log *BacktestSignalLog) {
	if o.isBacktest() {
		o.signalLog = log
	}
}

func signalAt(job *strat.StratJob, timeMS int64) BacktestSignalRecord {
	record := BacktestSignalRecord{
		Kind: "signal", Account: job.Account, Symbol: job.Symbol.Symbol,
		Timeframe: job.TimeFrame, Strategy: job.Strat.Name, TimeMS: timeMS,
	}
	if job.Env != nil {
		record.BarMS = job.Env.TimeStart
	}
	return record
}

// ObserveRequest captures requests resolved inside the strategy API.
func (s *BacktestSignalLog) ObserveRequest(job *strat.StratJob, timeMS int64, entry *strat.EnterReq, exit *strat.ExitReq, orders []*ormo.InOutOrder, rejection string) {
	if s.err != nil {
		return
	}
	record := signalAt(job, timeMS)
	if entry != nil {
		s.entry(record, entry, nil, rejection)
	} else if exit != nil {
		s.exit(record, exit, orders, rejection)
	}
}

func signalDirection(short bool) string {
	if short {
		return "short"
	}
	return "long"
}

func signalExitDirection(direction int) string {
	if direction == core.OdDirtBoth {
		return "both"
	}
	return signalDirection(direction == core.OdDirtShort)
}

func (s *BacktestSignalLog) entry(record BacktestSignalRecord, req *strat.EnterReq, od *ormo.InOutOrder, rejection string) {
	record.Direction, record.Reason = signalDirection(req.Short), req.Tag
	record.Action = "entry"
	record.setOutcome(rejection)
	var orderID int64
	if od != nil {
		orderID = od.ID
	}
	s.write(record, orderID)
}

func (s *BacktestSignalLog) exit(record BacktestSignalRecord, req *strat.ExitReq, orders []*ormo.InOutOrder, rejection string) {
	record.Direction, record.Reason = signalExitDirection(req.Dirt), req.Tag
	record.Action = "exit"
	var orderID int64
	for _, od := range orders {
		if od != nil && od.ID > 0 {
			if len(orders) == 1 {
				orderID = od.ID
			} else {
				record.OrderIDs = append(record.OrderIDs, strconv.FormatInt(od.ID, 10))
			}
		}
	}
	if rejection == "" && len(orders) == 0 {
		rejection = "no_eligible_order"
	}
	record.setOutcome(rejection)
	s.write(record, orderID)
}

func (r *BacktestSignalRecord) setOutcome(rejection string) {
	r.Status = "accepted"
	if rejection != "" {
		r.Status = "rejected"
		r.Rejection = rejection
	}
}

func (s *BacktestSignalLog) fill(account string, od *ormo.InOutOrder, event int) {
	if event != strat.OdChgEnterFill && event != strat.OdChgExitFill {
		return
	}
	leg, action, tag := od.Enter, "entry", od.EnterTag
	if event == strat.OdChgExitFill {
		leg, action, tag = od.Exit, "exit", od.ExitTag
	}
	if leg == nil || leg.Filled <= 0 {
		return
	}
	s.write(BacktestSignalRecord{
		Kind: "fill", Account: account, Symbol: od.Symbol, Timeframe: od.Timeframe,
		Strategy: od.Strategy, Direction: signalDirection(od.Short), Action: action,
		Reason: tag, TimeMS: leg.UpdateAt,
		Price: leg.Average, Amount: leg.Filled,
	}, od.ID)
}
