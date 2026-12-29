package control

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

type RemoteAuditRecord struct {
	TimeMS              int64        `json:"time_ms"`
	Source              string       `json:"source"`
	Actor               string       `json:"actor"`
	Account             string       `json:"account"`
	Action              string       `json:"action"`
	Status              string       `json:"status"`
	ApprovalID          string       `json:"approval_id,omitempty"`
	OrderID             int64        `json:"order_id,omitempty"`
	All                 bool         `json:"all,omitempty"`
	Job                 *RemoteJobID `json:"job,omitempty"`
	Side                string       `json:"side,omitempty"`
	Cost                float64      `json:"cost,omitempty"`
	Params              []string     `json:"parameters,omitempty"`
	Enabled             *bool        `json:"enabled,omitempty"`
	PositionMode        string       `json:"position_mode,omitempty"`
	PositionModeBefore  string       `json:"position_mode_before,omitempty"`
	Script              string       `json:"script,omitempty"`
	ScriptHash          string       `json:"script_hash,omitempty"`
	ScriptSymbol        string       `json:"script_symbol,omitempty"`
	ScriptCommandID     string       `json:"script_command_id,omitempty"`
	UntilMS             int64        `json:"until_ms,omitempty"`
	ErrCode             int          `json:"error_code,omitempty"`
	Submitted           bool         `json:"submitted,omitempty"`
	CloseNum            int          `json:"close_num,omitempty"`
	FailNum             int          `json:"fail_num,omitempty"`
	NotificationSent    int          `json:"notification_sent,omitempty"`
	NotificationFailed  int          `json:"notification_failed,omitempty"`
	NotificationSkipped int          `json:"notification_skipped,omitempty"`
	// Advice describes a pushed market posture.
	Advice *RemoteAdviceAudit `json:"advice,omitempty"`
}

// RemoteAdviceAudit is what the audit says about a pushed market posture. DecisionID is empty when it was refused before
// it was recorded, Verdict is set only when it counts.
type RemoteAdviceAudit struct {
	DecisionID string               `json:"decision_id,omitempty"`
	Policy     string               `json:"policy"`
	Instrument string               `json:"instrument"`
	Verdict    *RemoteAdviceVerdict `json:"verdict,omitempty"`
	ReplacedID string               `json:"replaced_id,omitempty"` // decision of the same source that was in force until then
	Looser     bool                 `json:"looser"`                // allows a larger new position on some side than the replaced one
}

// RemoteAdviceVerdict is what a posture allows for new positions.
type RemoteAdviceVerdict struct {
	AllowLong  bool    `json:"allow_long"`
	AllowShort bool    `json:"allow_short"`
	Ratio      float64 `json:"ratio"`
}

type RemoteAuditFilter struct {
	Account string
	Source  string
	Actor   string
	Action  string
	Limit   int
	// FromMS and ToMS bound the record time to [FromMS, ToMS); 0 is no bound.
	FromMS, ToMS int64
	// Offset skips the newest matches, to page through a time range; at most RemoteAuditMaxOffset.
	Offset int
}

// RemoteAuditMaxOffset bounds how far back one query pages.
const RemoteAuditMaxOffset = 10_000

const (
	RemoteAuditQueueSize     = 1024
	remoteAuditBatchSize     = 64
	remoteAuditFlushInterval = 100 * time.Millisecond
	remoteAuditSyncInterval  = time.Second
)

// auditWriters holds the audit writers of one runtime by file path, so two services sharing a file share its queue.
type auditWriters struct {
	mu     sync.Mutex
	byPath map[string]*remoteAuditWriter
}

type remoteAuditWriter struct {
	Path    string
	Queue   chan RemoteAuditRecord
	flush   chan chan struct{}
	done    chan struct{}
	Started atomic.Bool
	// fileMu orders this writer's appends against the read snapshots taken through it.
	fileMu  sync.Mutex
	mu      sync.RWMutex
	stopped bool
	dropped atomic.Uint64
}

func NewRemoteAuditWriter(path string, capacity int) *remoteAuditWriter {
	return &remoteAuditWriter{
		Path: path, Queue: make(chan RemoteAuditRecord, capacity),
		flush: make(chan chan struct{}), done: make(chan struct{}),
	}
}

// getRemoteAuditWriter returns the runtime's writer of path, creating it on first use. It stops with the runtime's
// core state; without a trading state the writer is private to the caller; without a state the caller stops it.
func GetRemoteAuditWriter(trading *biz.TradingState, state *core.State, path string) *remoteAuditWriter {
	if path == "" {
		return nil
	}
	if trading == nil {
		writer := NewRemoteAuditWriter(path, RemoteAuditQueueSize)
		if state != nil {
			state.OnExit(writer.Stop)
		}
		return writer
	}
	reg := biz.SlotOf[auditWriters](trading).Ensure()
	reg.mu.Lock()
	writer := reg.byPath[path]
	if writer != nil {
		reg.mu.Unlock()
		return writer
	}
	writer = NewRemoteAuditWriter(path, RemoteAuditQueueSize)
	if reg.byPath == nil {
		reg.byPath = make(map[string]*remoteAuditWriter)
	}
	reg.byPath[path] = writer
	stop := func() {
		writer.Stop()
		reg.mu.Lock()
		if reg.byPath[path] == writer {
			delete(reg.byPath, path)
		}
		reg.mu.Unlock()
	}
	reg.mu.Unlock()
	if state != nil {
		state.OnExit(stop)
	}
	return writer
}

func (s *RemoteCommandService) remoteAuditWriter() *remoteAuditWriter {
	return s.Audit
}

func remoteAuditPathForConfig(dir string, cfg *config.Config) string {
	if dir == "" {
		return ""
	}
	var identity []string
	if cfg != nil {
		identity = []string{cfg.Name, cfg.Env}
		// every market of the runtime: label, data venue, trading venue and venue market type
		for _, label := range cfg.MarketLabels() {
			if market := cfg.Markets[label]; market != nil {
				identity = append(identity, label, market.DataVenue(), market.TradeVenue(), market.Type)
			}
		}
		if cfg.APIServer != nil {
			identity = append(identity, cfg.APIServer.BindIPAddr, fmt.Sprint(cfg.APIServer.Port))
		}
	}
	encoded, _ := json.Marshal(identity)
	hash := sha256.Sum256(encoded)
	return filepath.Join(dir, "logs", fmt.Sprintf("remote-audit-%x.jsonl", hash[:16]))
}

// Keep the perf probe signature. Persistence errors are reported by the writer.
func (s *RemoteCommandService) AppendRemoteAudit(cmd RemoteCommand, status string, res *RemoteCommandResult, err *errs.Error) error {
	writer := s.remoteAuditWriter()
	if writer == nil {
		return nil
	}
	item := RemoteAuditRecord{
		TimeMS: s.Now().UnixMilli(), Source: cmd.Source, Actor: cmd.Actor, Account: cmd.Account,
		Action: cmd.Action, Status: status, OrderID: cmd.OrderID, All: cmd.All, Advice: cmd.advice,
	}
	if cmd.Source == RemoteSourceMCP && cmd.Approval != nil {
		item.ApprovalID = cmd.Approval.Id
	}
	if cmd.Job != (RemoteJobID{}) {
		job := cmd.Job
		item.Job = &job
	}
	switch cmd.Action {
	case RemoteActionSetPositionMode:
		item.PositionMode = cmd.PositionMode
	case RemoteActionForceEnter:
		item.Side = cmd.Entry.Side
		if remoteFinite(cmd.Entry.Cost) {
			item.Cost = cmd.Entry.Cost
		}
	case RemoteActionScriptActivate, RemoteActionScriptDisable, RemoteActionScriptRollback,
		RemoteActionScriptEnter, RemoteActionScriptExit, RemoteActionScriptSetStop:
		if sc := cmd.Script; sc != nil {
			item.Script, item.ScriptHash, item.ScriptSymbol, item.ScriptCommandID = sc.ID, sc.Hash, sc.Symbol, sc.CommandID
			item.Side = sc.Side
			if remoteFinite(sc.Cost) {
				item.Cost = sc.Cost
			}
		}
	case RemoteActionSetJobParams:
		item.Params = slices.Sorted(maps.Keys(cmd.Params))
	case RemoteActionSetJobEnabled, RemoteActionSetEntryPause, RemoteActionTradingSwitch:
		enabled := cmd.Enable
		item.Enabled = &enabled
	}
	if res != nil {
		item.UntilMS = res.UntilMS
		item.PositionModeBefore = res.PositionModeBefore
		item.Submitted = res.Submitted
		item.CloseNum = res.CloseNum
		item.FailNum = res.FailNum
		for _, result := range res.Notifications {
			switch result.Status {
			case notify.NotificationTestSent:
				item.NotificationSent++
			case notify.NotificationTestFailed:
				item.NotificationFailed++
			case notify.NotificationTestSkipped:
				item.NotificationSkipped++
			}
		}
	}
	if err != nil {
		item.ErrCode = err.Code
	}
	writer.Enqueue(item)
	return nil
}

func (w *remoteAuditWriter) Enqueue(item RemoteAuditRecord) {
	if !w.mu.TryRLock() {
		return
	}
	defer w.mu.RUnlock()
	if w.stopped {
		return
	}
	if !w.Started.Load() && w.Started.CompareAndSwap(false, true) {
		goroutine.Detached("control.remoteAuditWriter.Enqueue", func() { w.RunWithBotClose() })
	}
	select {
	case w.Queue <- item:
	default:
		w.dropped.Add(1)
	}
}

func (w *remoteAuditWriter) Stop() {
	w.mu.Lock()
	if !w.stopped {
		w.stopped = true
		close(w.Queue)
		if !w.Started.Load() {
			close(w.done)
		}
	}
	w.mu.Unlock()
	<-w.done
}

func (w *remoteAuditWriter) WaitForAppend() {
	if !w.Started.Load() {
		return
	}
	ack := make(chan struct{})
	select {
	case w.flush <- ack:
		<-ack
	case <-w.done:
	}
}

func remoteAuditNeedsNewline(file *os.File) (bool, error) {
	info, err := file.Stat()
	if err != nil || info.Size() == 0 {
		return false, err
	}
	var last [1]byte
	_, err = file.ReadAt(last[:], info.Size()-1)
	return last[0] != '\n', err
}

func (w *remoteAuditWriter) RunWithBotClose() {
	defer close(w.done)
	flushTicker := time.NewTicker(remoteAuditFlushInterval)
	defer flushTicker.Stop()
	syncTicker := time.NewTicker(remoteAuditSyncInterval)
	defer syncTicker.Stop()

	var batch bytes.Buffer
	enc := json.NewEncoder(&batch)
	var file *os.File
	dir := filepath.Dir(w.Path)
	checkTail, syncDirectory := true, true
	var dirty bool
	var count int
	var reported uint64
	report := func(err error) {
		if err != nil {
			log.Error("persist remote command audit", zap.String("path", w.Path), zap.Error(err))
		}
	}
	reportDrops := func() {
		total := w.dropped.Load()
		if total != reported {
			log.Error("remote command audit queue full", zap.String("path", w.Path),
				zap.Uint64("dropped", total-reported), zap.Uint64("dropped_total", total))
			reported = total
		}
	}
	appendBatch := func() {
		if count == 0 {
			return
		}
		defer batch.Reset()
		count = 0
		if file == nil {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				report(err)
				return
			}
			var err error
			file, err = os.OpenFile(w.Path, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o600)
			if err != nil {
				report(err)
				return
			}
		}
		data := batch.Bytes()
		w.fileMu.Lock()
		if checkTail {
			needsNewline, err := remoteAuditNeedsNewline(file)
			if err != nil {
				w.fileMu.Unlock()
				report(err)
				return
			}
			if needsNewline {
				// Keep the existing tail and isolate it from the next record.
				data = append([]byte{'\n'}, data...)
			}
		}
		n, err := file.Write(data)
		checkTail = err != nil
		w.fileMu.Unlock()
		dirty = dirty || n > 0
		report(err)
	}
	syncFile := func() {
		if dirty {
			err := file.Sync()
			report(err)
			dirty = err != nil
			if err == nil && syncDirectory {
				syncDirectory = false
				// Persist the file entry and the logs directory entry where supported.
				for _, path := range []string{dir, filepath.Dir(dir)} {
					if parent, err := os.Open(path); err == nil {
						_ = parent.Sync()
						_ = parent.Close()
					}
				}
			}
		}
	}
	add := func(item RemoteAuditRecord) {
		if err := enc.Encode(item); err != nil {
			report(err)
			return
		}
		count++
		if count == remoteAuditBatchSize {
			appendBatch()
		}
	}
	for {
		select {
		case item, ok := <-w.Queue:
			if !ok {
				appendBatch()
				syncFile()
				if file != nil {
					report(file.Close())
				}
				reportDrops()
				return
			}
			add(item)
		case ack := <-w.flush:
			// Drain the queued prefix without waiting for later producers.
			for range len(w.Queue) {
				add(<-w.Queue)
			}
			appendBatch()
			close(ack)
		case <-flushTicker.C:
			appendBatch()
			reportDrops()
		case <-syncTicker.C:
			appendBatch()
			syncFile()
		}
	}
}

// RemoteAuditDropped returns this writer's cumulative queue overflow count.
func (s *RemoteCommandService) RemoteAuditDropped() uint64 {
	if writer := s.remoteAuditWriter(); writer != nil {
		return writer.dropped.Load()
	}
	return 0
}

const McpApprovalAuditTailBytes = 1 << 20

// MCPApprovalAudit reads definitive evidence from complete recent JSONL records.
// It reads the appended file as-is, without waiting for the audit queue.
func (s *RemoteCommandService) MCPApprovalAudit(account string, ids []string) (map[string]RemoteAuditRecord, error) {
	if account == "" {
		return nil, errors.New("audit account is required")
	}
	records := make(map[string]RemoteAuditRecord)
	wanted := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id != "" {
			wanted[id] = struct{}{}
		}
	}
	if len(wanted) == 0 {
		return records, nil
	}
	var path string
	if s.Audit != nil {
		path = s.Audit.Path
	}
	if path == "" {
		return records, nil
	}

	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return records, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	start := max(int64(0), info.Size()-McpApprovalAuditTailBytes)
	// Include the preceding byte to recognize a line starting at the boundary.
	offset := max(int64(0), start-1)
	tail, err := io.ReadAll(io.NewSectionReader(file, offset, info.Size()-offset))
	if err != nil {
		return nil, err
	}
	if start > 0 {
		_, rest, found := bytes.Cut(tail, []byte{'\n'})
		if !found {
			return records, nil
		}
		tail = rest
	}
	for len(tail) > 0 {
		line, rest, complete := bytes.Cut(tail, []byte{'\n'})
		if !complete {
			break
		}
		tail = rest
		var item RemoteAuditRecord
		if json.Unmarshal(line, &item) != nil || item.Source != RemoteSourceMCP || item.Account != account {
			continue
		}
		if _, ok := wanted[item.ApprovalID]; !ok {
			continue
		}
		switch item.Status {
		case "ok":
			records[item.ApprovalID] = item
		case "rejected", "rate_limited":
			if records[item.ApprovalID].Status != "ok" {
				records[item.ApprovalID] = item
			}
		}
	}
	return records, nil
}

// RemoteAudit returns the latest matching account-scoped records after Offset, newest first.
func (s *RemoteCommandService) RemoteAudit(filter RemoteAuditFilter) ([]RemoteAuditRecord, error) {
	if filter.Account == "" {
		return nil, errors.New("audit account is required")
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, 201) // a page of 200 and the row that tells whether more follow
	offset := min(max(filter.Offset, 0), RemoteAuditMaxOffset)
	keep := offset + limit
	records := make([]RemoteAuditRecord, 0, limit)
	writer := s.remoteAuditWriter()
	if writer == nil {
		return records, nil
	}
	writer.WaitForAppend()
	writer.fileMu.Lock()
	f, err := os.Open(writer.Path)
	var info os.FileInfo
	if err == nil {
		info, err = f.Stat()
	}
	writer.fileMu.Unlock()
	if f != nil {
		defer f.Close()
	}
	if errors.Is(err, os.ErrNotExist) {
		return records, nil
	}
	if err != nil {
		return nil, err
	}
	scanner := bufio.NewScanner(io.LimitReader(f, info.Size()))
	scanner.Buffer(make([]byte, 4096), 1<<20)
	next := 0
	for scanner.Scan() {
		var item RemoteAuditRecord
		if json.Unmarshal(scanner.Bytes(), &item) != nil || item.Account != filter.Account ||
			filter.Source != "" && item.Source != filter.Source ||
			filter.Action != "" && item.Action != filter.Action ||
			filter.Actor != "" && !strings.EqualFold(item.Actor, filter.Actor) ||
			filter.FromMS > 0 && item.TimeMS < filter.FromMS || filter.ToMS > 0 && item.TimeMS >= filter.ToMS {
			continue
		}
		if len(records) < keep {
			records = append(records, item)
		} else {
			records[next] = item
			next = (next + 1) % keep
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	result := make([]RemoteAuditRecord, 0, len(records))
	for i := len(records) - 1 - offset; i >= 0; i-- {
		result = append(result, records[(next+i)%len(records)])
	}
	return result, nil
}
