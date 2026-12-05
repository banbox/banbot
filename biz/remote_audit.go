package biz

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"
)

type RemoteAuditRecord struct {
	TimeMS    int64        `json:"time_ms"`
	Source    string       `json:"source"`
	Actor     string       `json:"actor"`
	Account   string       `json:"account"`
	Action    string       `json:"action"`
	Status    string       `json:"status"`
	OrderID   int64        `json:"order_id,omitempty"`
	All       bool         `json:"all,omitempty"`
	Job       *RemoteJobID `json:"job,omitempty"`
	Side      string       `json:"side,omitempty"`
	Cost      float64      `json:"cost,omitempty"`
	Params    []string     `json:"parameters,omitempty"`
	Enabled   *bool        `json:"enabled,omitempty"`
	UntilMS   int64        `json:"until_ms,omitempty"`
	ErrCode   int          `json:"error_code,omitempty"`
	Submitted bool         `json:"submitted,omitempty"`
	CloseNum  int          `json:"close_num,omitempty"`
	FailNum   int          `json:"fail_num,omitempty"`
}

type RemoteAuditFilter struct {
	Account string
	Source  string
	Actor   string
	Action  string
	Limit   int
}

var remoteAuditMu sync.Mutex

func (s *RemoteCommandService) remoteAuditPath() string {
	if s.deps != nil {
		return s.auditPath
	}
	dir := config.DataDir
	if dir == "" {
		dir = config.ResolveDataDir("")
	}
	return remoteAuditPathForConfig(dir, &config.Data)
}

func remoteAuditPathForConfig(dir string, cfg *config.Config) string {
	if dir == "" {
		return ""
	}
	var identity []string
	if cfg != nil {
		identity = []string{cfg.Name, cfg.Env, cfg.MarketType}
		if cfg.Exchange != nil {
			identity = append(identity, cfg.Exchange.Name)
		}
		if cfg.APIServer != nil {
			identity = append(identity, cfg.APIServer.BindIPAddr, fmt.Sprint(cfg.APIServer.Port))
		}
	}
	encoded, _ := json.Marshal(identity)
	hash := sha256.Sum256(encoded)
	return filepath.Join(dir, "logs", fmt.Sprintf("remote-audit-%x.jsonl", hash[:16]))
}

func (s *RemoteCommandService) appendRemoteAudit(cmd RemoteCommand, status string, res *RemoteCommandResult, err *errs.Error) error {
	path := s.remoteAuditPath()
	if path == "" {
		return nil
	}
	item := RemoteAuditRecord{
		TimeMS: s.now().UnixMilli(), Source: cmd.Source, Actor: cmd.Actor, Account: cmd.Account,
		Action: cmd.Action, Status: status, OrderID: cmd.OrderID, All: cmd.All,
	}
	if cmd.Job != (RemoteJobID{}) {
		job := cmd.Job
		item.Job = &job
	}
	switch cmd.Action {
	case RemoteActionForceEnter:
		item.Side = cmd.Entry.Side
		if remoteFinite(cmd.Entry.Cost) {
			item.Cost = cmd.Entry.Cost
		}
	case RemoteActionSetJobParams:
		item.Params = slices.Sorted(maps.Keys(cmd.Params))
	case RemoteActionSetJobEnabled, RemoteActionSetEntryPause, RemoteActionTradingSwitch:
		enabled := cmd.Enable
		item.Enabled = &enabled
	}
	if res != nil {
		item.UntilMS = res.UntilMS
		item.Submitted = res.Submitted
		item.CloseNum = res.CloseNum
		item.FailNum = res.FailNum
	}
	if err != nil {
		item.ErrCode = err.Code
	}
	encoded, marshalErr := json.Marshal(item)
	if marshalErr != nil {
		return marshalErr
	}
	remoteAuditMu.Lock()
	defer remoteAuditMu.Unlock()
	f, openErr := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if errors.Is(openErr, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return err
		}
		f, openErr = os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	}
	if openErr != nil {
		return openErr
	}
	_, writeErr := f.Write(append(encoded, '\n'))
	return errors.Join(writeErr, f.Sync(), f.Close())
}

// RemoteAudit returns the latest account-scoped records, newest first.
func (s *RemoteCommandService) RemoteAudit(filter RemoteAuditFilter) ([]RemoteAuditRecord, error) {
	if filter.Account == "" {
		return nil, errors.New("audit account is required")
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, 200)
	records := make([]RemoteAuditRecord, 0, limit)
	path := s.remoteAuditPath()
	if path == "" {
		return records, nil
	}
	remoteAuditMu.Lock()
	f, err := os.Open(path)
	remoteAuditMu.Unlock()
	if errors.Is(err, os.ErrNotExist) {
		return records, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	next := 0
	for scanner.Scan() {
		var item RemoteAuditRecord
		if json.Unmarshal(scanner.Bytes(), &item) != nil || item.Account != filter.Account ||
			filter.Source != "" && item.Source != filter.Source ||
			filter.Action != "" && item.Action != filter.Action ||
			filter.Actor != "" && !strings.EqualFold(item.Actor, filter.Actor) {
			continue
		}
		if len(records) < limit {
			records = append(records, item)
		} else {
			records[next] = item
			next = (next + 1) % limit
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	result := make([]RemoteAuditRecord, 0, len(records))
	for i := len(records) - 1; i >= 0; i-- {
		result = append(result, records[(next+i)%len(records)])
	}
	return result, nil
}
