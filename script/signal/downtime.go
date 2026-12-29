package signal

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
)

// Stops of rules run inside the bot process: nothing protects a position while the bot is down. A RuleHost says so
// when it stops and, from a heartbeat it keeps in alive.json, reports what happened meanwhile when it comes back.

const (
	aliveFile           = "alive.json"
	aliveEveryMS        = 5000
	restartReportWaitMS = 300_000 // report without positions when they cannot be read for this long
	maxDowntimeBars     = 1000    // 1m bars scanned for stops crossed while down
)

type aliveState struct {
	MS      int64 `json:"ms"`
	Stopped bool  `json:"stopped,omitempty"` // a clean stop; false after a crash
}

func (h *RuleHost) readAlive() (a aliveState) {
	raw, err := os.ReadFile(filepath.Join(h.dir, aliveFile))
	if err == nil {
		err = json.Unmarshal(raw, &a)
	}
	if err != nil {
		return aliveState{}
	}
	return a
}

func (h *RuleHost) writeAlive(now int64, stopped bool) {
	raw, err := json.Marshal(aliveState{MS: now, Stopped: stopped})
	if err == nil {
		err = writeFileAtomic(filepath.Join(h.dir, aliveFile), raw)
	}
	if err != nil {
		log.Warn("script rules: write heartbeat fail", zap.String("account", h.account), zap.Error(err))
	}
}

// armedRules are the running rules that act on the account: they can trade and are neither rehearsals nor killed.
func (h *RuleHost) armedRules(at int64) []string {
	h.mu.Lock()
	killed := h.st.Killed
	h.mu.Unlock()
	ids := []string{} // [] rather than null in the events
	for _, e := range h.runner.list() {
		spec := e.spec.Load()
		if spec != nil && !killed && spec.Act.HasCap(script.CapTrade) && !spec.Act.DryRun && !expired(spec, at) {
			ids = append(ids, spec.ID)
		}
	}
	return ids
}

// openPositions reads every open order of the account.
func (h *RuleHost) openPositions(ctx context.Context) ([]script.Position, error) {
	return h.runner.positions(ctx, &Spec{Act: Activation{Account: h.account}})
}

// catchUp makes a protective rule (it can trade but has no carrier to open with) evaluate the bar that closed
// while the process was down, so that its exit condition is checked at once. Tick rules run at once anyway.
func (h *RuleHost) catchUp(spec Spec) bool {
	return h.restarted && spec.Act.HasCap(script.CapTrade) && spec.Act.Carrier == ""
}

// beat keeps the heartbeat and writes the pending restart report. The runner calls it after every trigger check.
func (h *RuleHost) beat(now int64) {
	h.resume(now)
	if h.reportDue.Load() {
		if h.reporting.CompareAndSwap(false, true) {
			h.runner.spawn(func() {
				defer h.reporting.Store(false)
				h.reportRestart(h.runner.ctx, now)
			})
		}
		return // the heartbeat of the previous run stays until it was reported
	}
	if now-h.lastBeat.Load() >= aliveEveryMS {
		h.lastBeat.Store(now)
		h.writeAlive(now, false)
	}
}

// reportRestart records how long the bot was away and, for each position with a stop, whether the price went
// beyond it meanwhile.
func (h *RuleHost) reportRestart(ctx context.Context, now int64) {
	if !h.reportDue.Load() {
		return
	}
	prev := h.prev
	positions, err := h.openPositions(ctx)
	if err != nil && now-h.openedMS < restartReportWaitMS {
		return
	}
	armed := h.armedRules(prev.MS)
	var stops []script.Position
	for _, p := range positions {
		if p.StopPrice > 0 {
			stops = append(stops, p)
		}
	}
	if len(h.runner.list()) > 0 && (len(armed) > 0 || len(stops) > 0) {
		h.recordRestart(ctx, prev, now, armed, positions, stops, err)
	}
	h.reportDue.Store(false)
}

func (h *RuleHost) recordRestart(ctx context.Context, prev aliveState, now int64, armed []string, positions, stops []script.Position, perr error) {
	down := time.Duration(max(0, now-prev.MS)) * time.Millisecond
	how := "stopped"
	if !prev.Stopped {
		how = "ended unexpectedly"
	}
	lines := []string{fmt.Sprintf("bot is back after %s (%s): stops and rules did not run meanwhile", down.Round(time.Second), how)}
	level, checked := "warn", []any{}
	for _, p := range stops {
		row := map[string]any{"order_id": orderKey(p.ID), "symbol": p.Symbol, "side": sideOf(p.Short), "stop": p.StopPrice}
		low, high, partial, err := h.priceRange(ctx, p.Symbol, prev.MS, now)
		switch {
		case err != nil:
			row["error"] = err.Error()
			lines = append(lines, fmt.Sprintf("%s #%d stop %v: price range while down is unknown", p.Symbol, p.ID, p.StopPrice))
		default:
			crossed := p.Short && high >= p.StopPrice || !p.Short && low <= p.StopPrice
			row["low"], row["high"], row["crossed"] = low, high, crossed
			if partial {
				row["partial"] = true
			}
			if crossed {
				level = "error"
				lines = append(lines, fmt.Sprintf("%s #%d stop %v WAS CROSSED while down (low %v, high %v): check the position", p.Symbol, p.ID, p.StopPrice, low, high))
			} else {
				lines = append(lines, fmt.Sprintf("%s #%d stop %v not reached (low %v, high %v)", p.Symbol, p.ID, p.StopPrice, low, high))
			}
		}
		checked = append(checked, row)
	}
	detail := map[string]any{"state": "restarted", "from_ms": prev.MS, "to_ms": now, "down_ms": now - prev.MS, "clean": prev.Stopped,
		"rules": armed, "positions": len(positions), "stops": checked}
	if perr != nil {
		detail["error"] = perr.Error()
		lines = append(lines, "positions could not be read: "+perr.Error())
	}
	h.announce(now, level, strings.Join(lines, "\n"), detail)
}

// priceRange is the low and high of symbol over [from, to] from 1m bars; partial when the window is longer than
// the bars read.
func (h *RuleHost) priceRange(ctx context.Context, symbol string, from, to int64) (low, high float64, partial bool, err error) {
	reader := cmp.Or(h.runner.opt.History, h.runner.opt.Reader)
	if reader == nil {
		return 0, 0, false, fmt.Errorf("no bar reader")
	}
	const minute = 60_000
	open := alignTf(to-h.runner.opt.DelayMS, minute) - minute
	n := int((open-alignTf(from, minute))/minute) + 1
	if n > maxDowntimeBars {
		n, partial = maxDowntimeBars, true
	}
	if n <= 0 {
		n = 1
	}
	rows, err := reader.ClosedBars(ctx, symbol, "1m", open, n)
	if err != nil {
		return 0, 0, partial, err
	}
	if last, ok := number(rows[len(rows)-1]["time"]); ok && int64(last) < open {
		partial = true // the exchange could not be asked: the stored bars end early
	}
	for _, row := range rows {
		l, lok := number(row["low"])
		hi, hok := number(row["high"])
		if ts, ok := number(row["time"]); ok && int64(ts)+minute <= from || !lok || !hok {
			continue
		}
		if low == 0 || l < low {
			low = l
		}
		high = max(high, hi)
	}
	// the price right now covers the part after the last closed bar
	if m := h.runner.opt.Market; m != nil {
		if t, terr := m.Ticker(ctx, script.MarketQuery{Symbol: symbol}); terr == nil && t.Last > 0 {
			if low == 0 || t.Last < low {
				low = t.Last
			}
			high = max(high, t.Last)
		}
	}
	if low <= 0 {
		return 0, 0, partial, fmt.Errorf("no price since the bot stopped")
	}
	return low, high, partial, nil
}

// announce journals a host state change and sends it over the bot's channels.
func (h *RuleHost) announce(now int64, level, text string, detail map[string]any) {
	if _, err := h.journal.Append(publicEvent(Event{TS: now, Kind: EventState, Account: h.account, Level: level, Message: text, Detail: detail})); err != nil {
		log.Error("script rules: append event fail", zap.String("account", h.account), zap.Error(err))
	}
	h.runner.deliver(Message{Account: h.account, Script: RuleSource, Level: level, Text: text, TimeMS: now})
}

// announceStop warns that the armed rules and open stops are about to go unwatched.
func (h *RuleHost) announceStop(now int64) {
	armed := h.armedRules(now)
	positions, err := h.openPositions(h.runner.ctx)
	stops := 0
	for _, p := range positions {
		if p.StopPrice > 0 {
			stops++
		}
	}
	if len(armed) == 0 && (stops == 0 || len(h.runner.list()) == 0) {
		return
	}
	text := fmt.Sprintf("bot is stopping: %d rule(s) and the stops of %d open position(s) are not monitored until it runs again (stops are software stops of the bot; the exchange holds none)", len(armed), stops)
	detail := map[string]any{"state": "stopping", "rules": armed, "positions": len(positions), "stops": stops}
	if err != nil {
		detail["error"] = err.Error()
	}
	h.announce(now, "warn", text, detail)
}
