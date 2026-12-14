package fstatarb

import (
	"math"
	"slices"

	"github.com/banbox/banbot/pkg/stats"

	runner "github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/factor/stat"
)

// pairStats is the per-pair bookkeeping behind Result.Pairs. It is written from the pairs builder but never read
// by its trading logic, so it cannot change weights. PnL values are in currency until report() scales them.
type pairStats struct {
	pnl, turnover  float64
	trades, wins   int
	inMarket, bars int
	paused         int
	episodeCount   int
	episodes       []runner.PairEpisode
	open           *runner.PairEpisode
	episodeCap     int
	lastBeta       float64
	prevLY, prevLX float64
	prevOK         bool
	wY, wX         float64 // weights targeted at the previous decision (held until this one)
}

// accrue books the return of the held weights between the previous decision and this one (log prices ly, lx),
// scaled by the NAV of the previous decision, then remembers the prices.
func (s *pairStats) accrue(ly, lx, navPrev float64) {
	if s.prevOK && (s.wY != 0 || s.wX != 0) && navPrev > 0 {
		pnl := (s.wY*math.Expm1(ly-s.prevLY) + s.wX*math.Expm1(lx-s.prevLX)) * navPrev
		if stats.IsFinite(pnl) {
			s.pnl += pnl
			if s.open != nil {
				s.open.PnL += pnl
			}
		}
	}
	s.prevLY, s.prevLX, s.prevOK = ly, lx, true
}

// observeStep records the band transition of one decision: prev -> pos at z-score z.
func (s *pairStats) observeStep(prev, pos int, z, beta float64, at int64, band stat.BandConfig) {
	var reason string
	if prev != 0 && pos != prev {
		reason = band.CloseReason(prev, z)
	}
	s.observeStepWithReason(prev, pos, z, beta, at, reason)
}

// observeStepWithReason records a position transition with an explicit close reason when prev != 0 && pos != prev.
func (s *pairStats) observeStepWithReason(prev, pos int, z, beta float64, at int64, closeReason string) {
	if prev != 0 && pos != prev {
		if closeReason == "" {
			closeReason = "exit"
		}
		s.closeEpisode(at, z, closeReason)
	}
	if pos != 0 && s.open == nil {
		s.open = &runner.PairEpisode{StartMS: at, Dir: pos, EntryZ: z, Beta: beta}
	}
	if pos != 0 {
		s.lastBeta = beta
		s.inMarket++
		s.open.Bars++
	}
}

func (s *pairStats) closeEpisode(at int64, z float64, reason string) {
	ep := s.open
	if ep == nil {
		return
	}
	s.open = nil
	ep.EndMS, ep.ExitZ, ep.Reason = at, z, reason
	s.trades++
	if ep.PnL > 0 {
		s.wins++
	}
	s.episodeCount++
	if len(s.episodes) < s.episodeCap {
		s.episodes = append(s.episodes, *ep)
	}
}

// setWeights records the pair's own target weights of this decision and their turnover.
func (s *pairStats) setWeights(wy, wx float64) {
	s.setWeightsFrom(wy, wx, s.wY, s.wX)
}

// setWeightsFrom records turnover relative to pre-trade drifted weights (refWY, refWX)
// so buffered non-rebalance rounds accrue zero active turnover while keeping PnL exact.
func (s *pairStats) setWeightsFrom(wy, wx, refWY, refWX float64) {
	s.turnover += math.Abs(wy-refWY) + math.Abs(wx-refWX)
	s.wY, s.wX = wy, wx
}

// pairsTracker belongs to one builder instance (one run).
type pairsTracker struct {
	states  []*pairState
	names   []Pair
	lastNAV float64 // budget NAV of the latest decision
	lastMS  int64
}

// resetStats clears all result bookkeeping (not the trading state of the builder).
func (t *pairsTracker) resetStats() {
	for _, st := range t.states {
		st.stats = pairStats{episodeCap: pairEpisodeCap(len(t.states))}
	}
	t.lastNAV, t.lastMS = 0, 0
}

// report snapshots the per-pair results; an open position is reported as an episode ending at the last
// decision with reason "end". PnL values become fractions of initialNAV. It does not mutate the tracker.
func (t *pairsTracker) report(initialNAV float64) []runner.PairResult {
	out := make([]runner.PairResult, len(t.states))
	for i, st := range t.states {
		out[i] = buildPairResult(t.names[i], &st.stats, st.unavailable, st.stats.episodeCap, t.lastMS, initialNAV)
	}
	return out
}

func buildPairResult(name Pair, s *pairStats, unavailable string, epCap int, lastMS int64, initialNAV float64) runner.PairResult {
	scale := func(v float64) float64 {
		if initialNAV > 0 {
			return finite0(v / initialNAV)
		}
		return 0
	}
	r := runner.PairResult{Y: name.Y, X: name.X, EpisodeCount: s.episodeCount, Trades: s.trades, Wins: s.wins,
		InMarketBars: s.inMarket, Bars: s.bars, PausedBars: s.paused, LastBeta: finite0(s.lastBeta), Turnover: finite0(s.turnover), PnL: scale(s.pnl)}
	for _, ep := range s.episodes {
		if len(r.Episodes) >= epCap {
			break
		}
		ep.PnL, ep.EntryZ, ep.ExitZ, ep.Beta = scale(ep.PnL), finite0(ep.EntryZ), finite0(ep.ExitZ), finite0(ep.Beta)
		r.Episodes = append(r.Episodes, ep)
	}
	if ep := s.open; ep != nil {
		r.Trades++
		r.EpisodeCount++
		if ep.PnL > 0 {
			r.Wins++
		}
		if len(r.Episodes) < epCap {
			o := *ep
			o.EndMS, o.Reason = lastMS, "end"
			o.PnL, o.EntryZ, o.Beta = scale(o.PnL), finite0(o.EntryZ), finite0(o.Beta)
			r.Episodes = append(r.Episodes, o)
		}
	}
	if r.Trades > 0 {
		r.WinRate = float64(r.Wins) / float64(r.Trades)
		r.AvgHoldBars = float64(r.InMarketBars) / float64(r.Trades)
	}
	if unavailable != "" {
		r.Unavailable, r.UnavailableLeg = "leg_unavailable", unavailable
	}
	return r
}

func (t *pairsTracker) dashboardPairs() []runner.DashboardPair {
	rows := make([]runner.DashboardPair, len(t.states))
	for i, state := range t.states {
		rows[i] = dashboardPair("static", t.names[i], state.pos, false, state.unavailable)
	}
	return rows
}

func dashboardPair(kind string, pair Pair, position int, exitOnly bool, unavailableLeg string) runner.DashboardPair {
	row := runner.DashboardPair{
		Kind: kind, ID: pair.Y + " / " + pair.X, Symbols: []string{pair.Y, pair.X},
		Position: position, ExitOnly: exitOnly,
	}
	if unavailableLeg != "" {
		row.Unavailable = "leg_unavailable"
		row.UnavailableLeg = unavailableLeg
	}
	return row
}

func (t *basketsTracker) dashboardPairs() []runner.DashboardPair {
	rows := make([]runner.DashboardPair, len(t.states))
	for i, state := range t.states {
		row := runner.DashboardPair{
			Kind: "basket", ID: state.def.Name, Symbols: slices.Clone(state.def.Symbols),
			Position: state.pos,
		}
		if state.unavailable != "" {
			row.Unavailable = "leg_unavailable"
			row.UnavailableLeg = state.unavailable
		}
		rows[i] = row
	}
	return rows
}

// Episode lists in Result.Pairs are bounded by a total budget shared by all pairs (each pair keeps at least
// minPairEpisodes); further episodes are only counted in EpisodeCount.
const (
	totalPairEpisodes = 400
	minPairEpisodes   = 10
)

func pairEpisodeCap(pairs int) int { return max(minPairEpisodes, totalPairEpisodes/max(pairs, 1)) }

// finite0 maps NaN/Inf to 0 for reported statistics.
func finite0(v float64) float64 {
	if !stats.IsFinite(v) {
		return 0
	}
	return v
}
