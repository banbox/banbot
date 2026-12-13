package fpanel

import (
	"cmp"
	"errors"
	"math"
	"slices"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/orm/refdata"
)

// Cross-sectional operators over panels follow the DAG operators: the statistics of a date are taken over the
// cells with a finite value, rank is the 0-based ascending average rank, pct-rank its [0, 1] normalization
// (0.5 for a single value) and z-score uses the population deviation (0 when it is zero).
//
// Stale cells are the latest information known at the grid time, so by default they take part like any other
// value and stay flagged in the result. DropStale leaves them out of the statistics and yields NaN for them.

// CSOptions tunes a panel cross-section.
type CSOptions struct {
	// DropStale excludes stale cells: they do not enter the statistics and their result is NaN.
	DropStale bool
}

// PanelGroups assigns every cell a group code (-1 = no group) for group-wise operators.
type PanelGroups struct {
	Names []string // code -> name
	codes [][]int32
}

// Code returns the group of a cell, -1 when it has none.
func (g *PanelGroups) Code(t, s int) int32 { return g.codes[t][s] }

// MembershipGroups reads the sector of every instrument under a classification scheme as of each grid time:
// the label a sector-neutral operator groups by. A reclassification takes effect at the first grid time at or
// after its start.
func MembershipGroups(src fcore.MembershipSource, scheme string, grid *PanelGrid, sids []int32) (*PanelGroups, error) {
	if src == nil {
		return nil, errors.New("factor: membership input required")
	}
	prefix := refdata.SectorPrefix(scheme)
	groups := &PanelGroups{codes: make([][]int32, grid.Len())}
	index := make(map[string]int32)
	flat := make([]int32, grid.Len()*len(sids))
	for t, gridMS := range grid.Times {
		row := flat[t*len(sids) : (t+1)*len(sids)]
		for s, sid := range sids {
			name, ok := src.GroupCode(prefix, sid, gridMS)
			if !ok {
				row[s] = -1
				continue
			}
			code, seen := index[name]
			if !seen {
				code = int32(len(groups.Names))
				index[name] = code
				groups.Names = append(groups.Names, name)
			}
			row[s] = code
		}
		groups.codes[t] = row
	}
	return groups, nil
}

// MembershipPanel is the 1/0 panel of membership in a group as of each grid time: a point-in-time universe
// mask (index constituents) or flag (risk warning, suspended).
func MembershipPanel(src fcore.MembershipSource, group string, grid *PanelGrid, sids []int32) (*Panel, error) {
	if src == nil {
		return nil, errors.New("factor: membership input required")
	}
	p := NewPanel(group, grid, sids)
	for t, gridMS := range grid.Times {
		row := p.Row(t)
		for s, sid := range sids {
			if src.Contains(group, sid, gridMS) {
				row[s] = 1
			} else {
				row[s] = 0
			}
		}
	}
	return p, nil
}

func samePanelShape(a, b *Panel) bool {
	return a.Grid.Len() == b.Grid.Len() && slices.Equal(a.Grid.Times, b.Grid.Times) && slices.Equal(a.Sids, b.Sids)
}

// derive allocates a result with the shape of p, copying its stale masks.
func (p *Panel) derive(name string) *Panel {
	out := NewPanel(name, p.Grid, p.Sids)
	for i, chunk := range p.Chunks {
		out.Chunks[i].Stale = chunk.Stale // masks are immutable
	}
	return out
}

func (p *Panel) staleRow(t int) (mask []uint64, base int) {
	chunk := p.Chunks[p.rowOf[t]]
	return chunk.Stale, (t - chunk.Lo) * len(p.Sids)
}

func staleBit(mask []uint64, bit int) bool {
	return mask != nil && mask[bit>>6]&(1<<(uint(bit)&63)) != 0
}

// Fresh returns the panel without carried values: stale cells become NaN (and are no longer flagged).
func (p *Panel) Fresh() *Panel {
	out := NewPanel(p.Name, p.Grid, p.Sids)
	for t := 0; t < p.Rows(); t++ {
		mask, base := p.staleRow(t)
		src, dst := p.Row(t), out.Row(t)
		for s, v := range src {
			if !staleBit(mask, base+s) {
				dst[s] = v
			}
		}
	}
	return out
}

// Where keeps the cells whose mask value is finite and > 0 and sets the others to NaN: restricting a panel to a
// point-in-time universe (MembershipPanel) or dropping flagged instruments.
func (p *Panel) Where(mask *Panel) (*Panel, error) {
	if !samePanelShape(p, mask) {
		return nil, errors.New("factor: panels differ in dates or instruments")
	}
	out := p.derive(p.Name)
	for t := 0; t < p.Rows(); t++ {
		src, keep, dst := p.Row(t), mask.Row(t), out.Row(t)
		for s, v := range src {
			if keep[s] > 0 {
				dst[s] = v
			}
		}
	}
	return out, nil
}

// PanelMap2 combines two panels cell by cell; a NaN or infinite result is NaN. A cell is stale when either
// input is.
func PanelMap2(name string, a, b *Panel, fn func(x, y float64) float64) (*Panel, error) {
	if !samePanelShape(a, b) {
		return nil, errors.New("factor: panels differ in dates or instruments")
	}
	out := NewPanel(name, a.Grid, a.Sids)
	n := len(a.Sids)
	for i, chunk := range out.Chunks {
		ca, cb := a.Chunks[i], b.Chunks[i]
		if len(ca.Data) != len(cb.Data) {
			return nil, errors.New("factor: panels differ in chunking")
		}
		for j := range chunk.Data {
			x, y := ca.Data[j], cb.Data[j]
			if x != x || y != y {
				continue
			}
			if v := fn(x, y); !math.IsInf(v, 0) {
				chunk.Data[j] = v
			}
		}
		switch {
		case ca.Stale == nil:
			chunk.Stale = cb.Stale
		case cb.Stale == nil:
			chunk.Stale = ca.Stale
		default:
			chunk.Stale = make([]uint64, ((chunk.Hi-chunk.Lo)*n+63)/64)
			for w := range chunk.Stale {
				chunk.Stale[w] = ca.Stale[w] | cb.Stale[w]
			}
		}
	}
	return out, nil
}

type csCell struct {
	value float64
	index int32
}

// csScratch holds the per-row buffers of a panel cross-section, reused across rows.
type csScratch struct {
	order  []int32
	values []float64
	cells  []csCell
}

// rankGroup writes ranks for the cells listed in sc.order (indexes into the row).
func (sc *csScratch) rankGroup(dst []float64, pct bool) {
	sc.cells = sc.cells[:0]
	for _, s := range sc.order {
		sc.cells = append(sc.cells, csCell{sc.values[s], s})
	}
	slices.SortFunc(sc.cells, func(a, b csCell) int { return cmp.Compare(a.value, b.value) })
	n := len(sc.cells)
	for i := 0; i < n; {
		j := i + 1
		for j < n && sc.cells[j].value == sc.cells[i].value {
			j++
		}
		r := float64(i+j-1) / 2
		if pct {
			if n == 1 {
				r = 0.5
			} else {
				r = max(0.0, min(1.0, r/float64(n-1)))
			}
		}
		for k := i; k < j; k++ {
			dst[sc.cells[k].index] = r
		}
		i = j
	}
}

func (sc *csScratch) standardizeGroup(dst []float64, zscore bool) {
	mean := 0.0
	for _, s := range sc.order {
		mean += sc.values[s]
	}
	mean /= float64(len(sc.order))
	variance := 0.0
	for _, s := range sc.order {
		d := sc.values[s] - mean
		variance += d * d
	}
	deviation := math.Sqrt(variance / float64(len(sc.order)))
	for _, s := range sc.order {
		value := sc.values[s] - mean
		if zscore {
			if deviation == 0 {
				value = 0
			} else {
				value /= deviation
			}
		}
		if value != value || math.IsInf(value, 0) {
			value = math.NaN()
		}
		dst[s] = value
	}
}

const (
	panelRank = iota
	panelPctRank
	panelZScore
	panelDemean
)

func panelCS(p *Panel, name string, kind int, groups *PanelGroups, opt CSOptions) (*Panel, error) {
	if groups != nil && len(groups.codes) != p.Rows() {
		return nil, errors.New("factor: group labels do not match the panel dates")
	}
	out := p.derive(name)
	n := len(p.Sids)
	sc := &csScratch{order: make([]int32, 0, n)}
	var buckets [][]int32
	if groups != nil {
		buckets = make([][]int32, len(groups.Names))
	}
	apply := func(dst []float64) {
		if len(sc.order) == 0 {
			return
		}
		switch kind {
		case panelRank:
			sc.rankGroup(dst, false)
		case panelPctRank:
			sc.rankGroup(dst, true)
		case panelZScore:
			sc.standardizeGroup(dst, true)
		default:
			sc.standardizeGroup(dst, false)
		}
	}
	for t := 0; t < p.Rows(); t++ {
		src, dst := p.Row(t), out.Row(t)
		mask, base := p.staleRow(t)
		sc.values = src
		if groups == nil {
			sc.order = sc.order[:0]
			for s, v := range src {
				if v == v && !(opt.DropStale && staleBit(mask, base+s)) {
					sc.order = append(sc.order, int32(s))
				}
			}
			apply(dst)
			continue
		}
		for g := range buckets {
			buckets[g] = buckets[g][:0]
		}
		codes := groups.codes[t]
		if len(codes) != n {
			return nil, errors.New("factor: group labels do not match the panel instruments")
		}
		for s, v := range src {
			if code := codes[s]; code >= 0 && v == v && !(opt.DropStale && staleBit(mask, base+s)) {
				buckets[code] = append(buckets[code], int32(s))
			}
		}
		keep := sc.order
		for g := range buckets {
			sc.order = buckets[g]
			apply(dst)
		}
		sc.order = keep
	}
	return out, nil
}

// PanelRank is the 0-based ascending average rank of every date's cross-section.
func PanelRank(p *Panel, opt CSOptions) *Panel {
	out, _ := panelCS(p, "rank("+p.Name+")", panelRank, nil, opt)
	return out
}

// PanelPctRank is the [0, 1] rank of every date's cross-section.
func PanelPctRank(p *Panel, opt CSOptions) *Panel {
	out, _ := panelCS(p, "pct_rank("+p.Name+")", panelPctRank, nil, opt)
	return out
}

// PanelZScore standardizes every date's cross-section.
func PanelZScore(p *Panel, opt CSOptions) *Panel {
	out, _ := panelCS(p, "zscore("+p.Name+")", panelZScore, nil, opt)
	return out
}

// PanelGroupDemean removes the group mean from every cell (group neutralisation); cells without a group are
// NaN.
func PanelGroupDemean(p *Panel, groups *PanelGroups, opt CSOptions) (*Panel, error) {
	return panelGroupCS(p, "group_demean("+p.Name+")", panelDemean, groups, opt)
}

// PanelGroupZScore standardizes every cell within its group.
func PanelGroupZScore(p *Panel, groups *PanelGroups, opt CSOptions) (*Panel, error) {
	return panelGroupCS(p, "group_zscore("+p.Name+")", panelZScore, groups, opt)
}

// PanelGroupRank ranks every cell within its group (pct selects the [0, 1] form).
func PanelGroupRank(p *Panel, groups *PanelGroups, pct bool, opt CSOptions) (*Panel, error) {
	kind := panelRank
	if pct {
		kind = panelPctRank
	}
	return panelGroupCS(p, "group_rank("+p.Name+")", kind, groups, opt)
}

func panelGroupCS(p *Panel, name string, kind int, groups *PanelGroups, opt CSOptions) (*Panel, error) {
	if groups == nil {
		return nil, errors.New("factor: group labels required")
	}
	return panelCS(p, name, kind, groups, opt)
}
