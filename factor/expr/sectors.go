package expr

import (
	"math"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/exprlang"
)

func (c *compiler) sectorOrQuantileCall(path string, e *exprlang.Node) (*fcore.Node, bool, error) {
	switch e.Name {
	case "sector_code":
		if len(e.Args) != 0 {
			return nil, true, c.error(path, e, "sector_code expects 0 arguments, got %d", len(e.Args))
		}
		return fcore.SectorCode(c.currentTF()), true, nil

	case "cs.sector_demean", "cs.sector_zscore", "group.sector_demean", "group.sector_zscore":
		if len(e.Args) != 1 {
			return nil, true, c.error(path, e, "%s expects 1 argument, got %d", e.Name, len(e.Args))
		}
		a, err := c.lower(path, e.Args[0])
		if err != nil {
			return nil, true, err
		}
		if e.Name == "cs.sector_demean" || e.Name == "group.sector_demean" {
			return fcore.SectorDemean(a), true, nil
		}
		return fcore.SectorZScore(a), true, nil

	case "group.demean", "group.zscore":
		if len(e.Args) != 2 {
			return nil, false, nil
		}
		a, err := c.lower(path, e.Args[0])
		if err != nil {
			return nil, true, err
		}
		arg := e.Args[1]
		isBuiltInSector := (arg.Kind == exprlang.Ref && arg.Name == "sector") ||
			(arg.Kind == exprlang.Str && arg.Name == "sector") ||
			(arg.Kind == exprlang.Call && arg.Name == "sector_code" && len(arg.Args) == 0)
		if !isBuiltInSector {
			return nil, true, c.error(path, arg, "%s with 2 arguments expects built-in sector; for raw classification fields pass (x, \"alias\", \"field\")", e.Name)
		}
		if e.Name == "group.demean" {
			return fcore.SectorDemean(a), true, nil
		}
		return fcore.SectorZScore(a), true, nil

	case "group.quantile_demean", "group.quantile_zscore", "group.quantile_rank", "group.quantile_pct_rank":
		if len(e.Args) != 3 {
			return nil, true, c.error(path, e, "%s expects 3 arguments, got %d", e.Name, len(e.Args))
		}
		x, err := c.lower(path, e.Args[0])
		if err != nil {
			return nil, true, err
		}
		metric, err := c.lower(path, e.Args[1])
		if err != nil {
			return nil, true, err
		}
		v, err := c.number(path, e.Args[2])
		if err != nil {
			return nil, true, err
		}
		if v < 2 || v > fcore.MaxQuantileBuckets || v != math.Trunc(v) {
			return nil, true, c.error(path, e.Args[2], "n_buckets must be an integer in [2,%d]", fcore.MaxQuantileBuckets)
		}
		buckets := int(v)
		switch e.Name {
		case "group.quantile_demean":
			return fcore.QuantileGroupDemean(x, metric, buckets), true, nil
		case "group.quantile_zscore":
			return fcore.QuantileGroupZScore(x, metric, buckets), true, nil
		case "group.quantile_rank":
			return fcore.QuantileGroupRank(x, metric, buckets), true, nil
		default:
			return fcore.QuantileGroupPctRank(x, metric, buckets), true, nil
		}
	default:
		return nil, false, nil
	}
}
