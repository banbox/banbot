package expr

import (
	"math"
	"strings"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/exprlang"
)

func (c *compiler) currentTF() string {
	if c.tfOverride != "" {
		return c.tfOverride
	}
	return c.spec.TimeFrame
}

func (c *compiler) scopedFactorKey(name string) string {
	if c.tfOverride == "" || c.tfOverride == c.spec.TimeFrame {
		return name
	}
	return name + "@" + c.tfOverride
}

func isDefaultKlineField(name string) bool {
	switch name {
	case "open", "high", "low", "close", "volume", "buy_volume":
		return true
	default:
		return false
	}
}

func (c *compiler) mtfOrRefCall(path string, e *exprlang.Node) (*fcore.Node, bool, error) {
	switch e.Name {
	case "mtf.asof", "asof_tf":
		if len(e.Args) != 2 && len(e.Args) != 3 {
			return nil, true, c.error(path, e, "%s expects 2 or 3 arguments, got %d", e.Name, len(e.Args))
		}
		if e.Args[0].Kind != exprlang.Str {
			return nil, true, c.error(path, e.Args[0], "%s expects a source timeframe string literal as first argument", e.Name)
		}
		srcTF := strings.TrimSpace(e.Args[0].Name)
		targetTF := c.currentTF()
		srcMS, okSrc := fcore.ParseTimeFrameMS(srcTF)
		dstMS, okDst := fcore.ParseTimeFrameMS(targetTF)
		if !okSrc || !okDst {
			return nil, true, c.error(path, e.Args[0], "invalid bar timeframe %q (target %q)", srcTF, targetTF)
		}
		if srcMS < dstMS {
			return nil, true, c.error(path, e.Args[0], "sub-timeframe %q must not be finer than target timeframe %q", srcTF, targetTF)
		}
		var maxAge int64
		if len(e.Args) == 3 {
			v, err := c.number(path, e.Args[2])
			if err != nil {
				return nil, true, err
			}
			if v < 0 || v != math.Trunc(v) || v > float64(math.MaxInt64/2) {
				return nil, true, c.error(path, e.Args[2], "max_stale_ms must be a nonnegative integer")
			}
			maxAge = int64(v)
		}
		prevTF := c.tfOverride
		c.tfOverride = srcTF
		inner, err := c.lower(path, e.Args[1])
		c.tfOverride = prevTF
		if err != nil {
			return nil, true, err
		}
		return fcore.AsOfNode(inner, targetTF, maxAge), true, nil

	case "ref.field":
		if len(e.Args) != 2 && len(e.Args) != 3 {
			return nil, true, c.error(path, e, "ref.field expects 2 or 3 string literal arguments, got %d", len(e.Args))
		}
		for i, arg := range e.Args {
			if arg.Kind != exprlang.Str {
				return nil, true, c.error(path, arg, "ref.field argument %d must be a string literal", i+1)
			}
		}
		symbol := strings.TrimSpace(e.Args[0].Name)
		if symbol == "" {
			return nil, true, c.error(path, e.Args[0], "ref.field symbol must not be empty")
		}
		activeTF := c.currentTF()
		if len(e.Args) == 2 {
			fieldName := e.Args[1].Name
			if fieldName == "" {
				return nil, true, c.error(path, e.Args[1], "ref.field field name must not be empty")
			}
			source := "kline"
			if b, ok := c.spec.Bindings["kline"]; ok {
				source = b.Source
				if b.Sampling == "asof" || b.Sampling == "asof-latest" {
					return fcore.AsOfRefAssetField(symbol, source, fieldName, b.TimeFrame, activeTF, b.MaxAgeMS), true, nil
				}
			}
			return fcore.RefAssetField(symbol, source, fieldName, activeTF), true, nil
		}
		sourceOrAlias := strings.TrimSpace(e.Args[1].Name)
		fieldName := e.Args[2].Name
		if sourceOrAlias == "" || fieldName == "" {
			return nil, true, c.error(path, e, "ref.field source and field must not be empty")
		}
		if b, ok := c.spec.Bindings[sourceOrAlias]; ok {
			if b.Sampling == "asof" || b.Sampling == "asof-latest" {
				return fcore.AsOfRefAssetField(symbol, b.Source, fieldName, b.TimeFrame, activeTF, b.MaxAgeMS), true, nil
			}
			tf := activeTF
			if c.tfOverride == "" {
				tf = b.TimeFrame
			}
			return fcore.RefAssetField(symbol, b.Source, fieldName, tf), true, nil
		}
		return fcore.RefAssetField(symbol, sourceOrAlias, fieldName, activeTF), true, nil

	default:
		return nil, false, nil
	}
}
