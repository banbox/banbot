package base

import (
	"github.com/banbox/banbot/data"
	"github.com/gofiber/fiber/v2"
)

// HistHandler returns the K-line history handler bound to deps. A nil or
// incomplete deps is rejected by the handler. MCP tools call it in-process so the
// Web chart and the tools read through the same code path.
func HistHandler(deps *data.RuntimeDeps) fiber.Handler { return klineHandlers{deps: deps}.getHist }

// CalcIndHandler returns the pure indicator calculation handler.
func CalcIndHandler() fiber.Handler { return postCalcInd }

// IndicatorCatalogHandler returns the available indicator list handler.
func IndicatorCatalogHandler() fiber.Handler { return getTaInds }
