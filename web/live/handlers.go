package live

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/live/gwlink"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/live/safeguard"
	"github.com/banbox/banbot/web/wshub"
)

type apiHandlers struct {
	*common.Core
	*access.Access
	*dashboard.Dashboard
	*gwlink.Link
	*portfolio.Portfolio
	*safeguard.Safeguard
}

// newAPIHandlers composes the domain handlers of the main API server.
func newAPIHandlers(deps *biz.RuntimeDeps) *apiHandlers {
	link := gwlink.NewLink(deps)
	return &apiHandlers{Core: link.Core, Access: link.Access, Portfolio: link.Portfolio, Dashboard: link.Dashboard,
		Link: link, Safeguard: link.Safeguard}
}

// WsTopics describes the dashboard WebSocket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc { return dashboard.WsTopics() }
