package live

import (
	"context"
	"encoding/base64"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/web/wshub"
	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
	"github.com/golang-jwt/jwt/v5"
)

const dashboardProtocol = "banbot.events.v1"

func registerDashboardCredentials(app *fiber.App) {
	ctx, cancel := context.WithCancel(context.Background())
	app.Hooks().OnShutdown(func() error {
		cancel()
		return nil
	})
	app.Use("/api/bot/ws", func(c *fiber.Ctx) error {
		c.Locals("dashboardEventServer", ctx)
		return dashboardWebSocketCredentials(c)
	})
}

// Browsers cannot set request headers on a WebSocket. Accept the same bearer
// and account in offered protocols, and only negotiate the fixed protocol.
func dashboardWebSocketCredentials(c *fiber.Ctx) error {
	if !strings.EqualFold(strings.TrimSuffix(c.Path(), "/"), "/api/bot/ws") || !websocket.IsWebSocketUpgrade(c) {
		return c.Next()
	}
	for _, offered := range strings.Split(c.Get("Sec-WebSocket-Protocol"), ",") {
		protocol := strings.TrimSpace(offered)
		switch {
		case strings.HasPrefix(protocol, "bearer.") && c.Get("X-Authorization") == "":
			c.Request().Header.Set("X-Authorization", "Bearer "+strings.TrimPrefix(protocol, "bearer."))
		case strings.HasPrefix(protocol, "account.") && c.Get("X-Account") == "":
			account, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(protocol, "account."))
			if err != nil || !utf8.Valid(account) || strings.ContainsAny(string(account), "\r\n\x00") {
				return fiber.ErrBadRequest
			}
			c.Request().Header.SetBytesV("X-Account", account)
		}
	}
	return c.Next()
}

func (h *apiHandlers) regEventsAPI(api fiber.Router) {
	upgrade := websocket.New(h.serveDashboardEvents, websocket.Config{
		Subprotocols: []string{dashboardProtocol}, HandshakeTimeout: 5 * time.Second,
	})
	api.Get("/ws", func(c *fiber.Ctx) error {
		if _, ok := c.Locals("accounts").(map[string]string); !ok {
			return fiber.ErrUnauthorized
		}
		return h.withStatusAccount(c, func(account string) error {
			if !websocket.IsWebSocketUpgrade(c) {
				return fiber.ErrUpgradeRequired
			}
			// The group middleware already validated the signature and user.
			token, _, err := jwt.NewParser().ParseUnverified(strings.TrimPrefix(c.Get("X-Authorization"), "Bearer "), jwt.MapClaims{})
			if err != nil {
				return fiber.ErrUnauthorized
			}
			expires, err := token.Claims.GetExpirationTime()
			if err != nil || expires == nil {
				return fiber.ErrUnauthorized
			}
			topics, ok := dashboardTopics(c.Query("topics"))
			if !ok {
				return fiber.NewError(fiber.StatusBadRequest, "invalid dashboard event topic")
			}
			c.Locals("dashboardEventTopics", topics)
			c.Locals("dashboardEventExpiry", expires.Time)
			c.Locals("dashboardEventAccount", strings.Clone(account))
			return upgrade(c)
		})
	})
}

var dashboardTopicNames = []string{"orders", "balance", "jobs", "logs", "execution", "lifecycle"}

func dashboardTopics(query string) (map[string]bool, bool) {
	topics := make(map[string]bool)
	if query == "" {
		for _, topic := range dashboardTopicNames {
			if topic != "lifecycle" {
				topics[topic] = true
			}
		}
		return topics, true
	}
	for _, topic := range strings.Split(query, ",") {
		switch topic {
		case "orders", "balance", "jobs", "logs", "execution", "lifecycle":
			// Fiber query strings are request-backed.
			topics[strings.Clone(topic)] = true
		default:
			return nil, false
		}
	}
	return topics, true
}

// dashboardEvent is the payload of the events topic: which dashboard data changed. Clients refetch
// the matching HTTP queries; Change details a bot order change.
type dashboardEvent struct {
	Topics   []string             `json:"topics"`
	Snapshot bool                 `json:"snapshot,omitempty"`
	Seq      uint64               `json:"seq,omitempty"`
	Change   *biz.DashboardChange `json:"change,omitempty"`
}

// topicEvents is the one topic of the dashboard socket (/api/bot/ws).
var topicEvents = wshub.Topic[dashboardEvent]{Name: "events", Doc: "Dashboard data changed; refetch the listed topics."}

// WsTopics describes the dashboard WebSocket topics for the generated TypeScript types.
func WsTopics() []wshub.Desc { return []wshub.Desc{topicEvents.Desc()} }

// serveDashboardEvents admits the socket to the events hub: every event is queued to the client's
// own bounded queue and written by its writer goroutine, so a stalled browser only loses its events.
func (h *apiHandlers) serveDashboardEvents(conn *websocket.Conn) {
	h.events.Serve(wshub.FiberConn{Conn: conn}, func(client *wshub.Client[string]) {
		h.runDashboardEvents(conn, client)
	})
}

func (h *apiHandlers) runDashboardEvents(conn *websocket.Conn, client *wshub.Client[string]) {
	const (
		refreshPeriod = 2 * time.Second
		writeTimeout  = 3 * time.Second
		pingPeriod    = 20 * time.Second
		pongTimeout   = 45 * time.Second
	)
	topics := conn.Locals("dashboardEventTopics").(map[string]bool)
	expires := conn.Locals("dashboardEventExpiry").(time.Time)
	parent := context.Background()
	if h.deps.Core != nil {
		if ctx := h.deps.Core.Context(); ctx != nil {
			parent = ctx
		}
	}
	ctx, cancel := context.WithDeadline(parent, expires)
	defer cancel()
	if server, ok := conn.Locals("dashboardEventServer").(context.Context); ok {
		defer context.AfterFunc(server, cancel)()
	}
	readDone := make(chan struct{})
	conn.SetReadLimit(1024)
	_ = conn.SetReadDeadline(time.Now().Add(pongTimeout))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(pongTimeout)) })
	go func() {
		defer close(readDone)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	defer func() {
		// Fiber's hijacked connection closes when the handler returns.
		// Unblock the reader first so it cannot outlive the pooled wrapper.
		_ = conn.UnderlyingConn().SetReadDeadline(time.Now())
		<-readDone
		_ = conn.Close()
	}()
	writeEvent := func(event dashboardEvent) bool {
		frame, err := topicEvents.Frame(event)
		return err == nil && client.Send(frame)
	}
	var changes <-chan biz.DashboardChange
	account := conn.Locals("dashboardEventAccount").(string)
	if h.deps.Trading != nil && (topics["orders"] || topics["balance"]) {
		updates, unsubscribe := h.deps.Trading.SubscribeDashboardChanges(account, topics["orders"], topics["balance"])
		defer unsubscribe()
		changes = updates
	}
	var journal *lifecycle.Journal
	var pollOwner bool
	if topics["lifecycle"] {
		source, readOwner := h.lifecycleSources(account)
		journal, pollOwner = source, readOwner != nil
	}
	lifecycleChanges := journal.Changes()
	var selected []string
	for _, topic := range dashboardTopicNames {
		if topics[topic] {
			selected = append(selected, topic)
		}
	}
	if !writeEvent(dashboardEvent{Topics: selected, Snapshot: true}) {
		return
	}

	ticker := time.NewTicker(refreshPeriod)
	defer ticker.Stop()
	ping := time.NewTicker(pingPeriod)
	defer ping.Stop()

	var logState dashboardLogState
	var seq uint64
	tick := 0
	for {
		select {
		case <-ctx.Done():
			_ = conn.WriteControl(websocket.CloseMessage, nil, time.Now().Add(writeTimeout))
			return
		case <-readDone:
			return
		case <-lifecycleChanges:
			lifecycleChanges = journal.Changes()
			if !writeEvent(dashboardEvent{Topics: []string{"lifecycle"}}) {
				return
			}
		case change, ok := <-changes:
			if !ok {
				_ = conn.WriteControl(websocket.CloseMessage, nil, time.Now().Add(writeTimeout))
				return
			}
			var due []string
			var detail *biz.DashboardChange
			if topics["orders"] && change.OrderID > 0 {
				due = append(due, "orders")
				detail = &change
			}
			if topics["balance"] && change.Balance {
				due = append(due, "balance")
			}
			seq++
			if !writeEvent(dashboardEvent{Topics: due, Seq: seq, Change: detail}) {
				return
			}
		case <-ping.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				return
			}
			if !writeEvent(dashboardEvent{Topics: []string{}}) {
				return
			}
		case <-ticker.C:
			tick++
			var due []string
			// Periodic snapshots also cover sources without event hooks.
			for _, topic := range dashboardTopicNames {
				if !topics[topic] {
					continue
				}
				switch topic {
				case "lifecycle":
					if !pollOwner || tick%3 != 0 {
						continue
					}
				case "balance", "jobs":
					if tick%3 != 0 {
						continue
					}
				case "logs":
					next := h.dashboardLogState()
					if next == logState {
						continue
					}
					logState = next
				}
				due = append(due, topic)
			}
			if len(due) > 0 && !writeEvent(dashboardEvent{Topics: due}) {
				return
			}
		}
	}
}

type dashboardLogState struct {
	size     int64
	modified time.Time
}

func (h *apiHandlers) dashboardLogState() dashboardLogState {
	path := ""
	if h.deps.Core != nil {
		path = h.deps.Core.LogFile()
	}
	if path != "" {
		if info, err := os.Stat(path); err == nil {
			return dashboardLogState{size: info.Size(), modified: info.ModTime()}
		}
	}
	return dashboardLogState{}
}
