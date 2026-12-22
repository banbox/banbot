package notify

// Ports implemented by the trading runtime and consumed by the bot command
// table in package rpc (Telegram). They live here so rpc never imports biz/live.

// OrderInfo is one open order as shown by bot commands.
type OrderInfo struct {
	ID          int64   `json:"id"`
	Symbol      string  `json:"symbol"`
	Short       bool    `json:"short"`
	Price       float64 `json:"price"`
	Amount      float64 `json:"amount"`
	Profit      float64 `json:"profit"`
	ProfitRate  float64 `json:"profit_rate"`
	ProfitValid bool    `json:"profit_valid"`
	EnterTag    string  `json:"enter_tag"`
	Account     string  `json:"account"`
}

// OrderManagerInterface is the order access of bot commands.
type OrderManagerInterface interface {
	GetActiveOrders(account string) ([]*OrderInfo, error)
	CloseOrder(account string, orderID int64) error
	CloseAllOrders(account string) (int, int, error) // success count, failed count, error
	GetOrderStats(account string) (longCount, shortCount int, err error)
	DisableTrading(account string, hours int) (int64, error)
	EnableTrading(account string) error
	// UnfreezeRisk re-verifies the account against the venue and lifts its risk freeze.
	UnfreezeRisk(account string) error
}

// WalletInfoProvider is the wallet access of bot commands.
type WalletInfoProvider interface {
	// GetSummary returns for one account: total, available and unrealized PnL (all in legal currency).
	GetSummary(account string) (totalLegal float64, availableLegal float64, unrealizedPOLLegal float64)
}

// ScriptStatusItem is one enabled signal script as shown by /scripts.
type ScriptStatusItem struct {
	ID         string
	Hash       string
	Version    int
	Pairs      []string
	TimeFrames []string
	Cron       string
	HasTrade   bool // the script holds the trade capability
	CanTrade   bool // intents would currently be executed
	TradeNote  string
	Runs       int64
	Failures   int64
	Notices    int64
	Intents    int64
	Blocked    int64
	LastRunMS  int64
	LastOK     bool
	LastErr    string
}

// ScriptCommandProvider backs the /scripts and /script_off bot commands.
// Telegram has no approval primitive, so it can only list and disable
// scripts; enabling a script with trade capability must be confirmed in
// Web/MCP.
type ScriptCommandProvider interface {
	ListScripts(account string) []ScriptStatusItem
	DisableScript(account, id, actor string) error
}

// ScriptBinder attaches (or, with nil, detaches) the script command provider
// of a runtime to its bot command table.
type ScriptBinder interface {
	SetScripts(ScriptCommandProvider)
}

// NotificationTestResult is the outcome of a settings-page delivery test of
// one channel.
type NotificationTestResult struct {
	ID     int    `json:"id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

const (
	NotificationTestSent    = "sent"
	NotificationTestFailed  = "failed"
	NotificationTestSkipped = "skipped"
)
