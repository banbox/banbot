package core

// Kinds of ExchangeDataRequest.
const (
	ExchangeDataProbe          = "probe" // answers nothing: succeeds when the account can be read
	ExchangeDataOrders         = "orders"
	ExchangeDataPositions      = "positions"
	ExchangeDataIncomes        = "incomes"
	ExchangeDataDownloadStart  = "download_start"
	ExchangeDataDownloadStatus = "download_status"
)

// ExchangeDataRequest is a read of what the exchange itself holds about an account (the dashboard's exchange
// orders, positions, income history and statement downloads). Whoever holds the credentials answers it.
type ExchangeDataRequest struct {
	Kind       string   `json:"kind"`
	Symbol     string   `json:"symbol,omitempty"`
	Symbols    []string `json:"symbols,omitempty"`
	SinceMS    int64    `json:"since_ms,omitempty"`
	EndMS      int64    `json:"end_ms,omitempty"`
	Limit      int      `json:"limit,omitempty"`
	IncomeType string   `json:"income_type,omitempty"`
	Source     string   `json:"source,omitempty"`
	DownloadID string   `json:"download_id,omitempty"`
	// NowMS stamps the statement requests.
	NowMS int64 `json:"now_ms,omitempty"`
}
