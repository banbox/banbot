package account

type BanexgStreamReport struct {
	OrderID              string // recovery wake-up only; streamed partial fee reports never mutate books
	UnassignedExchangeID string
	ExternalOrder        *ExternalOrderHint
	AccountChanged       bool // wake-up only; balances/positions require an authoritative snapshot
	Err                  error
}
