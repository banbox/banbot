package orders

type OrderHaltStatus struct {
	Halted   bool  `json:"halted"`
	SinceMS  int64 `json:"since_ms,omitempty"`
	Sent     int   `json:"sent,omitempty"`
	Limit    int   `json:"limit,omitempty"`
	WindowMS int64 `json:"window_ms,omitempty"`
	// Reason is why sending stopped; Restored marks a halt read back from the account store after a restart.
	Reason   string `json:"reason,omitempty"`
	Restored bool   `json:"restored,omitempty"`
}
