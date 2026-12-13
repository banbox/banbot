package account

type RemoteApprovalEvidence struct {
	CommandID string `json:"command_id"`
	OrderID   int64  `json:"order_id,omitempty"`
	Status    string `json:"status"`
}
