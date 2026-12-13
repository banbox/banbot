package account

func (r PolicyReceipt) HubSendFailed(err error) bool {
	return r.SendError != nil || err != nil && r.Accepted
}
