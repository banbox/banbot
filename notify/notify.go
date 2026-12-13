// Package notify is the leaf port between trading code and notification
// delivery. Business packages depend on Notifier and the message/port types
// declared here; package rpc implements them (channels, templates, bot
// commands) and is wired in by the runtime assembly. The package imports
// nothing from the module.
package notify

import (
	"context"
	"errors"
	"maps"
)

// Message types understood by the default templates.
const (
	MsgTypeStatus    = "status"
	MsgTypeException = "exception"
	MsgTypeStartUp   = "startup"

	MsgTypeEntry  = "entry"
	MsgTypeExit   = "exit"
	MsgTypeMarket = "market"

	// MsgTypeScriptNotify is sent by signal-slot scripts (ctx.notify).
	MsgTypeScriptNotify = "script_notify"
	// MsgTypeApprovalNotify reports Agent approval requests, decisions, dispatch results and kill switch changes.
	MsgTypeApprovalNotify = "approval_notify"
)

// ErrClosed is returned by a Notifier that no longer accepts messages.
var ErrClosed = errors.New("notify: closed")

// Message is one notification. Type selects the webhook template and channel
// filter, Account the account scope; Fields feed the template placeholders.
type Message struct {
	Type    string
	Account string
	Fields  map[string]any
}

// FromMap converts the flat key/value form (`type` and `account` plus
// template fields) into a Message. The map is not retained.
func FromMap(values map[string]any) Message {
	m := Message{Fields: maps.Clone(values)}
	if m.Fields == nil {
		m.Fields = map[string]any{}
	}
	m.Type, _ = m.Fields["type"].(string)
	m.Account, _ = m.Fields["account"].(string)
	delete(m.Fields, "type")
	delete(m.Fields, "account")
	return m
}

// Values returns the flat template view (Fields plus `type` and `account`).
func (m Message) Values() map[string]any {
	values := make(map[string]any, len(m.Fields)+2)
	maps.Copy(values, m.Fields)
	values["type"] = m.Type
	values["account"] = m.Account
	return values
}

// Notifier delivers a Message. Implementations must not block the trading
// path: delivery is asynchronous and failures are reported, never retried
// synchronously.
type Notifier interface {
	Notify(ctx context.Context, msg Message) error
}

// Func adapts a function to Notifier.
type Func func(ctx context.Context, msg Message) error

func (f Func) Notify(ctx context.Context, msg Message) error { return f(ctx, msg) }

// Send delivers msg through n under ctx, dropping the delivery error; a nil Notifier drops the message.
func Send(ctx context.Context, n Notifier, msg Message) {
	if n == nil {
		return
	}
	_ = n.Notify(ctx, msg)
}

// SendMap is Send for the flat map form.
func SendMap(ctx context.Context, n Notifier, values map[string]any) { Send(ctx, n, FromMap(values)) }
