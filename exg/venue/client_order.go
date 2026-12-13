package venue

import (
	"fmt"
	"math/rand"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
)

// ClientOrderCapability is the exchange-boundary client-order ID contract.
// The type is owned by banexg so adapters, rather than banbot, own formats.
type ClientOrderCapability = banexg.ClientOrderCapability

// ClientOrderIDCapability is the descriptive alias used by callers that
// refer to the generated identifier rather than the operation.
type ClientOrderIDCapability = ClientOrderCapability

// BuildClientOrderID keeps client-order formatting at the exchange boundary:
// the adapter-owned capability when it is available and healthy (looked up by
// exchange name when no instance is bound), otherwise the generic
// "namespace_orderID_clientID" layout.
func BuildClientOrderID(exchange banexg.BanExchange, exchangeName, namespace string, orderID int64, clientID string, randomize bool) string {
	capability := GetClientOrderCapability(exchange)
	if capability == nil && exchange == nil {
		capability = clientOrderCapabilityByName(exchangeName)
	}
	if capability != nil {
		if value, err := callClientOrderCapability(capability, namespace, orderID, clientID, randomize); err == nil {
			return value
		}
	}
	return buildLegacyClientOrderID(exchange, exchangeName, namespace, orderID, clientID, randomize)
}

// buildLegacyClientOrderID is the layout used for adapters without ClientOrderCapability.
func buildLegacyClientOrderID(_ banexg.BanExchange, _, namespace string, orderID int64, clientID string, randomize bool) string {
	if randomize {
		return fmt.Sprintf("%s_%d_%d_%s", namespace, orderID, rand.Intn(1000), clientID)
	}
	return fmt.Sprintf("%s_%d_%s", namespace, orderID, clientID)
}

// nameClientOrderCaps caches the capability by exchange name; the names are the process-global banexg registry's.
var nameClientOrderCaps = registry.New[string, ClientOrderCapability]("client order capability by name")

// clientOrderCapabilityByName answers for callers that only know the exchange name (no bound instance): the
// adapter is created once per name, offline, and kept for its formatter. Unknown names and adapters without
// the capability yield nil.
func clientOrderCapabilityByName(name string) ClientOrderCapability {
	if name == "" {
		return nil
	}
	capability, _ := nameClientOrderCaps.GetOrCreate(name, func() ClientOrderCapability {
		// Metadata only, no network: an explicit "no" proxy skips system detection.
		if venue, err := bex.New(name, map[string]interface{}{banexg.OptProxy: "no"}); err == nil && venue != nil {
			return banexg.GetClientOrderCapability(venue)
		}
		return nil
	})
	return capability
}

// GetClientOrderCapability unwraps BotExchange and reports the optional
// adapter-owned client-order formatter, if present.
func GetClientOrderCapability(exchange banexg.BanExchange) ClientOrderCapability {
	capability, _ := getExchangeCapability[ClientOrderCapability](exchange)
	return capability
}

func callClientOrderCapability(capability ClientOrderCapability, namespace string, orderID int64, clientID string, randomize bool) (value string, err *errs.Error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			value = ""
			err = errs.NewMsg(core.ErrRunTime, "client order capability panicked: %v", recovered)
		}
	}()
	value = capability.BuildClientOrderID(namespace, orderID, clientID, randomize)
	if value == "" {
		return "", errs.NewMsg(core.ErrRunTime, "client order capability returned an empty identifier")
	}
	return value, nil
}
