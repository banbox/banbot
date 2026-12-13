package ledger

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
)

type InstrumentRebalance struct {
	Instrument              Instrument
	Targets                 []ExecutableTarget
	Quote                   VisibleQuote
	IntentConstraints       []EligibleIntent // original contributor conditions/checkpoints, keyed strategy/lot/side/kind
	ConditionalReservations []ConditionalReservation
}

type CombinedRebalance struct {
	PlanID           string
	Sequence         int64
	DecisionMS       int64
	ExpiresMS        int64
	Requests         []InstrumentRebalance
	CarryIntents     []EligibleIntent
	CarryTargets     []ExecutableTarget
	CarryInstruments []Instrument
	Risk             PortfolioRisk
}

func RebalanceID(parts ...any) string {
	body := make([]byte, 0, 256)
	body = append(body, "banbot-execution-id-v2"...)
	var frame [8]byte
	appendFrame := func(value string) {
		binary.BigEndian.PutUint64(frame[:], uint64(len(value)))
		body = append(body, frame[:]...)
		body = append(body, value...)
	}
	for _, part := range parts {
		value := reflect.ValueOf(part)
		if !value.IsValid() {
			appendFrame("<nil>")
			appendFrame("")
			continue
		}
		appendFrame(value.Type().String())
		if value.Kind() == reflect.String {
			appendFrame(value.String())
		} else {
			appendFrame(fmt.Sprint(part))
		}
	}
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:16])
}

// ErrVenueMinimum rejects a plan whose real order would be smaller than the
// venue accepts. It is raised while the plan is prepared, before anything is
// committed, so the rejected command left no trace in the account. It is the
// one rejection a Hub reports to its client as such: a robot that retried the
// same frozen command would be refused forever.
var ErrVenueMinimum = errors.New("execution: coordinated real delta below venue minimum")
