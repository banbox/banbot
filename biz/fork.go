package biz

import (
	"github.com/banbox/banbot/config"
	"go.uber.org/zap"
)

// ForkSpec describes a runtime derived from another one (Forker). Everything it does not name is inherited.
type ForkSpec struct {
	// Config is the derived configuration; the fork owns a clone of it. Required.
	Config *config.Config
	// StartAt is the start of the fork's clock (0 = the base runtime's start).
	StartAt int64
	// AdmissionPairs, when non-nil, replaces the admitted pairs (instrument ids) of the fork.
	AdmissionPairs []int32
	// Logger replaces the inherited logger when set.
	Logger *zap.Logger
}

// Forker derives independent runtimes from a base runtime. The derived runtimes share the venue sessions,
// markets, storage and the synced instrument catalog of the base; core state, clock, strategies, orders and
// wallets are their own. The returned function shuts the derived runtime down.
type Forker interface {
	ForkDeps(spec ForkSpec) (*RuntimeDeps, func(), error)
}
