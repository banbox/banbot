package config

import (
	"fmt"
	"sync/atomic"
)

// RuleCatalog is the port through which configuration validation consults the market rules (the embedded
// profiles and the user's rule patches). The upper layer implements it (rule.Catalog) and registers it once at
// startup with RegisterRuleCatalog, so config does not depend on the rule package.
type RuleCatalog interface {
	// Profiles lists the embedded rule profile names.
	Profiles() []string
	// ValidatePatches reports the first invalid rule patch of `markets.<label>.rules` (path prefixes messages).
	ValidatePatches(path string, class map[string]interface{}, symbols map[string]map[string]interface{}) error
}

type ruleCatalogHolder struct{ c RuleCatalog }

var ruleCatalog atomic.Pointer[ruleCatalogHolder]

// RegisterRuleCatalog installs the catalog used by NormalizeMarkets; nil removes it.
func RegisterRuleCatalog(c RuleCatalog) {
	if c == nil {
		ruleCatalog.Store(nil)
		return
	}
	ruleCatalog.Store(&ruleCatalogHolder{c: c})
}

func currentRuleCatalog() RuleCatalog {
	if h := ruleCatalog.Load(); h != nil {
		return h.c
	}
	return nil
}

var errNoRuleCatalog = fmt.Errorf("no rule catalog registered: call config.RegisterRuleCatalog(profile.NewCatalog()) at startup")
