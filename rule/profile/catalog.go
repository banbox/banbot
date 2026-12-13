package profile

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/rule"
	"gopkg.in/yaml.v3"
)

// ParseMarketPatches parses the user's own rule patches of one market (`markets.<label>.rules`): the class patch
// (nil = none) and the per-symbol patches. Unknown rule keys and invalid values are errors, so a misspelt override
// never silently does nothing. path prefixes the error messages.
func ParseMarketPatches(path string, class map[string]interface{}, symbols map[string]map[string]interface{}) (*rule.Patch, map[string]*rule.Patch, error) {
	classPatch, err := parseBody(path+".class", class)
	if err != nil {
		return nil, nil, err
	}
	var res map[string]*rule.Patch
	for _, symbol := range slices.Sorted(maps.Keys(symbols)) {
		if strings.TrimSpace(symbol) == "" {
			return nil, nil, fmt.Errorf("%s.symbols: an empty symbol", path)
		}
		patch, perr := parseBody(path+".symbols."+symbol, symbols[symbol])
		if perr != nil {
			return nil, nil, perr
		}
		if patch == nil {
			return nil, nil, fmt.Errorf("%s.symbols.%s: the patch is empty", path, symbol)
		}
		if res == nil {
			res = make(map[string]*rule.Patch, len(symbols))
		}
		res[symbol] = patch
	}
	return classPatch, res, nil
}

func parseBody(path string, body map[string]interface{}) (*rule.Patch, error) {
	if len(body) == 0 {
		return nil, nil
	}
	data, err := yaml.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	patch, err := ParsePatch(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return patch, nil
}

// Catalog answers the rule questions of configuration validation (it implements config.RuleCatalog). The embedded
// profiles are parsed on first use.
type Catalog struct {
	once  sync.Once
	names []string
}

// NewCatalog returns a Catalog over the embedded rule profiles.
func NewCatalog() *Catalog { return &Catalog{} }

// Profiles lists the embedded rule profile names.
func (c *Catalog) Profiles() []string {
	c.once.Do(func() {
		if resolver, err := NewResolver(); err == nil {
			c.names = resolver.Profiles()
		}
	})
	return c.names
}

// ValidatePatches reports the first invalid rule patch of a market.
func (c *Catalog) ValidatePatches(path string, class map[string]interface{}, symbols map[string]map[string]interface{}) error {
	_, _, err := ParseMarketPatches(path, class, symbols)
	return err
}
