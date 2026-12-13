package storage

import "github.com/banbox/banbot/config"

// venueOptions returns the `venues.<id>` options of the venue behind an adapter.
func VenueOptions(cfg *config.Config, venue string) map[string]interface{} {
	if cfg == nil || venue == "" {
		return nil
	}
	return cfg.Venues[venue]
}
