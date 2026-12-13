package storagetest

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/storage"
)

// integrationStorage and integrationCfg are the database and configuration the gated integration tests of this
// package run against (set by initApp or useIntegrationStorage).
var (
	IntegrationStorage *storage.Storage
	IntegrationCfg     *config.Config
)

// integrationConfig is the configuration of the running integration test; an empty one outside initApp.
func IntegrationConfig() *config.Config {
	if IntegrationCfg != nil {
		return IntegrationCfg
	}
	return &config.Config{}
}
