package config

import (
	"os"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
)

func GetExportConfig(path string) (*ExportConfig, *errs.Error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.New(errs.CodeIOReadFail, err)
	}

	var cfg ExportConfig
	if err = yaml.Unmarshal(data, &cfg); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	if err = cfg.Validate(); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	return &cfg, nil
}

// Validate checks every selector of the export file.
func (c *ExportConfig) Validate() error {
	for _, item := range c.Klines {
		if item != nil && item.MarketSymbolsRange != nil {
			if err := item.MarketSymbolsRange.MarketRange.Validate(); err != nil {
				return err
			}
		}
	}
	for _, item := range c.AdjFactors {
		if item != nil {
			if err := item.MarketRange.Validate(); err != nil {
				return err
			}
		}
	}
	for _, item := range c.Calendars {
		if err := item.Validate(); err != nil {
			return err
		}
	}
	return nil
}
