package config

import (
	"github.com/banbox/banexg/errs"
)

// The helpers below give the tests the time-series view of a configuration: the loaded Config, refused when it
// uses anything only the factor engine supports.

func timeSeriesConfig(spec *Spec, err *errs.Error) (*Config, *errs.Error) {
	if err != nil {
		return nil, err
	}
	cfg := spec.View().Clone()
	if cerr := cfg.CheckTimeSeriesOnly(); cerr != nil {
		return nil, cerr
	}
	return cfg, nil
}

func ParseYmlConfig(data []byte, path string) (*Config, *errs.Error) {
	return timeSeriesConfig(ParseSpec(data, path, EnvExpandAll()))
}

func ParseConfigs(paths []string, showLog bool) (*Config, *errs.Error) {
	return timeSeriesConfig(ParseSpecFiles(paths, showLog, EnvExpandAll()))
}

func GetConfig(args *LoadOptions, showLog bool) (*Config, *errs.Error) {
	return timeSeriesConfig(LoadSpec(args, showLog))
}
