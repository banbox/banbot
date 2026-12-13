package config

import (
	"os"

	"github.com/banbox/banbot/core"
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
	return timeSeriesConfig(ParseSpec(data, path))
}

func ParseConfigs(paths []string, showLog bool) (*Config, *errs.Error) {
	return timeSeriesConfig(ParseSpecFiles(paths, showLog))
}

func GetConfig(args *LoadOptions, showLog bool) (*Config, *errs.Error) {
	return timeSeriesConfig(LoadSpec(args, showLog))
}

func ParseConfig(path string) (*Config, *errs.Error) {
	data, err := os.ReadFile(NewSpecWithDirs(nil, ResolveDataDir(""), "").ParsePath(path))
	if err != nil {
		return nil, errs.NewFull(core.ErrIOReadFail, err, "Read %s Fail", path)
	}
	return ParseYmlConfig(data, path)
}
