package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap/zapcore"
)

func (a *CmdArgs) Init() {
	if a.Inited {
		return
	}
	a.TimeFrames = utils.SplitSolid(a.RawTimeFrames, ",", true)
	a.Pairs = utils.SplitSolid(a.RawPairs, ",", true)
	a.Tables = utils.SplitSolid(a.RawTables, ",", true)
	if a.DataDir != "" {
		DataDir = a.DataDir
	}
	if a.InPath != "" {
		a.InPath = ParsePath(a.InPath)
	}
	if a.OutPath != "" {
		a.OutPath = ParsePath(a.OutPath)
	}
	if a.DeadLock {
		deadlock.Opts.Disable = false
	}
	a.Inited = true
}

func (a *CmdArgs) hasTimeRange() bool {
	return a.TimeRange != "" || a.ExplicitFlags["timerange"]
}

func (a *CmdArgs) hasTimeStart() bool {
	return a.TimeStart != "" || a.ExplicitFlags["timestart"]
}

// ResolveDisplayLocation resolves an optional CLI override followed by the YAML setting.
func (c *Config) ResolveDisplayLocation(override string) (*time.Location, error) {
	name := strings.TrimSpace(override)
	if name == "" && c != nil {
		name = strings.TrimSpace(c.DisplayTimezone)
	}
	if name == "" || name == "Local" {
		return btime.HostLocation(), nil
	}
	location, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("invalid display timezone %q: %w", name, err)
	}
	return location, nil
}

func (a *CmdArgs) SetLog(showLog bool, handlers ...zapcore.Core) {
	logCfg := &log.Config{
		Stdout:            true,
		Format:            "text",
		Level:             a.LogLevel,
		Handlers:          handlers,
		DisableStacktrace: true,
	}
	if a.LogLevel == "" {
		logCfg.Level = "info"
	}
	logFile := a.Logfile
	if logFile != "" {
		logCfg.File = &log.FileLogConfig{
			LogPath:    logFile,
			MaxSize:    300,
			MaxBackups: 10,
			MaxDays:    30,
		}
	}
	location := btime.DisplayLocation()
	if a.TimeZone != "" {
		if configured, err := (*Config)(nil).ResolveDisplayLocation(a.TimeZone); err == nil {
			location = configured
		}
	}
	logCfg.DisplayLocation = location
	logger, properties, err := log.InitLogger(logCfg)
	if err != nil {
		log.Fatal("initialize logger error", zap.Error(err))
		return
	}
	log.ReplaceGlobals(logger, properties)
	if showLog && logFile != "" {
		log.Info("Log To", zap.String("path", logFile))
	}
}

// NewDisplayLogEncoder preserves the Banexg text format and adds the UTC offset.
func NewDisplayLogEncoder(location *time.Location) zapcore.Encoder {
	if location == nil {
		location = btime.HostLocation()
	}
	return log.NewTextEncoderByConfig(&log.Config{DisplayLocation: location})
}
