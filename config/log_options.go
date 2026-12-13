package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Init installs the data directory of the options as the process default (config.DataDir) and marks the
// options as initialized, so a later load with an empty DataDir falls back to it.
func (o *LoadOptions) Init() {
	if o.Inited {
		return
	}
	if o.DataDir != "" {
		DataDir = o.DataDir
	}
	o.Inited = true
}

// LogOptions describes the process logger of a command.
type LogOptions struct {
	File     string // log file path; empty logs to stdout only
	Level    string // zap level; empty means info
	TimeZone string // IANA display timezone; empty means the host timezone
	Buffered bool   // batch log lines into few writes (flushed within 100ms and on close)
}

// Install replaces the process-wide banexg logger with one built from the options.
func (o LogOptions) Install(showLog bool, handlers ...zapcore.Core) {
	logCfg := &log.Config{
		Stdout:            true,
		Format:            "text",
		Level:             o.Level,
		Handlers:          handlers,
		DisableStacktrace: true,
	}
	if o.Level == "" {
		logCfg.Level = "info"
	}
	if o.File != "" {
		logCfg.File = &log.FileLogConfig{
			LogPath:    o.File,
			MaxSize:    300,
			MaxBackups: 10,
			MaxDays:    30,
		}
	}
	location := btime.DisplayLocation()
	if o.TimeZone != "" {
		if configured, err := (*Config)(nil).ResolveDisplayLocation(o.TimeZone); err == nil {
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
	if showLog && o.File != "" {
		log.Info("Log To", zap.String("path", o.File))
	}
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

// NewDisplayLogEncoder preserves the Banexg text format and adds the UTC offset.
func NewDisplayLogEncoder(location *time.Location) zapcore.Encoder {
	if location == nil {
		location = btime.HostLocation()
	}
	return log.NewTextEncoderByConfig(&log.Config{DisplayLocation: location})
}
