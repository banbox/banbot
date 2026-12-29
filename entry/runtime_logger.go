package entry

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banta"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// loadSpec loads the configuration of a command run, first giving the run a Root when the caller supplied none.
// Only a Root that a command line owns (see Root.OwnProcessDisplay) installs the display timezone as the
// process-wide fallback of library diagnostics.
func (p *Process) loadSpec() (*config.Spec, *errs.Error) {
	root := p.root()
	spec, err := p.loadSpecWithUpgrade()
	if err == nil && root.ownsDisplay.Load() {
		location := spec.Location()
		log.SetDisplayLocation(location)
		banta.SetDisplayLocation(location)
	}
	return spec, err
}

func runtimeLogOptions(opts config.LogOptions, snapshot *config.Spec, commands ...string) config.LogOptions {
	if opts.File != "" {
		opts.File = snapshot.ParsePath(opts.File)
	} else if len(commands) > 0 {
		name := filepath.Base(snapshot.View().Name)
		if name == "." || name == string(filepath.Separator) {
			name = "banbot"
		}
		opts.File = filepath.Join(snapshot.DataDir(), "logs", fmt.Sprintf("%s-%s-%d.log", name, commands[0], os.Getpid()))
	}
	return opts
}

// openEntryLogger owns only this command's outputs. banexg.InitLogger also
// replaces its process-level loggers, so use the explicit writer constructor.
func openEntryLogger(opts config.LogOptions, location *time.Location) (*zap.Logger, func(), *errs.Error) {
	return openLogger(opts, location, true)
}

// captureGlobalLog sends the process-wide banexg logger (spider, trader, data feeds, order managers) to the
// outputs of this command while a live robot runs, so the run log file holds the whole run and the dashboard log
// page is not empty. Only a command line that owns its process takes over the global logger; an embedding host
// keeps its own. The returned function restores the previous logger.
func (s *explicitEntrySession) captureGlobalLog() func() {
	if s == nil || s.root == nil || !s.root.ownsDisplay.Load() || s.logger == nil || s.logOptions.File == "" {
		return func() {}
	}
	previous := log.L()
	install := func(logger *zap.Logger) {
		log.ReplaceGlobals(logger, &log.ZapProperties{Core: logger.Core(), Level: zap.NewAtomicLevelAt(logger.Level())})
	}
	install(s.logger.WithOptions(zap.AddCallerSkip(1)))
	return func() { install(previous) }
}

// openLogger builds the command logger; toStdout=false keeps the output in the log file only (in-process
// back-tests of a server whose stdout belongs to the server).
func openLogger(opts config.LogOptions, location *time.Location, toStdout bool) (*zap.Logger, func(), *errs.Error) {
	level := opts.Level
	if level == "" {
		level = "info"
	}
	logLevel := zap.NewAtomicLevel()
	if err := logLevel.UnmarshalText([]byte(level)); err != nil {
		return nil, nil, errs.New(core.ErrBadConfig, err)
	}
	var writers []zapcore.WriteSyncer
	if toStdout {
		writers = append(writers, zapcore.Lock(zapcore.AddSync(os.Stdout)))
	}
	var file *lumberjack.Logger
	if opts.File != "" {
		if info, err := os.Stat(opts.File); err == nil && info.IsDir() {
			return nil, nil, errs.NewMsg(core.ErrBadConfig, "log file is a directory: %s", opts.File)
		}
		file = &lumberjack.Logger{Filename: opts.File, MaxSize: 300, MaxBackups: 10, MaxAge: 30}
		writers = append(writers, zapcore.AddSync(file))
	}
	var output zapcore.WriteSyncer = zapcore.NewMultiWriteSyncer(writers...)
	var buffered *bufferedLogSyncer
	if opts.Buffered {
		buffered = newBufferedLogSyncer(output)
		output = buffered
	}
	encoder := config.NewDisplayLogEncoder(location)
	logger := zap.New(log.NewTextCore(encoder, output, logLevel), zap.AddCaller(), zap.ErrorOutput(output))
	return logger, func() {
		_ = logger.Sync()
		if buffered != nil {
			buffered.Close()
		}
		if file != nil {
			_ = file.Close()
		}
	}, nil
}
