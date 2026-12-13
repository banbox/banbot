package entry

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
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

// Only RunCmd owns the process-wide fallback used by library diagnostics.
var commandOwnsProcessDisplay atomic.Bool

// OwnProcessDisplay marks the process as owned by a command-line run: the display timezone of every loaded
// configuration then becomes the process-wide fallback of library diagnostics. Only RunCmd calls it.
func OwnProcessDisplay() { commandOwnsProcessDisplay.Store(true) }

func loadCommandRunSpec(load *config.LoadOptions) (*config.Spec, *errs.Error) {
	spec, err := config.LoadSpec(load, false)
	if err == nil && commandOwnsProcessDisplay.Load() {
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
