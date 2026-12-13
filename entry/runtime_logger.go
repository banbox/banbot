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

func loadCommandRunSpec(args *config.CmdArgs) (*config.RunSpec, *errs.Error) {
	spec, err := config.LoadRunSpec(args, false)
	if err == nil && commandOwnsProcessDisplay.Load() {
		location := spec.Location()
		log.SetDisplayLocation(location)
		banta.SetDisplayLocation(location)
	}
	return spec, err
}

func runtimeLogArgs(args config.CmdArgs, snapshot *config.Snapshot, commands ...string) config.CmdArgs {
	if args.Logfile != "" {
		args.Logfile = snapshot.ParsePath(args.Logfile)
	} else if len(commands) > 0 {
		name := filepath.Base(snapshot.View().Name)
		if name == "." || name == string(filepath.Separator) {
			name = "banbot"
		}
		args.Logfile = filepath.Join(snapshot.DataDir, "logs", fmt.Sprintf("%s-%s-%d.log", name, commands[0], os.Getpid()))
	}
	return args
}

// openEntryLogger owns only this command's outputs. banexg.InitLogger also
// replaces its process-level loggers, so use the explicit writer constructor.
func openEntryLogger(args config.CmdArgs, location *time.Location) (*zap.Logger, func(), *errs.Error) {
	return openLogger(args, location, true)
}

// openLogger builds the command logger; toStdout=false keeps the output in the log file only (in-process
// back-tests of a server whose stdout belongs to the server).
func openLogger(args config.CmdArgs, location *time.Location, toStdout bool) (*zap.Logger, func(), *errs.Error) {
	level := args.LogLevel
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
	if args.Logfile != "" {
		if info, err := os.Stat(args.Logfile); err == nil && info.IsDir() {
			return nil, nil, errs.NewMsg(core.ErrBadConfig, "log file is a directory: %s", args.Logfile)
		}
		file = &lumberjack.Logger{Filename: args.Logfile, MaxSize: 300, MaxBackups: 10, MaxAge: 30}
		writers = append(writers, zapcore.AddSync(file))
	}
	var output zapcore.WriteSyncer = zapcore.NewMultiWriteSyncer(writers...)
	var buffered *bufferedLogSyncer
	if args.BufferedLog {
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
