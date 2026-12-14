package entry

import (
	"net/http"
	"os"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// startProfilesFor starts the CPU profile (cpu.profile in the working directory) and the pprof server of the
// memory profile; the returned function stops them.
func startProfilesFor(cpuProfile, memProfile bool) (func(), *errs.Error) {
	var cleanups []func()
	if memProfile && !cpuProfile {
		server := &http.Server{Addr: ":6060", Handler: sysx.ProfileHandler()}
		goroutine.Detached("entry.startProfilesFor", func() {
			log.Info("memory profile server listening", zap.String("address", ":6060"))
			if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Error("memory profile server failed", zap.Error(err))
			}
		})
		cleanups = append(cleanups, func() { _ = server.Close() })
	}
	if cpuProfile {
		wd, err := os.Getwd()
		if err != nil {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
			return nil, errs.New(errs.CodeRunTime, err)
		}
		outPath := filepath.Join(wd, "cpu.profile")
		cleanup, profileErr := sysx.StartCpuProfileScoped(outPath, 6060)
		if profileErr != nil {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
			return nil, profileErr
		}
		cleanups = append(cleanups, cleanup)
		log.Info("CPU profile started", zap.String("path", outPath))
	}
	if len(cleanups) == 0 {
		return nil, nil
	}
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
		})
	}
	return cleanup, nil
}
