package scriptrun

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/gofiber/fiber/v2"
)

// FromScript turns a script tool run request into a task Request: the source comes from the request or the
// environment's store, compiled with the environment's engine, capped by its capability ceiling.
func FromScript(ctx context.Context, env *scriptmcp.Env, req scriptmcp.RunRequest) (Request, error) {
	if env == nil {
		return Request{}, fiber.NewError(fiber.StatusServiceUnavailable, "script environment is unavailable")
	}
	var engine scriptmcp.Engine = env.Engine
	if engine == nil {
		engine = scriptmcp.DefaultEngine()
	}
	source, name := req.Source, req.Name
	if source == "" {
		if name == "" || env.Store == nil {
			return Request{}, fiber.NewError(fiber.StatusBadRequest, "provide script source or a stored script name")
		}
		v, err := env.Store.Get(ctx, name, req.Version)
		if err != nil {
			return Request{}, fiber.NewError(fiber.StatusNotFound, "script not found: "+fail.Bounded(err.Error()))
		}
		source = v.Source
		if req.Hash != "" && req.Hash != v.Hash {
			return Request{}, fiber.NewError(fiber.StatusConflict, "stored script hash differs from the pinned hash")
		}
	}
	if name == "" {
		name = "adhoc"
	}
	prog, err := engine.Compile(name, source, script.Slot(req.Slot))
	if err != nil {
		return Request{}, err
	}
	if req.Hash != "" && req.Source != "" && req.Hash != prog.Hash {
		return Request{}, fiber.NewError(fiber.StatusConflict, "script hash differs from the pinned hash")
	}
	granted := env.Ceiling
	if granted == nil {
		granted = []script.Capability{script.CapDataRead, script.CapQuery}
	}
	asOf := req.AsOfMS
	if asOf <= 0 {
		asOf = time.Now().UnixMilli()
		if env.Now != nil {
			asOf = env.Now().UnixMilli()
		}
	}
	key := req.IdempotencyKey
	if key == "" {
		key = fmt.Sprintf("auto-%d", time.Now().UnixNano())
	}
	return Request{Key: key, Program: prog, Params: req.Params, Input: req.Input, AsOfMS: asOf,
		Granted: granted, Providers: env.Providers}, nil
}

// DefaultProviders are the read-only providers of script runs: data reads when the host has a data runtime,
// and a Querier that reports orders/positions/balance as unavailable.
func DefaultProviders(rt *data.RuntimeDeps, maxRows int) script.Providers {
	var p script.Providers
	if rt != nil {
		p.Data = hosts.NewDataReader(hosts.DataDeps{Runtime: rt}, hosts.DataOptions{MaxTotalRows: maxRows})
	}
	p.Query = hosts.NewQuerier(hosts.QueryDeps{})
	return p
}

// NewEnv is the file-backed script environment under <dataDir>/scripts of a research host, taken from the owner's
// script set (a private one when nil); nil without a data directory. Task submission and providers are those of the host's runner.
func NewEnv(dataDir string, scripts *script.SharedSet, submit scriptmcp.TaskSubmitter, providers func(maxRows int) script.Providers) *scriptmcp.Env {
	if dataDir == "" {
		return nil
	}
	if scripts == nil {
		scripts = script.NewSharedSet()
	}
	store, reg, _ := scripts.Get(config.ResolveScriptDir(dataDir))
	backend := scriptmcp.NewBackend(store, reg)
	return &scriptmcp.Env{Kind: "dev", Store: backend, Registry: backend, DryRunEnv: true, TaskSubmitter: submit,
		Providers: func(context.Context) script.Providers { return providers(0) }}
}

// Admission admits runs while the owner is not stopped; mu serializes it against the owner's stop and wg
// counts the runs in flight.
func Admission(mu sync.Locker, stopped *atomic.Bool, wg *sync.WaitGroup) func() (func(), error) {
	return func() (func(), error) {
		mu.Lock()
		defer mu.Unlock()
		if stopped.Load() {
			return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
		}
		wg.Add(1)
		return wg.Done, nil
	}
}
