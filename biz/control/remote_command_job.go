package control

import (
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type RemoteJobID struct {
	// Pair is the symbol (`label@symbol` names the market when several markets list it); Sid, when set, is the
	// instrument id and wins over Pair.
	Pair     string `json:"pair"`
	Sid      int32  `json:"sid,omitempty"`
	TF       string `json:"tf"`
	Strategy string `json:"strategy"`
}

type RemoteJobParam struct {
	Name    string  `json:"name"`
	Value   float64 `json:"value"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
	Integer bool    `json:"integer"`
}

type RemoteJobControl struct {
	RemoteJobID
	Enabled   bool             `json:"enabled"`
	CanToggle bool             `json:"can_toggle"`
	CanEdit   bool             `json:"can_edit"`
	Params    []RemoteJobParam `json:"params"`
}

type remoteJobKey struct {
	account string
	id      RemoteJobID
}

type remoteJobState struct {
	Mu     sync.Mutex
	job    *strat.StratJob
	paused bool
	long   int
	short  int
	params map[string]float64
}

func (s *RemoteCommandService) remoteOrderManager(account string) (accountpkg.IOrderMgr, *errs.Error) {
	mgr := biz.GetOdMgr(s.Deps.Trading, account)
	if mgr == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "robot is read-only: no order manager for account %s", account)
	}
	return mgr, nil
}

func (s *RemoteCommandService) CanOperate(account string) bool {
	_, err := s.remoteOrderManager(account)
	return err == nil && s.checkAccount(account) == nil
}

func (s *RemoteCommandService) remoteJobs(account string) map[strat.EnvKey]map[string]*strat.StratJob {
	if s.Deps.Strategies == nil {
		return nil
	}
	return s.Deps.Strategies.JobMapsView(account)
}

func (s *RemoteCommandService) remoteJob(account string, id RemoteJobID) *strat.StratJob {
	sid := id.Sid
	if sid == 0 {
		if s.Deps.Symbols == nil {
			return nil
		}
		// Lookup splits a `label@symbol` pair name itself; passing an empty market would filter everything out
		ins, err := s.Deps.Symbols.Lookup(id.Pair)
		if err != nil || ins == nil {
			return nil
		}
		sid = ins.ID
	}
	job := s.remoteJobs(account)[strat.EnvKey{Sid: sid, TF: id.TF}][id.Strategy]
	if job == nil || job.Strat == nil || job.Ins == nil || job.TimeFrame != id.TF || job.Ins.ID != sid {
		return nil
	}
	return job
}

func (s *RemoteCommandService) JobControlState(account string, id RemoteJobID, job *strat.StratJob) *remoteJobState {
	s.jobsMu.Lock()
	defer s.jobsMu.Unlock()
	// one state per task, however the caller named it (the dashboard sends no instrument id, listings do)
	if job.Ins != nil {
		id.Sid, id.Pair = job.Ins.ID, job.Ins.Symbol
	}
	key := remoteJobKey{account, id}
	state := s.jobs[key]
	if state == nil || state.job != job {
		state = &remoteJobState{job: job}
		s.jobs[key] = state
	}
	return state
}

func (s *RemoteCommandService) lockRemoteJob(cmd RemoteCommand, job *strat.StratJob) (*remoteJobState, *errs.Error) {
	state := s.JobControlState(cmd.Account, cmd.Job, job)
	if err := cmd.Approval.LockBoundary(&state.Mu); err != nil {
		return nil, err
	}
	if state.paused || s.remoteJob(cmd.Account, cmd.Job) != job {
		state.Mu.Unlock()
		return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task is paused or no longer active")
	}
	return state, nil
}

func remoteJobParams(job *strat.StratJob, overrides map[string]float64) []RemoteJobParam {
	params := make([]RemoteJobParam, 0)
	policy := job.Strat.Policy
	if policy == nil {
		return params
	}
	for _, def := range policy.HyperParams() {
		minimum, maximum := def.Min, def.Max
		if def.IsInt {
			minimum, maximum = math.Ceil(minimum), math.Floor(maximum)
		}
		value := policy.Param(def.Name, def.Mean)
		if v, ok := overrides[def.Name]; ok {
			value = v
		}
		params = append(params, RemoteJobParam{def.Name, value, minimum, maximum, def.IsInt})
	}
	slices.SortFunc(params, func(a, b RemoteJobParam) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	return params
}

func (s *RemoteCommandService) JobControls(account string) []RemoteJobControl {
	controls := make([]RemoteJobControl, 0)
	for _, jobs := range s.remoteJobs(account) {
		for name, job := range jobs {
			if job == nil || job.Ins == nil || job.Strat == nil {
				continue
			}
			id := RemoteJobID{Pair: job.Ins.Symbol, Sid: job.Ins.ID, TF: job.TimeFrame, Strategy: name}
			state := s.JobControlState(account, id, job)
			state.Mu.Lock()
			snap := engine.Of(job).ExecutionSnapshot()
			enabled := !state.paused && (snap.MaxOpenLong >= 0 || snap.MaxOpenShort >= 0) && !snap.PairRemovalPending
			params := remoteJobParams(job, state.params)
			controls = append(controls, RemoteJobControl{
				RemoteJobID: id, Enabled: enabled, CanToggle: enabled || state.paused && !snap.PairRemovalPending,
				CanEdit: job.Strat.OnPostApi != nil && len(params) > 0, Params: params,
			})
			state.Mu.Unlock()
		}
	}
	return controls
}

func (s *RemoteCommandService) runJobControl(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if _, err := s.remoteOrderManager(cmd.Account); err != nil {
		return nil, err
	}
	job := s.remoteJob(cmd.Account, cmd.Job)
	if job == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task is not available")
	}
	state := s.JobControlState(cmd.Account, cmd.Job, job)
	if err := cmd.Approval.LockBoundary(&state.Mu); err != nil {
		return nil, err
	}
	defer state.Mu.Unlock()
	if s.remoteJob(cmd.Account, cmd.Job) != job || engine.Of(job).PairRemovalPending() {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task is no longer active")
	}
	if cmd.Action == RemoteActionSetJobParams {
		if err := s.applyRemoteJobParams(cmd, state); err != nil {
			return nil, err
		}
		return &RemoteCommandResult{}, nil
	}
	if cmd.Approval != nil {
		if err := s.checkMCPJobBoundary(cmd, state, 0); err != nil {
			return nil, err
		}
	}
	if cmd.Enable && state.paused {
		engine.Of(job).SetOpenLimits(state.long, state.short)
		state.paused = false
	} else if !cmd.Enable && !state.paused {
		snap := engine.Of(job).ExecutionSnapshot()
		if snap.MaxOpenLong < 0 && snap.MaxOpenShort < 0 {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task is disabled by its runtime policy")
		}
		state.long, state.short, state.paused = snap.MaxOpenLong, snap.MaxOpenShort, true
		engine.Of(job).SetOpenLimits(-1, -1)
	} else if cmd.Enable {
		snap := engine.Of(job).ExecutionSnapshot()
		if snap.MaxOpenLong < 0 && snap.MaxOpenShort < 0 {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task is disabled by its runtime policy")
		}
	}
	return &RemoteCommandResult{}, nil
}

func (s *RemoteCommandService) applyRemoteJobParams(cmd RemoteCommand, state *remoteJobState) *errs.Error {
	job := state.job
	callback := job.Strat.OnPostApi
	if callback == nil {
		return errs.NewMsg(errs.CodeParamInvalid, "strategy does not support live parameter updates")
	}
	if len(cmd.Params) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "at least one parameter is required")
	}
	defs := make(map[string]RemoteJobParam)
	for _, param := range remoteJobParams(job, state.params) {
		defs[param.Name] = param
	}
	for name, value := range cmd.Params {
		def, ok := defs[name]
		if !ok || !remoteFinite(value) || value < def.Min || value > def.Max || def.Integer && value != math.Trunc(value) {
			return errs.NewMsg(errs.CodeParamInvalid, "invalid value for strategy parameter %q", name)
		}
	}
	scope := map[string]map[string]*strat.StratJob{cmd.Account: {job.Ins.Symbol + "_" + job.TimeFrame: job}}
	payload := map[string]any{
		"action": RemoteActionSetJobParams, "params": maps.Clone(cmd.Params),
		"applied": false,
	}
	if cmd.Approval != nil {
		if err := s.checkMCPJobBoundary(cmd, state, 0); err != nil {
			return err
		}
	}
	if err := callback(&strat.ApiCaller{User: cmd.Actor}, payload, scope); err != nil {
		return errs.NewMsg(errs.CodeParamInvalid, "strategy rejected live parameters: %v", err)
	}
	if payload["applied"] != true {
		return errs.NewMsg(errs.CodeParamInvalid, "strategy did not acknowledge live parameter updates")
	}
	if state.params == nil {
		state.params = make(map[string]float64)
	}
	maps.Copy(state.params, cmd.Params)
	return nil
}
