package strat

import (
	"maps"
	"slices"
)

import ta "github.com/banbox/banta"

// jobRegistrySnapshot contains maps that are never mutated after publication.
// StratJob and TradeStrat pointers are intentionally borrowed: their own
// execution state follows the existing strategy lifecycle contract.
type jobRegistrySnapshot struct {
	jobs       map[string]map[EnvKey]map[string]*StratJob
	pairStrats map[int32]map[string]*TradeStrat
}

type infoJobRegistrySnapshot map[string]map[string]map[JobKey]*StratJob

func cloneJobRegistrySnapshot(s *State) *jobRegistrySnapshot {
	result := &jobRegistrySnapshot{
		jobs:       make(map[string]map[EnvKey]map[string]*StratJob, len(s.accJobs)),
		pairStrats: make(map[int32]map[string]*TradeStrat, len(s.pairStrats)),
	}
	for account, accountJobs := range s.accJobs {
		byEnv := make(map[EnvKey]map[string]*StratJob, len(accountJobs))
		for envKey, jobs := range accountJobs {
			byEnv[envKey] = maps.Clone(jobs)
		}
		result.jobs[account] = byEnv
	}
	for pair, strategies := range s.pairStrats {
		result.pairStrats[pair] = maps.Clone(strategies)
	}
	return result
}

func cloneInfoJobRegistrySnapshot(s *State) infoJobRegistrySnapshot {
	result := make(infoJobRegistrySnapshot, len(s.accInfoJobs))
	for account, accountJobs := range s.accInfoJobs {
		bySubKey := make(map[string]map[JobKey]*StratJob, len(accountJobs))
		for subKey, jobs := range accountJobs {
			bySubKey[subKey] = maps.Clone(jobs)
		}
		result[account] = bySubKey
	}
	return result
}

// registrySnapshot returns a stable primary-job view. A write marks the view
// dirty, and the first reader after that write performs the one required copy
// while holding the write lock. Normal bar reads only take a read lock and
// return the published maps without allocation.
func (s *State) registrySnapshot() *jobRegistrySnapshot {
	if s == nil {
		return nil
	}
	s.jobsMu.RLock()
	snapshot := s.jobsSnapshot
	dirty := s.jobsSnapshotDirty.Load()
	s.jobsMu.RUnlock()
	if snapshot != nil && !dirty {
		return snapshot
	}
	s.jobsMu.Lock()
	if s.jobsSnapshot == nil || s.jobsSnapshotDirty.Load() {
		s.jobsSnapshot = cloneJobRegistrySnapshot(s)
		s.jobsSnapshotDirty.Store(false)
	}
	snapshot = s.jobsSnapshot
	s.jobsMu.Unlock()
	return snapshot
}

// infoRegistrySnapshot is the side-input counterpart to registrySnapshot.
// Side-input registration has its own lock because it is rebuilt independently
// from primary jobs during data subscription refresh.
func (s *State) infoRegistrySnapshot() infoJobRegistrySnapshot {
	if s == nil {
		return nil
	}
	s.infoJobsMu.RLock()
	snapshot := s.infoSnapshot
	dirty := s.infoSnapshotDirty.Load()
	s.infoJobsMu.RUnlock()
	if snapshot != nil && !dirty {
		return *snapshot
	}
	s.infoJobsMu.Lock()
	if s.infoSnapshot == nil || s.infoSnapshotDirty.Load() {
		snapshot := cloneInfoJobRegistrySnapshot(s)
		s.infoSnapshot = &snapshot
		s.infoSnapshotDirty.Store(false)
	}
	snapshot = s.infoSnapshot
	s.infoJobsMu.Unlock()
	return *snapshot
}

// CollectJobs returns a low-frequency snapshot of all jobs owned by this
// strategy state. Callers use the returned slice for lifecycle dispatch; the
// job objects remain state-owned and are not copied.
func (s *State) CollectJobs() []*StratJob {
	if s == nil {
		return nil
	}
	snapshot := s.registrySnapshot()
	if snapshot == nil {
		return nil
	}
	accounts := sortedMapKeys(snapshot.jobs)
	jobs := make([]*StratJob, 0)
	seen := make(map[*StratJob]struct{})
	for _, account := range accounts {
		accountJobs := snapshot.jobs[account]
		envKeys := sortedEnvKeys(s, accountJobs)
		for _, envKey := range envKeys {
			envJobs := accountJobs[envKey]
			jobKeys := sortedMapKeys(envJobs)
			for _, jobKey := range jobKeys {
				job := envJobs[jobKey]
				if job == nil {
					continue
				}
				if _, ok := seen[job]; ok {
					continue
				}
				seen[job] = struct{}{}
				jobs = append(jobs, job)
			}
		}
	}
	return jobs
}

func mapKeys[V any](items map[string]V) []string {
	keys := make([]string, 0, len(items))
	for key := range items {
		keys = append(keys, key)
	}
	return keys
}

func sortedMapKeys[V any](items map[string]V) []string {
	keys := mapKeys(items)
	slices.Sort(keys)
	return keys
}

// jobsLocked requires the primary registry write lock.
func (s *State) jobsLocked(account string) map[EnvKey]map[string]*StratJob {
	if s == nil {
		return nil
	}
	jobs := s.accJobs[account]
	if jobs == nil {
		jobs = make(map[EnvKey]map[string]*StratJob)
		s.accJobs[account] = jobs
	}
	// Construction helpers populate the returned map directly. Marking the
	// registry dirty keeps the next published snapshot correct without forcing
	// those callers through a generic mutation API.
	s.jobsSnapshotDirty.Store(true)
	return jobs
}

// LookupJob returns a job from the state registry under the same read lock
// used by pair rotation. The returned job remains owned by the state; callers
// must not retain it past the operation that already coordinates its lifetime.
func (s *State) LookupJob(account string, key EnvKey, strategy string) *StratJob {
	if s == nil {
		return nil
	}
	lockJobsReadForState(s)
	defer unlockJobsReadForState(s)
	accountJobs := s.accJobs[account]
	if accountJobs == nil {
		return nil
	}
	strategyJobs := accountJobs[key]
	if strategyJobs == nil {
		return nil
	}
	return strategyJobs[strategy]
}

// JobMap returns a copy of the jobs for one environment. Use JobMapView on
// the event path when a read-only borrowed view is sufficient.
func (s *State) JobMap(account string, key EnvKey) map[string]*StratJob {
	jobs := s.JobMapView(account, key)
	return maps.Clone(jobs)
}

// JobMapView returns the published immutable jobs for one environment. The
// returned map must be treated as read-only and only retained for the current
// operation; a later pair rotation publishes a different map.
func (s *State) JobMapView(account string, key EnvKey) map[string]*StratJob {
	if s == nil {
		return nil
	}
	snapshot := s.registrySnapshot()
	accountJobs := snapshot.jobs[account]
	if accountJobs == nil {
		return nil
	}
	jobs := accountJobs[key]
	return jobs
}

// JobMaps returns copied primary job maps for one account. Use JobMapsView for
// low-allocation read-only traversal.
func (s *State) JobMaps(account string) map[EnvKey]map[string]*StratJob {
	view := s.JobMapsView(account)
	if view == nil {
		return nil
	}
	result := make(map[EnvKey]map[string]*StratJob, len(view))
	for key, jobs := range view {
		result[key] = maps.Clone(jobs)
	}
	return result
}

// JobMapsView returns the published immutable primary job maps for one
// account. Callers must treat both map levels as read-only.
func (s *State) JobMapsView(account string) map[EnvKey]map[string]*StratJob {
	if s == nil {
		return nil
	}
	snapshot := s.registrySnapshot()
	accountJobs := snapshot.jobs[account]
	if accountJobs == nil {
		return nil
	}
	return accountJobs
}

// InfoJobMap returns copied side-input job maps for one account. Use
// InfoJobMapView on the event path when a read-only borrowed view is enough.
func (s *State) InfoJobMap(account string) map[string]map[JobKey]*StratJob {
	view := s.InfoJobMapView(account)
	if view == nil {
		return nil
	}
	result := make(map[string]map[JobKey]*StratJob, len(view))
	for key, jobs := range view {
		result[key] = maps.Clone(jobs)
	}
	return result
}

// InfoJobMapView returns the published immutable side-input job maps for one
// account. Side-input registration has its own snapshot publication lock;
// callers must treat both map levels as read-only.
func (s *State) InfoJobMapView(account string) map[string]map[JobKey]*StratJob {
	if s == nil {
		return nil
	}
	return s.infoRegistrySnapshot()[account]
}

// Accounts returns a stable snapshot of account names in the primary job
// registry. It is intended for callback registration and other low-frequency
// lifecycle work.
func (s *State) Accounts() []string {
	if s == nil {
		return nil
	}
	return sortedMapKeys(s.registrySnapshot().jobs)
}

// PairStrategies returns copied strategy maps indexed by pair. Use
// PairStrategiesView for low-allocation read-only traversal.
func (s *State) PairStrategies() map[int32]map[string]*TradeStrat {
	view := s.PairStrategiesView()
	if view == nil {
		return nil
	}
	result := make(map[int32]map[string]*TradeStrat, len(view))
	for sid, strategies := range view {
		result[sid] = maps.Clone(strategies)
	}
	return result
}

// PairStrategiesView returns the published immutable strategy maps indexed by
// pair. Callers must treat both map levels as read-only.
func (s *State) PairStrategiesView() map[int32]map[string]*TradeStrat {
	if s == nil {
		return nil
	}
	return s.registrySnapshot().pairStrats
}

// infoJobsLocked requires the side-input registry write lock.
func (s *State) infoJobsLocked(account string) map[string]map[JobKey]*StratJob {
	if s == nil {
		return nil
	}
	jobs := s.accInfoJobs[account]
	if jobs == nil {
		jobs = make(map[string]map[JobKey]*StratJob)
		s.accInfoJobs[account] = jobs
	}
	s.infoSnapshotDirty.Store(true)
	s.infoJobsVer.Add(1)
	return jobs
}

// Env returns one primary strategy environment.
func (s *State) Env(key EnvKey) (*ta.BarEnv, bool) {
	if s == nil {
		return nil, false
	}
	s.envMu.RLock()
	env, ok := s.envs[key]
	s.envMu.RUnlock()
	return env, ok
}

// SetEnv publishes one primary strategy environment.
func (s *State) SetEnv(key EnvKey, env *ta.BarEnv) {
	if s == nil {
		return
	}
	s.envMu.Lock()
	if s.envs == nil {
		s.envs = make(map[EnvKey]*ta.BarEnv)
	}
	s.envs[key] = env
	s.envMu.Unlock()
}

// DeleteEnv removes one primary strategy environment.
func (s *State) DeleteEnv(key EnvKey) {
	if s == nil {
		return
	}
	s.envMu.Lock()
	delete(s.envs, key)
	s.envMu.Unlock()
}

// EnvKeys returns a stable list for low-frequency registry cleanup.
func (s *State) EnvKeys() []EnvKey {
	if s == nil {
		return nil
	}
	s.envMu.RLock()
	keys := make([]EnvKey, 0, len(s.envs))
	for key := range s.envs {
		keys = append(keys, key)
	}
	s.envMu.RUnlock()
	return keys
}

// Version returns a strategy version from this runtime's registry.
func (s *State) Version(name string) (int, bool) {
	if s == nil {
		return 0, false
	}
	// Strategy reload publishes Versions under jobsMu. Use the same read lock
	// here so an order callback cannot race a reload while resolving the
	// version to persist on a newly created order.
	lockJobsReadForState(s)
	defer unlockJobsReadForState(s)
	version, ok := s.versions[name]
	return version, ok
}

// SetVersion publishes one strategy version. Loading code that already holds
// the registry write lock updates the private map directly to avoid recursive
// locking; other low-frequency callers should use this method.
func (s *State) SetVersion(name string, version int) {
	if s == nil || name == "" {
		return
	}
	lockJobsWriteForState(s)
	if s.versions == nil {
		s.versions = make(map[string]int)
	}
	s.versions[name] = version
	unlockJobsWriteForState(s)
}

// VersionsSnapshot returns an independent version registry for low-frequency
// callers such as status APIs. Strategy reload updates the registry under
// jobsMu, so the snapshot cannot race publication or expose mutable state.
func (s *State) VersionsSnapshot() map[string]int {
	if s == nil {
		return nil
	}
	lockJobsReadForState(s)
	versions := maps.Clone(s.versions)
	unlockJobsReadForState(s)
	return versions
}

// JobKeys returns a snapshot of the job keys for one account. It is intended
// for low-frequency refresh logic; bar processing should index Jobs directly.
func (s *State) JobKeys(account string) map[EnvKey]map[string]bool {
	if s == nil {
		return nil
	}
	jobs := s.JobMapsView(account)
	result := make(map[EnvKey]map[string]bool, len(jobs))
	for key, strategyJobs := range jobs {
		ids := make(map[string]bool, len(strategyJobs))
		for strategyID := range strategyJobs {
			ids[strategyID] = true
		}
		result[key] = ids
	}
	return result
}

// JobKeysAll returns one low-frequency snapshot across every account. It is
// used by pair-rotation bookkeeping; bar processing should keep using Jobs.
func (s *State) JobKeysAll() map[EnvKey]map[string]bool {
	if s == nil {
		return nil
	}
	snapshot := s.registrySnapshot()
	result := make(map[EnvKey]map[string]bool)
	for _, jobs := range snapshot.jobs {
		for key, strategyJobs := range jobs {
			ids := result[key]
			if ids == nil {
				ids = make(map[string]bool, len(strategyJobs))
				result[key] = ids
			}
			for strategyID := range strategyJobs {
				ids[strategyID] = true
			}
		}
	}
	return result
}

// EnsureAccount creates empty registries before loading this account's jobs.
func (s *State) EnsureAccount(account string) {
	lockJobsWriteForState(s)
	s.jobsLocked(account)
	unlockJobsWriteForState(s)
	lockInfoJobsWrite(s)
	s.infoJobsLocked(account)
	unlockInfoJobsWrite(s)
}

// SetJobMap publishes an owned copy of one environment's job membership.
// Job execution state remains owned by the strategy event lifecycle.
func (s *State) SetJobMap(account string, key EnvKey, jobs map[string]*StratJob) {
	lockJobsWriteForState(s)
	s.jobsLocked(account)[key] = maps.Clone(jobs)
	unlockJobsWriteForState(s)
}

// SetWsSubJobs replaces the websocket subscription membership with an owned
// copy. Registries built from this state observe it on their next Refresh.
func (s *State) SetWsSubJobs(jobs map[string]map[int32]map[*StratJob]bool) {
	if s == nil {
		return
	}
	owned := make(map[string]map[int32]map[*StratJob]bool, len(jobs))
	for msgType, pairMap := range jobs {
		pairs := make(map[int32]map[*StratJob]bool, len(pairMap))
		for pair, jobMap := range pairMap {
			pairs[pair] = maps.Clone(jobMap)
		}
		owned[msgType] = pairs
	}
	lockJobsWriteForState(s)
	s.wsSubJobs = owned
	unlockJobsWriteForState(s)
}

// SetInfoJobMap publishes one side-input subscription's job membership. Each job is keyed by its strategy and
// instrument (JobKey), so one strategy running the same symbol in two markets keeps two side inputs.
func (s *State) SetInfoJobMap(account, subscription string, jobs ...*StratJob) {
	members := make(map[JobKey]*StratJob, len(jobs))
	for _, job := range jobs {
		if job == nil {
			continue
		}
		members[job.JobKey()] = job
	}
	lockInfoJobsWrite(s)
	s.infoJobsLocked(account)[subscription] = members
	unlockInfoJobsWrite(s)
}
