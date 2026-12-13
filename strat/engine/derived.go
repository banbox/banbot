package engine

import (
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
)

func (s *State) removeDerivedJob(account string, job *strat.StratJob) {
	if !Of(job).Eng().HasDerivedSubscriptions() {
		return
	}
	lockInfoJobsWrite(s)
	defer unlockInfoJobsWrite(s)
	for key, jobs := range s.accInfoJobs[account] {
		if !strings.HasPrefix(key, orm.SeriesSourceDerived+":") && !Of(job).Eng().HiddenDataSub(key) {
			continue
		}
		for name, registered := range jobs {
			if registered == job {
				delete(jobs, name)
			}
		}
		if len(jobs) == 0 {
			delete(s.accInfoJobs[account], key)
		}
	}
}

// ConfigureDerivedJob registers resolved derived streams for an externally bound job.
func (s *State) ConfigureDerivedJob(account string, job *strat.StratJob, subs []*strat.DataSub) error {
	lockInfoJobsWrite(s)
	defer unlockInfoJobsWrite(s)
	any, err := Of(job).Eng().SetDerived(subs)
	if err != nil || !any {
		return err
	}
	s.derivedDirty.Store(true)
	infos := s.infoJobsLocked(account)
	jobKey := Of(job).JobKey()
	for _, sub := range Of(job).Eng().DerivedSubs() {
		key := sub.Stream.String()
		if infos[key] == nil {
			infos[key] = make(map[strat.JobKey]*strat.StratJob)
		}
		infos[key][jobKey] = job
	}
	return nil
}

func (s *State) DerivedSubscriptions() *strat.DerivedRegistry {
	if s == nil {
		return nil
	}
	if s.derivedDirty.Load() {
		s.infoJobsMu.Lock()
		s.rebuildDerivedRegistryLocked()
		s.infoJobsMu.Unlock()
	}
	return s.derivedRegistry.Load()
}

func (s *State) rebuildDerivedRegistryLocked() {
	if !s.derivedDirty.Load() {
		return
	}
	registry := &strat.DerivedRegistry{}
	bySID := make(map[int32]int)
	for _, account := range sortedMapKeys(s.accInfoJobs) {
		for key, jobs := range s.accInfoJobs[account] {
			if !strings.HasPrefix(key, orm.SeriesSourceDerived+":") {
				continue
			}
			for name := range orderedJobKeys(s, jobs, true) {
				job := jobs[name]
				for _, sub := range Of(job).Eng().DerivedSubs() {
					if sub.Stream.String() != key {
						continue
					}
					i, ok := bySID[sub.Stream.SID]
					if !ok {
						i = len(registry.Streams)
						bySID[sub.Stream.SID] = i
						registry.Streams = append(registry.Streams, strat.DerivedRegistration{Sub: sub})
					} else if registry.Streams[i].Sub.ID != sub.ID {
						registry.Collision = fmt.Sprintf("derived SID %d collides for %s and %s", sub.Stream.SID, registry.Streams[i].Sub.ID, sub.ID)
						continue
					}
					items := &registry.Streams[i].Consumers
					consumer := strat.DerivedConsumer{Account: account, Job: job}
					if len(*items) == 0 || (*items)[len(*items)-1] != consumer {
						*items = append(*items, consumer)
					}
				}
			}
		}
	}
	if len(registry.Streams) == 0 {
		registry = nil
	} else {
		sort.Slice(registry.Streams, func(i, j int) bool { return registry.Streams[i].Sub.ID < registry.Streams[j].Sub.ID })
	}
	s.derivedRegistry.Store(registry)
	s.derivedDirty.Store(false)
}
