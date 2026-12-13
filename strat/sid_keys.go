package strat

import (
	"github.com/banbox/banbot/orm"
	ta "github.com/banbox/banta"
)

// EnvKey identifies one data view of one instrument: the key of the BarEnv and job registries. Sid is the
// instrument (orm.Instrument.ID); one symbol listed by two markets is two sids with separate views and jobs.
type EnvKey struct {
	Sid int32
	TF  string
}

// Key returns the EnvKey of an instrument and timeframe.
func Key(ins *orm.Instrument, tf string) EnvKey {
	if ins == nil {
		return EnvKey{TF: tf}
	}
	return EnvKey{Sid: ins.ID, TF: tf}
}

// JobKey is the key of a side-input job inside one subscription: the strategy, the instrument it runs and its
// primary timeframe (one reference stream can feed jobs of a strategy at several timeframes).
type JobKey struct {
	Strat string
	Sid   int32
	TF    string
}

// JobKey returns the key of the job inside a side-input subscription.
func (j *StratJob) JobKey() JobKey {
	key := JobKey{}
	if j == nil {
		return key
	}
	if j.Strat != nil {
		key.Strat = j.Strat.Name
	}
	if j.Ins != nil {
		key.Sid = j.Ins.ID
	}
	key.TF = j.TimeFrame
	return key
}

// EnvSid returns the instrument id a BarEnv was created for (0 when it carries none).
func EnvSid(env *ta.BarEnv) int32 {
	if env == nil {
		return 0
	}
	if v, ok := env.Data.Load("sid"); ok {
		if sid, ok := v.(int64); ok {
			return int32(sid)
		}
	}
	return 0
}
