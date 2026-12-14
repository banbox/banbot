package readmodel

import (
	"fmt"
	"sync"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// ProfileView is the read-only default layer of an embedded rule profile: its description, time zone and the
// trading mode of each session kind. Rule layers of the profile may refine rules per instrument; this is the
// profile default. The clock times of the sessions are not in the profile, they come from the calendar
// (CalendarInfo.Schedule, CalendarDay.Sessions).
type ProfileView struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Timezone    string          `json:"timezone"`
	Sessions    []SessionPolicy `json:"sessions"` // "default" first, then by kind
}

// SessionPolicy is the trading mode of one session kind under a profile.
type SessionPolicy struct {
	Kind string `json:"kind"` // default open_auc close_auc regular ...; "default" covers every unlisted kind
	Mode string `json:"mode"` // continuous auction closed
}

var embeddedProfiles = sync.OnceValues(profile.NewResolver)

// ProfileOf describes the embedded rule profile name. The error is the failure to load the embedded profiles;
// an unknown name is (nil, nil).
func ProfileOf(name string) (*ProfileView, error) {
	r, err := embeddedProfiles()
	if err != nil {
		return nil, fmt.Errorf("readmodel: load rule profiles: %w", err)
	}
	return profileView(r, name), nil
}

func profileView(r *rule.Resolver, name string) *ProfileView {
	info, ok := r.Profile(name)
	if !ok {
		return nil
	}
	v := &ProfileView{Name: info.Name, Description: info.Desc, Timezone: info.Timezone, Sessions: make([]SessionPolicy, 0, len(info.Sessions))}
	for _, s := range info.Sessions {
		v.Sessions = append(v.Sessions, SessionPolicy{Kind: s.Kind, Mode: s.Mode})
	}
	return v
}
