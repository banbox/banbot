package calendarstore

import "github.com/banbox/banbot/orm/storage"

// Store is the calendarstore view of a Queries handle: the methods of this package's domain.
type Store struct{ *storage.Queries }

// On wraps h in the calendarstore view.
func On(h *storage.Queries) Store { return Store{h} }
