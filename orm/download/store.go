package download

import "github.com/banbox/banbot/orm/storage"

// Store is the download view of a Queries handle: the methods of this package's domain.
type Store struct{ *storage.Queries }

// On wraps h in the download view.
func On(h *storage.Queries) Store { return Store{h} }
