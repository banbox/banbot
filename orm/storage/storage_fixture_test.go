package storage

import (
	"github.com/banbox/banbot/orm/qdbx"
)

// withMemIntents stores table swap intents in memory instead of files below the lease root.
func withMemIntents(store qdbx.IntentStore) StorageOption {
	return WithStorageOptions(func(o *StorageOptions) { o.Hooks.Intents = store })
}
