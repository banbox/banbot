package opt

import (
	"sync"

	"go.uber.org/zap"
)

type PairPicker func(r *BTResult) []string

var (
	pairPickerRegistry   = make(map[string]PairPicker)
	pairPickerRegistryMu sync.RWMutex
)

func RegisterPairPicker(name string, picker PairPicker) {
	if name == "" || picker == nil {
		panic("pair picker name and function are required")
	}
	pairPickerRegistryMu.Lock()
	pairPickerRegistry[name] = picker
	pairPickerRegistryMu.Unlock()
}

func GetPairPicker(name string) (PairPicker, bool) {
	pairPickerRegistryMu.RLock()
	picker, ok := pairPickerRegistry[name]
	pairPickerRegistryMu.RUnlock()
	return picker, ok
}

func UnregisterPairPicker(name string) {
	pairPickerRegistryMu.Lock()
	delete(pairPickerRegistry, name)
	pairPickerRegistryMu.Unlock()
}

func SnapshotPairPickers() map[string]PairPicker {
	pairPickerRegistryMu.RLock()
	result := make(map[string]PairPicker, len(pairPickerRegistry))
	for name, picker := range pairPickerRegistry {
		result[name] = picker
	}
	pairPickerRegistryMu.RUnlock()
	return result
}

func selectPairs(r *BTResult, name string) []string {
	fn, ok := GetPairPicker(name)
	if !ok {
		r.logger().Warn("PairPickers not found", zap.String("name", name))
		return nil
	}
	return fn(r)
}
