package engine

import (
	"cmp"
	"encoding/binary"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/strat"
)

// BatchState owns the mutable batch queue and its backtest timestamp for one trader.
type BatchState struct {
	lock    sync.Mutex
	tasks   map[string]*strat.BatchMap
	lastMS  atomic.Int64
	seed    atomic.Uint64
	hasSeed atomic.Bool
	// symOrder caches the bt_bar_order of the first valid task while a seed is pinned: 0 unknown, 1 hash, 2 symbol
	symOrder atomic.Int32
}

// BarPriority returns the neutral, reproducible priority of a symbol within one bar time:
// 64-bit FNV-1a over (seed, barMS, symbol) with a final avalanche mix. Lower value runs first.
func BarPriority(barMS int64, symbol string, seed uint64) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], seed)
	binary.LittleEndian.PutUint64(buf[8:], uint64(barMS))
	for _, c := range buf {
		h ^= uint64(c)
		h *= prime
	}
	for i := 0; i < len(symbol); i++ {
		h ^= uint64(symbol[i])
		h *= prime
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

// SetBarOrderSeed pins an explicit neutral bar-order hash seed on this BatchState.
func (s *BatchState) SetBarOrderSeed(seed uint64) {
	if s == nil {
		return
	}
	s.seed.Store(seed)
	s.hasSeed.Store(true)
	s.symOrder.Store(0)
}

// BarOrderSeed returns any explicit bar-order hash seed set on this BatchState.
func (s *BatchState) BarOrderSeed() (uint64, bool) {
	if s == nil || !s.hasSeed.Load() {
		return 0, false
	}
	return s.seed.Load(), true
}

type BatchReady struct {
	TimeFrame string
	Account   string
	MainJobs  []*strat.StratJob
	InfoJobs  map[int32]*strat.JobEnv
	Strategy  *strat.TradeStrat
}

func NewBatchState() *BatchState {
	return &BatchState{tasks: make(map[string]*strat.BatchMap)}
}

func (s *BatchState) LastBatchMS() int64 {
	if s == nil {
		return 0
	}
	return s.lastMS.Load()
}

func (s *BatchState) SetLastBatchMS(value int64) {
	if s != nil {
		s.lastMS.Store(value)
	}
}

// BatchTaskKey is the key of one instrument's task inside a batch pool; info marks a side-input task.
func BatchTaskKey(sid int32, info bool) string {
	if info {
		return strconv.FormatInt(int64(sid), 10) + "_info"
	}
	return strconv.FormatInt(int64(sid), 10) + "_main"
}

func (s *BatchState) AddTask(key, pairKey string, task *strat.JobEnv, tfMSecs, execMS int64) {
	if s == nil || key == "" || pairKey == "" || task == nil || task.Job == nil || task.Job.Strat == nil {
		return
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.tasks == nil {
		s.tasks = make(map[string]*strat.BatchMap)
	}
	tasks := s.tasks[key]
	if tasks == nil {
		tasks = &strat.BatchMap{Map: make(map[string]*strat.JobEnv), TFMSecs: tfMSecs}
		s.tasks[key] = tasks
	}
	tasks.ExecMS = execMS
	if pending := tasks.Map[pairKey]; pending != nil {
		pending.Job = task.Job
		pending.Env = task.Env
		pending.Sid = task.Sid
		pending.Symbol = task.Symbol
		pending.Data = task.Data
		return
	}
	tasks.Map[pairKey] = task
}

// TakeReady removes ready batches while locked. Callers execute BatchReady callbacks after it returns.
func (s *BatchState) TakeReady(currMS int64, deterministic bool) ([]BatchReady, int) {
	if s == nil {
		return nil, 0
	}
	s.lock.Lock()
	defer s.lock.Unlock()

	var ready []BatchReady
	waitNum := 0
	if deterministic {
		hasReady := false
		for key, tasks := range s.tasks {
			isReady, shouldWait := batchReadyStatus(key, tasks, currMS)
			if shouldWait {
				waitNum++
			}
			if isReady && hasValidBatchTask(tasks) {
				hasReady = true
			}
		}
		if !hasReady {
			return nil, waitNum
		}
		for _, key := range sortedBatchKeys(s.tasks) {
			tasks := s.tasks[key]
			item, isReady, _ := s.takeBatchReady(key, tasks, currMS, deterministic)
			if !isReady {
				continue
			}
			delete(s.tasks, key)
			ready = append(ready, item)
		}
	} else {
		for key, tasks := range s.tasks {
			item, isReady, shouldWait := s.takeBatchReady(key, tasks, currMS, deterministic)
			if shouldWait {
				waitNum++
			}
			if !isReady {
				continue
			}
			delete(s.tasks, key)
			ready = append(ready, item)
		}
	}
	return ready, waitNum
}

func batchReadyStatus(key string, tasks *strat.BatchMap, currMS int64) (bool, bool) {
	if tasks == nil {
		return false, false
	}
	if _, _, ok := batchKeyParts(key); !ok {
		return false, false
	}
	if currMS < tasks.ExecMS {
		return false, tasks.ExecMS-currMS < tasks.TFMSecs/2
	}
	return true, false
}

func batchKeyParts(key string) (int, int, bool) {
	first := strings.IndexByte(key, '_')
	if first < 0 {
		return 0, 0, false
	}
	rest := key[first+1:]
	second := strings.IndexByte(rest, '_')
	if second < 0 {
		return 0, 0, false
	}
	return first, first + 1 + second, true
}

func hasValidBatchTask(tasks *strat.BatchMap) bool {
	if tasks == nil {
		return false
	}
	for _, task := range tasks.Map {
		if isValidBatchTask(task) {
			return true
		}
	}
	return false
}

func isValidBatchTask(task *strat.JobEnv) bool {
	return task != nil && task.Job != nil && task.Job.Strat != nil
}

func (s *BatchState) takeBatchReady(key string, tasks *strat.BatchMap, currMS int64, deterministic bool) (BatchReady, bool, bool) {
	var item BatchReady
	isReady, shouldWait := batchReadyStatus(key, tasks, currMS)
	if !isReady {
		return item, false, shouldWait
	}
	if deterministic && !hasValidBatchTask(tasks) {
		return item, false, false
	}
	first, second, _ := batchKeyParts(key)
	if deterministic {
		seed, symbolOrder := s.resolveBarOrderSeed(tasks)
		var keys []string
		if symbolOrder {
			keys = sortedBatchJobKeys(tasks.Map)
		} else {
			keys = sortedBatchJobKeysWithSeed(tasks, seed)
		}
		for _, taskKey := range keys {
			addBatchTask(&item, tasks.Map[taskKey])
		}
	} else {
		for _, task := range tasks.Map {
			addBatchTask(&item, task)
		}
	}
	if item.Strategy == nil {
		return item, false, false
	}
	item.TimeFrame, item.Account = key[:first], key[first+1:second]
	if item.InfoJobs == nil {
		item.InfoJobs = make(map[int32]*strat.JobEnv)
	}
	return item, true, false
}

func addBatchTask(item *BatchReady, task *strat.JobEnv) {
	if !isValidBatchTask(task) {
		return
	}
	item.Strategy = task.Job.Strat
	if task.Env == nil && task.Data == nil {
		item.MainJobs = append(item.MainJobs, task.Job)
		return
	}
	if item.InfoJobs == nil {
		item.InfoJobs = make(map[int32]*strat.JobEnv)
	}
	item.InfoJobs[task.Sid] = task
}

func (s *BatchState) PendingCount() int {
	if s == nil {
		return 0
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	return len(s.tasks)
}

func (s *BatchState) restore(tasks map[string]*strat.BatchMap, lastMS int64) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if tasks == nil {
		tasks = make(map[string]*strat.BatchMap)
	}
	s.tasks = tasks
	s.lastMS.Store(lastMS)
}

func (s *BatchState) Reset() {
	if s == nil {
		return
	}
	s.restore(make(map[string]*strat.BatchMap), 0)
	s.seed.Store(0)
	s.hasSeed.Store(false)
	s.symOrder.Store(0)
}

// resolveBarOrderSeed returns the bar-order hash seed and whether bt_bar_order selects the ascending symbol order.
func (s *BatchState) resolveBarOrderSeed(tasks *strat.BatchMap) (uint64, bool) {
	pinned := s != nil && s.hasSeed.Load()
	if pinned {
		if c := s.symOrder.Load(); c != 0 {
			return s.seed.Load(), c == 2
		}
	}
	var seed uint64
	var symbolOrder, found bool
	if tasks != nil {
		for _, task := range tasks.Map {
			if !isValidBatchTask(task) {
				continue
			}
			job := task.Job
			if cfg := job.Strat.RuntimeConfigFor(job); cfg != nil {
				seed, symbolOrder, found = cfg.BTBarOrderSeed, cfg.BarOrderSymbol(), true
				break
			}
		}
	}
	if pinned {
		if found {
			c := int32(1)
			if symbolOrder {
				c = 2
			}
			s.symOrder.Store(c)
		}
		return s.seed.Load(), symbolOrder
	}
	return seed, symbolOrder
}

func sortedBatchKeys(tasks map[string]*strat.BatchMap) []string {
	keys := make([]string, 0, len(tasks))
	for key := range tasks {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func batchTaskBarMS(task *strat.JobEnv) int64 {
	if task == nil {
		return 0
	}
	if task.Env != nil {
		if task.Env.TimeStop > 0 {
			return task.Env.TimeStop
		}
		if task.Env.TimeStart > 0 {
			return task.Env.TimeStart
		}
	}
	if task.Job != nil {
		if task.Job.Env != nil {
			if task.Job.Env.TimeStop > 0 {
				return task.Job.Env.TimeStop
			}
			if task.Job.Env.TimeStart > 0 {
				return task.Job.Env.TimeStart
			}
		}
		if last := Of(task.Job).LastBarEndMS(); last > 0 {
			return last
		}
	}
	return 0
}

func batchBarMS(tasks *strat.BatchMap) int64 {
	if tasks == nil {
		return 0
	}
	var barMS int64
	for _, task := range tasks.Map {
		if !isValidBatchTask(task) {
			continue
		}
		if ms := batchTaskBarMS(task); ms > barMS {
			barMS = ms
		}
	}
	return barMS
}

func batchTaskSymbol(taskKey string, task *strat.JobEnv) string {
	if task != nil {
		if task.Symbol != "" {
			return task.Symbol
		}
		if task.Job != nil && task.Job.Ins != nil && task.Job.Ins.Symbol != "" {
			return task.Job.Ins.Symbol
		}
	}
	if strings.HasSuffix(taskKey, "_main") {
		return strings.TrimSuffix(taskKey, "_main")
	}
	if strings.HasSuffix(taskKey, "_info") {
		return strings.TrimSuffix(taskKey, "_info")
	}
	return taskKey
}

type batchKeyedPriority struct {
	key  string
	prio uint64
}

func sortedBatchJobKeysWithSeed(tasks *strat.BatchMap, seed uint64) []string {
	if tasks == nil {
		return nil
	}
	barMS := batchBarMS(tasks)
	if barMS <= 0 {
		return sortedBatchJobKeys(tasks.Map)
	}
	ordered := make([]batchKeyedPriority, 0, len(tasks.Map))
	for key, task := range tasks.Map {
		ordered = append(ordered, batchKeyedPriority{
			key:  key,
			prio: BarPriority(barMS, batchTaskSymbol(key, task), seed),
		})
	}
	slices.SortFunc(ordered, func(a, b batchKeyedPriority) int {
		if c := cmp.Compare(a.prio, b.prio); c != 0 {
			return c
		}
		return cmp.Compare(a.key, b.key)
	})
	keys := make([]string, len(ordered))
	for i, item := range ordered {
		keys[i] = item.key
	}
	return keys
}

func sortedBatchJobKeys(tasks map[string]*strat.JobEnv) []string {
	keys := make([]string, 0, len(tasks))
	for key := range tasks {
		keys = append(keys, key)
	}
	// the legacy order was the key `symbol_main`/`symbol_info`: symbol first, then the task kind (the key carries
	// the instrument id, which only breaks the tie between two markets listing one symbol)
	symbolOf := func(key string) string {
		if task := tasks[key]; task != nil {
			return task.Symbol
		}
		return ""
	}
	sort.Slice(keys, func(i, j int) bool {
		si, sj := symbolOf(keys[i]), symbolOf(keys[j])
		if si != sj {
			return si < sj
		}
		return keys[i] < keys[j]
	})
	return keys
}
