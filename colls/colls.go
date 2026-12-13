package colls

import (
	"cmp"
	"iter"
	"maps"
	"slices"
	"sync"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/errs"
)

func KeysOfMap[M ~map[K]V, K comparable, V any](m M) []K {
	r := make([]K, 0, len(m))
	for k := range m {
		r = append(r, k)
	}
	return r
}

func MapKeys[M ~map[K]V, K cmp.Ordered, V any](m M, sorted bool) iter.Seq[K] {
	if sorted {
		keys := KeysOfMap(m)
		slices.Sort(keys)
		return slices.Values(keys)
	}
	return maps.Keys(m)
}

func ValsOfMap[M ~map[K]V, K comparable, V any](m M) []V {
	r := make([]V, 0, len(m))
	for _, v := range m {
		r = append(r, v)
	}
	return r
}

func CutMap[M ~map[K]V, K comparable, V any](m M, keys ...K) M {
	r := make(M)
	for _, k := range keys {
		if v, ok := m[k]; ok {
			r[k] = v
		}
	}
	return r
}

func UnionArr[T comparable](arrs ...[]T) []T {
	hit := make(map[T]struct{})
	result := make([]T, 0, len(hit))
	for _, arr := range arrs {
		for _, text := range arr {
			if _, ok := hit[text]; !ok {
				result = append(result, text)
				hit[text] = struct{}{}
			}
		}
	}
	return result
}

func GetAddsRemoves[T comparable](news, olds []T) ([]T, []T) {
	oldMap := make(map[T]bool)
	for _, v := range olds {
		oldMap[v] = true
	}
	var adds []T
	for _, v := range news {
		if _, ok := oldMap[v]; ok {
			delete(oldMap, v)
		} else {
			adds = append(adds, v)
		}
	}
	removes := make([]T, 0, len(oldMap))
	for v := range oldMap {
		removes = append(removes, v)
	}
	return adds, removes
}

func DeepCopyMap(dst, src map[string]interface{}) {
	if src == nil {
		return
	}
	for k, v := range src {
		if vSrcMap, ok := v.(map[string]interface{}); ok {
			if vDstMap, ok := dst[k].(map[string]interface{}); ok {
				DeepCopyMap(vDstMap, vSrcMap)
				continue
			}
		}
		dst[k] = v
	}
}

func ParallelRun[T any](items []T, concurNum int, handle func(int, T) *errs.Error) *errs.Error {
	var retErr *errs.Error
	retErrIndex := len(items)
	var errLock sync.Mutex
	guard := make(chan struct{}, concurNum)
	var wg sync.WaitGroup
	for i_, item_ := range items {
		// If the concurrency limit is reached, it will block and wait here
		// 如果达到并发限制，这里会阻塞等待
		guard <- struct{}{}
		errLock.Lock()
		stopped := retErr != nil
		errLock.Unlock()
		if stopped {
			// 出错，终止返回
			<-guard
			break
		}
		wg.Add(1)
		i, item := i_, item_
		goroutine.Detached("colls.ParallelRun", func() {
			defer func() {
				// Complete a task and pop up a pop-up from chan
				// 完成一个任务，从chan弹出一个
				<-guard
				wg.Done()
			}()
			// a panicking handler fails the run with its error (and a logged stack) instead of ending the process
			var err *errs.Error
			var panicErr error
			func() {
				defer goroutine.Capture("colls.ParallelRun", &panicErr)
				err = handle(i, item)
			}()
			if panicErr != nil {
				err = errs.New(errs.CodeRunTime, panicErr)
			}
			if err != nil {
				errLock.Lock()
				if i < retErrIndex {
					retErr = err
					retErrIndex = i
				}
				errLock.Unlock()
			}
		})
	}
	wg.Wait()
	return retErr
}
