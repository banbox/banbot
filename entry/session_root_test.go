package entry

import (
	"sync"
	"testing"
)

// The robots of one session ask for its Root at the same time: they get one Root (and, under -race, no
// unsynchronised write).
func TestSessionRootIsCreatedOnce(t *testing.T) {
	for range 20 {
		session := &explicitEntrySession{}
		var start, done sync.WaitGroup
		start.Add(1)
		var roots [8]*Root
		for i := range roots {
			done.Go(func() {
				start.Wait()
				roots[i] = session.sessionRoot()
			})
		}
		start.Done()
		done.Wait()
		for _, root := range roots {
			if root == nil || root != roots[0] {
				t.Fatal("robots of one session got different roots")
			}
		}
	}
}
