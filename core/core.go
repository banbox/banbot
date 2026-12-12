package core

import (
	"time"
)

func Sleep(d time.Duration) bool {
	if Ctx == nil {
		time.Sleep(d)
		return true
	}
	select {
	case <-time.After(d):
		return true
	case <-Ctx.Done():
		return false
	}
}
