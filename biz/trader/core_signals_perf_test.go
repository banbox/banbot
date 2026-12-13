package trader

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

func setCoreSignalsBenchmarkOptions(tb testing.TB) {
	tb.Helper()
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	level := log.Level().Level()
	log.Level().SetLevel(zap.ErrorLevel)
	tb.Cleanup(func() {
		log.Level().SetLevel(level)
		deadlock.Opts.Disable = previous
	})
}

func TestCoreSignalsFixture(t *testing.T) {
	setCoreSignalsBenchmarkOptions(t)
	result := blRun(t, blGenBars(), true)
	fmt.Printf("core-signals orders=%x equity=%x\n", sha256.Sum256([]byte(result.orders)), sha256.Sum256([]byte(result.equity)))
}

func BenchmarkCoreSignalsReplay(b *testing.B) {
	setCoreSignalsBenchmarkOptions(b)
	bars := blGenBars()
	for b.Loop() {
		blRun(b, bars, false)
	}
	b.ReportMetric(float64(len(bars)), "bars/op")
}
