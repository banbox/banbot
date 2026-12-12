package orm

import "testing"

// setDefaultRunForTest changes the run mode of the process-default storage path for one test and restores it.
func setDefaultRunForTest(t testing.TB, mutate func(*DefaultRun)) {
	t.Helper()
	previous := defaultRun.Load()
	run := currentDefaultRun()
	mutate(&run)
	SetDefaultRun(&run)
	t.Cleanup(func() { SetDefaultRun(previous) })
}

func setDefaultBackTest(t testing.TB, backtest bool) {
	t.Helper()
	setDefaultRunForTest(t, func(run *DefaultRun) {
		if backtest {
			run.Mode = "backtest"
		} else {
			run.Mode = "other"
		}
	})
}

func setDefaultMode(t testing.TB, mode string) {
	t.Helper()
	setDefaultRunForTest(t, func(run *DefaultRun) { run.Mode = mode })
}

func setDefaultNetDisable(t testing.TB, disable bool) {
	t.Helper()
	setDefaultRunForTest(t, func(run *DefaultRun) { run.NetDisable = disable })
}
