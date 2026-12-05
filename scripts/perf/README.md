# Performance gate

Run from this checkout. Both input paths may point to any banbot worktrees
with compatible Go APIs. Use Go 1.27.3 (the baseline toolchain), Git and
Python 3.10+ on macOS or Linux. Populate the Go module cache for both revisions
before going offline. The driver uses `GOWORK=off`, `GOTOOLCHAIN=local`,
`GOPROXY=off`, `-mod=readonly` and `-pgo=off`. It reads the fixture sources
from the pinned Git object, so the harness checkout needs that history.

```sh
python3 scripts/perf/compare.py /path/to/baseline /path/to/candidate \
  --out /tmp/banbot-perf-compare --runs 7
```

Use a fresh output directory on a local disk outside both input worktrees.
The driver compiles Go test binaries with overlays and leaves both worktrees
untouched. Network traffic during measurement is limited to the dashboard
benchmark's IPv4 loopback connection. All orders use offline simulation.

Each metric gets one discarded warmup and at least five paired samples.
Execution is serial, the side running first alternates, and `GOMAXPROCS=1`,
`GOGC=100`, `GOMEMLIMIT=off` and UTC are shared. Quit competing heavy jobs
before running the gate. The driver samples load before and after each pair,
waits up to `--load-wait` seconds for high load to settle before each pair,
and flags one-minute load above the logical CPU count by default.
`comparison.json` includes each sample, the median, MAD, min/max, load,
toolchain, revisions, dirty flags and fixture and probe hashes.
`comparison.md` summarizes the medians, relative MAD and percent change.

| Exit | Meaning |
|---:|---|
| 0 | Every comparable median is within +5%, core artifacts match and stability checks pass. |
| 1 | A median exceeds +5%, a comparable metric disappeared, or an artifact changed. |
| 2 | Build or execution error, or only unstable samples are preventing a pass. |

Timing checks include elapsed time, user CPU and peak RSS of the isolated
backtest test process, including Go startup and artifact generation.
Allocation counts cover the workload and artifact serialization up to the
final memory counter. The TS fixture exercises the production Trader,
strategies, fills and wallet on generated OHLCV. Its strict profile uses
full periodic scalp exits for repeatable bytes and retains the pullback
strategy's partial exits. Factor replay builds and reads a pinned 700-bar
pairs archive through the factor runner and emits accepted targets, NAV,
events and statistics. These probes bypass external data services and the
interactive CLI. TS order and equity bytes use the existing fixture's
10-significant-digit format.

The live benchmarks cover the closed-bar ingress to Trader, strategy callback,
embedded Hub, durable robot journal and paper submission, with four fills per
16 bars. They report wall time, allocated bytes and allocations per bar. The
no-subscriber and subscribed cases measure inline bar work. The subscribed
case drains the production event queue, and the WebSocket case also waits for
each new order's authenticated loopback frame. Socket setup and fixture
creation are outside the timer. There is no venue network, SQLite owner
ledger, remote Hub transport or browser rendering in these samples. The
separate live parity test seeds test-only randomness for the generated order
IDs and emits Hub order views, account equity and callback/fill counts.

Remote benchmarks toggle entry admission through the real command service.
`RemoteDispatch` uses a runtime without an audit data directory.
`RemoteConfigured` gives both revisions an audit directory and therefore
includes the candidate's per-command JSONL append and sync. `RemoteAudit`
isolates that append and sync on revisions with the feature. Console log
output is suppressed for timing.

Against the pre-dashboard baseline, `LiveSubscribed` is gated against its
`LiveNoSubscriber` control. `LiveWebSocket` and `RemoteAudit` report absolute
costs until the baseline contains those features. All three are gated
against matching workload names once the baseline supports them.

Parity checks every replay against the same round's other revision and checks
each side against its own warmup. Text output is byte-compared. Compact JSON
and JSONL allow additional object keys with every existing token, field order,
array length and line ending preserved. New files are allowed. Reports include
artifact SHA-256 hashes. The raw logs, artifacts, and exact compiled binaries
are retained under the output directory.

Use a retained binary to capture diagnostic profiles after the measurements.

```sh
GOMAXPROCS=1 /tmp/banbot-perf-compare/candidate/bin/biz \
  -test.run='^$' -test.bench='^BenchmarkPerfRemoteConfigured$' \
  -test.benchtime=2s -test.cpuprofile=/tmp/audit.cpu -test.memprofile=/tmp/audit.mem
go tool pprof -top /tmp/audit.cpu
```

The gate marks a comparison unstable when any recorded metric's relative
MAD exceeds 5% or a measured pair exceeds the load ceiling. A failed
comparison can also be unstable. Confirm noisy deltas on a quiet runner.

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s scripts/perf
```
