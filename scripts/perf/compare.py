#!/usr/bin/env python3
"""Run the same offline probes against two banbot worktrees."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import sys
import tempfile
import time


HERE = Path(__file__).resolve().parent
LIMIT = 5
PACKAGES = {"biz": "./biz", "runner": "./factor/runner", "live": "./web/live"}
REPLAYS = {
    "timeseries": ("biz", "TestPerfTimeSeries"),
    "factor": ("runner", "TestPerfFactor"),
    "paper": ("live", "TestPerfLive"),
}
BENCHMARKS = {
    "LiveNoSubscriber": ("live", None),
    "LiveSubscribed": ("live", "web/live/events_ws.go"),
    "LiveWebSocket": ("live", "web/live/events_ws.go"),
    "RemoteDispatch": ("biz", None),
    "RemoteConfigured": ("biz", None),
    "RemoteAudit": ("biz", "biz/remote_audit.go"),
}
# Candidate-only operations with no equivalent baseline workload.
CORE_BENCHMARKS = {
    "FactorCatalog": "dev",
    "FactorDraft": "dev",
    "FactorHubPoll": "live",
    "FactorHubTargets": "live",
    "FactorHubDashboard": "live",
    "OrderLifecycleRead": "execution",
    "ShutdownDisabled": "lifecycle",
    "ShutdownEnabled": "lifecycle",
    "DeterminismCompare": "repro",
}
CORE_PROBES = {
    "opt": ("opt", "timeseries_features"),
    "dev": ("web/dev", "factor_params"),
    "live": ("web/live", "factor_hub"),
    "execution": ("execution", "order_lifecycle"),
    "lifecycle": ("internal/lifecycle", "shutdown"),
    "repro": ("opt/repro", "determinism"),
}
TS_CORE_FILES = ("orders.txt", "equity.txt", "statistics.json")
FACTOR_CORE_FILES = ("orders.jsonl", "equity.jsonl", "events.jsonl", "statistics.json")
CORE_FILES = {
    "timeseries": TS_CORE_FILES,
    "factor": FACTOR_CORE_FILES,
    "factor_configured": FACTOR_CORE_FILES,
    "paper": ("orders.json", "equity.json", "statistics.json"),
}
TS_MODES = {
    "timeseries_recorders_off": (),
    "timeseries_signals": ("signals.jsonl",),
    "timeseries_order_diagnostics": ("order-lifecycle.jsonl",),
    "timeseries_both": ("signals.jsonl", "order-lifecycle.jsonl"),
}
CORE_CONTROLS = {
    **{mode: "timeseries_recorders_off" for mode, files in TS_MODES.items() if files},
    "FactorHubTargets": "FactorHubPoll",
    "ShutdownEnabled": "ShutdownDisabled",
}
BASELINE_CONTROLS = {"LiveSubscribed": "LiveNoSubscriber", **dict.fromkeys(TS_MODES, "timeseries")}
WORKLOAD_NOTES = dict.fromkeys(
    ("RemoteConfigured", "RemoteAudit"),
    "Sustained overload on asynchronous audit implementations. Use BenchmarkRemoteConfiguredAccepted for accepted enqueue evidence.",
)
PROBES = {
    "backtest": ("biz", None),
    "factor": ("factor/runner", None),
    "live": ("web/live", None),
    "remote": ("biz", None),
    "dashboard": ("web/live", "web/live/events_ws.go"),
    "audit": ("biz", "biz/remote_audit.go"),
}
FIXTURE_REF = "d3fda2b0b14aaa2f7c20ccf9de64d46389e78ab6"
TS_FIXTURE = "biz/zz_perf_baseline_fixture_test.go"
FIXTURES = (
    "biz/bt_baseline_test.go",
    "factor/runner/report_run_test.go",
    "factor/runner/pit_universe_test.go",
    "factor/runner/runner_test.go",
)
ENV = dict(os.environ, GOWORK="off", GOFLAGS="", GOTOOLCHAIN="local", GOPROXY="off",
           GOSUMDB="off", GOMAXPROCS="1", TZ="UTC", GOGC="100", GOMEMLIMIT="off",
           GIT_OPTIONAL_LOCKS="0")


def command(args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, env=ENV, text=True, stderr=subprocess.STDOUT).strip()


def prepare_fixtures(output):
    output.mkdir()
    fixtures = {}
    for name in FIXTURES:
        source = command(["git", "show", f"{FIXTURE_REF}:{name}"], HERE)
        if name == FIXTURES[0]:
            # The original scalp's repeated partial cuts exhibit floating-point
            # byte drift even within one strict replay. Use full scalp exits.
            for old, new in (
                ('Name:               "bt-baseline",',
                 'Name:               "bt-baseline",\n\t\tBTStrict:           true,'),
                ('Tag: "half", Dirt: core.OdDirtLong, ExitRate: 0.5, FilledOnly: true',
                 'Tag: "periodic_exit", Dirt: core.OdDirtLong, FilledOnly: true'),
            ):
                if source.count(old) != 1:
                    raise ValueError(f"unexpected pinned fixture source: {old}")
                source = source.replace(old, new)
        if name == FIXTURES[0]:
            # Keep the repository's fixture and its callers in the package.
            source = source.split("func blSameLine(", 1)[0]
            for package in ("bytes", "compress/gzip", "io", "os", "path/filepath", "github.com/sasha-s/go-deadlock"):
                source = replace_once(source, f'\n\t"{package}"', "")
            source = re.sub(r"\bbl(?=[A-Z])", "perfBL", source)
            source = replace_once(source, "func newBLExchange(", "func newPerfBLExchange(")
            source = replace_once(source, ":= newBLExchange()", ":= newPerfBLExchange()")
            name = TS_FIXTURE
        if name == "factor/runner/runner_test.go":
            # Scale only the configured replay. Single-field gob maps keep its
            # archive digest deterministic across runs.
            start = source.index("func archiveConfig(")
            end = source.index("\nfunc ", start + 1)
            fixture = source[start:end]
            for old, new in (("func archiveConfig(", "func perfConfiguredArchiveConfig("),
                             ('{"close": price, "custom": int64(bar), "nullable": nil}', '{"close": price}'),
                             ("NewVersionStore(3000)", "NewVersionStore(24000)"),
                             ("bar <= 28", "bar <= 280"),
                             ("28*hour + 2", "280*hour + 2"),
                             ("MaxRecords: 3000", "MaxRecords: 24000")):
                fixture = replace_once(fixture, old, new)
            source += "\n" + fixture
        path = output / Path(name).name
        path.write_text(source + "\n", encoding="utf-8")
        fixtures[name] = path
    return fixtures


def replace_once(source, old, new):
    if source.count(old) != 1:
        raise ValueError(f"unexpected fixture source: {old}")
    return source.replace(old, new)


def ts_feature_overlay(directory, fixture, candidate):
    # The pinned fixture uses exported biz APIs. Run the same code in opt
    # so it can call the real recorder startup and publication hooks.
    source = fixture.read_text()
    for old, new in (
        ("package biz", "package opt"),
        ('"github.com/banbox/banbot/btime"', '"github.com/banbox/banbot/btime"\n\t. "github.com/banbox/banbot/biz"'),
        ("dump bool) perfBLResult", "dump bool, start func(Trader)) perfBLResult"),
        ("\tInitOdSubsWithRuntimeDeps(&deps)\n", ""),
        ("\n\topenList := ", "\n\tstart(trader)\n\n\topenList := "),
    ):
        source = replace_once(source, old, new)
    if candidate:
        source = replace_once(source, "BTStrict:           true,",
                              "BTStrict:           true,\n\t\tBTRecordSignals:    perfRecordSignals(),")
    path = directory / "timeseries_fixture.go"
    path.write_text(source, encoding="utf-8")
    probe = (HERE / "probes" / "backtest.go.txt").read_text()
    probe = replace_once(probe, "package biz", "package opt")
    probe = replace_once(probe, "perfWriteTimeSeries(t, perfBLRun(t, perfBLGenBars(), true))",
                         "perfRunTimeSeriesFeatures(t)")
    test = directory / "timeseries_test.go"
    test.write_text(probe, encoding="utf-8")
    return path, test


def build(root, directory, fixtures, core=False, candidate=True):
    directory.mkdir()
    overlay = directory / "overlay.json"
    files = {str(root / package / f"zz_perf_{name}_test.go"): str(HERE / "probes" / f"{name}.go.txt")
             for name, (package, feature) in PROBES.items() if feature is None or (root / feature).is_file()}
    files.update({str(root / name): str(path) for name, path in fixtures.items()})
    packages = dict(PACKAGES)
    if core and candidate:
        for binary, (package, probe) in CORE_PROBES.items():
            files[str(root / package / f"zz_perf_{probe}_test.go")] = str(HERE / "probes" / f"{probe}.go.txt")
            packages[binary] = f"./{package}"
    if core:
        fixture, test = ts_feature_overlay(directory, fixtures[TS_FIXTURE], candidate)
        files[str(root / "opt/zz_perf_timeseries_fixture_test.go")] = str(fixture)
        files[str(root / "opt/zz_perf_timeseries_test.go")] = str(test)
        if not candidate:
            files[str(root / "opt/zz_perf_timeseries_baseline_test.go")] = str(HERE / "probes" / "timeseries_baseline.go.txt")
            packages["opt"] = "./opt"
    overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
    for binary, package in packages.items():
        try:
            command(["go", "test", "-c", "-mod=readonly", "-pgo=off", f"-overlay={overlay}",
                     "-o", str(directory / binary), package], root)
        except subprocess.CalledProcessError as error:
            raise ValueError(f"build {root} {package}:\n{error.output}") from error


def run(binary, args, log, scratch, artifacts=None, extra_env=None):
    scratch.mkdir(exist_ok=True)
    env = dict(ENV, HOME=str(scratch), TMPDIR=str(scratch), XDG_CONFIG_HOME=str(scratch))
    if artifacts:
        artifacts.mkdir(parents=True)
        env["PERF_ARTIFACT_DIR"] = str(artifacts)
    if extra_env:
        env.update(extra_env)
    with log.open("wb") as output:
        started = time.perf_counter_ns()
        with subprocess.Popen([str(binary), "-test.timeout=4m", *args], env=env, cwd=scratch,
                              stdout=output, stderr=subprocess.STDOUT) as child:
            _, status, usage = os.wait4(child.pid, 0)
            elapsed = time.perf_counter_ns() - started
            child.returncode = os.waitstatus_to_exitcode(status)
            if child.returncode != 0:
                raise ValueError(f"{binary.name} {' '.join(args)} exited {child.returncode}; see {log}")
    return elapsed, usage


def replay(binary, test, path, scratch, sampled, extra_env=None):
    path.mkdir(parents=True)
    log = path / "run.log"
    elapsed, usage = run(binary, [f"-test.run=^{test}$"], log, scratch, path / "artifacts", extra_env)
    if not sampled:
        return {}
    allocations = re.findall(r"^PERF_MALLOCS (\d+)$", log.read_text(), re.MULTILINE)
    if len(allocations) != 1:
        raise ValueError(f"expected one allocation count in {log}")
    return {"wall_ms": elapsed / 1e6, "user_ms": usage.ru_utime * 1e3,
            "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            "allocations": int(allocations[0])}


def benchmark(binary, name, path, scratch, benchtime):
    log = path / f"{name}.log"
    run(binary, ["-test.run=^$", f"-test.bench=^BenchmarkPerf{name}$",
                 f"-test.benchtime={benchtime}", "-test.benchmem"], log, scratch)
    matches = re.findall(rf"^BenchmarkPerf{name}(?:-\d+)?\s+\d+\s+(.+)$", log.read_text(), re.MULTILINE)
    if len(matches) != 1:
        raise ValueError(f"expected one result in {log}")
    fields = matches[0].split()
    metrics = {unit: float(value) for value, unit in zip(fields[::2], fields[1::2])}
    divisor = metrics.get("bars/op", 1)
    return {unit.replace("/op", "/bar") if divisor != 1 else unit: metrics[unit] / divisor
            for unit in ("ns/op", "B/op", "allocs/op")}


class Object(list):
    """Preserve object field order separately from arrays."""


TOKEN = re.compile(rb'\s+|"(?:[^"\\]|\\.)*"|[{}\[\]:,]|[^\s{}\[\]:,"]+')


def json_tokens(raw):
    # Compare scalar tokens with their original spelling (1, 1.0 and
    # different escape spellings are different bytes).
    json.loads(raw)
    body = raw.removesuffix(b"\n")
    parts = TOKEN.findall(body)
    if any(token.isspace() for token in parts):
        raise ValueError("field addition requires compact JSON")
    tokens = iter(parts)

    def parse(token):
        if token == b"{":
            result = Object()
            seen = set()
            key = next(tokens)
            while key != b"}":
                decoded = json.loads(key)
                if decoded in seen:
                    raise ValueError("duplicate JSON field")
                seen.add(decoded)
                next(tokens)  # colon
                result.append((key, parse(next(tokens))))
                separator = next(tokens)
                if separator == b"}":
                    break
                key = next(tokens)
            return result
        if token == b"[":
            result = []
            item = next(tokens)
            while item != b"]":
                result.append(parse(item))
                if next(tokens) == b"]":
                    break
                item = next(tokens)
            return result
        return token

    return parse(next(tokens))


def json_additions(base, candidate):
    if type(base) is not type(candidate):
        raise ValueError("JSON type changed")
    if isinstance(base, Object):
        keys = {key for key, _ in base}
        kept = [(key, value) for key, value in candidate if key in keys]
        if [key for key, _ in kept] != [key for key, _ in base]:
            raise ValueError("existing JSON fields removed or reordered")
        return len(candidate) - len(kept) + sum(json_additions(x, y) for (_, x), (_, y) in zip(base, kept))
    if isinstance(base, list):
        if len(base) != len(candidate):
            raise ValueError("JSON array length changed")
        return sum(json_additions(x, y) for x, y in zip(base, candidate))
    if base != candidate:
        raise ValueError("JSON value changed")
    return 0


def compare_artifacts(base, candidate, *, required=(), exact=False, only_required=False):
    results = []
    names = set(required)
    if not only_required:
        names.update(p.name for p in base.iterdir())
        names.update(p.name for p in candidate.iterdir())
    for name in sorted(names):
        old, new = base / name, candidate / name
        a = old.read_bytes() if old.is_file() else None
        b = new.read_bytes() if new.is_file() else None
        hashes = {key: hashlib.sha256(value).hexdigest() if value is not None else None
                  for key, value in (("baseline", a), ("candidate", b))}
        status = "added" if a is None else "identical" if a == b else "changed"
        detail = ""
        if name in required and (a is None or b is None):
            status, detail = "changed", "missing required file"
        elif status == "changed" and b is None:
            detail = "missing file"
        elif status == "changed" and not exact and old.suffix in (".json", ".jsonl"):
            try:
                left, right = ([a], [b]) if old.suffix == ".json" else (
                    a.splitlines(keepends=True), b.splitlines(keepends=True))
                if len(left) != len(right):
                    raise ValueError("JSONL record count changed")
                for index, (x, y) in enumerate(zip(left, right), 1):
                    if x != y:
                        if x.endswith(b"\n") != y.endswith(b"\n"):
                            raise ValueError(f"record {index} line ending changed")
                        try:
                            added = json_additions(json_tokens(x), json_tokens(y))
                        except ValueError as error:
                            raise ValueError(f"record {index}: {error}") from error
                        if not added:
                            raise ValueError(f"record {index} bytes changed without new fields")
                status = "added fields"
            except (ValueError, StopIteration) as error:
                detail = str(error)
        results.append({"file": name, "status": status, "detail": detail, "sha256": hashes})
    if not results:
        raise ValueError(f"no artifacts in {base} or {candidate}")
    return results


def check_ts_sidecars(folder, expected):
    checks = []
    for name, kinds in (
        ("signals.jsonl", {"signal", "fill"}),
        ("order-lifecycle.jsonl", {"entry_created", "entry_filled", "exit_filled"}),
    ):
        path = folder / name
        detail, digest = "", None
        if path.is_file():
            raw = path.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            if name not in expected:
                detail = "unexpected sidecar in disabled mode"
            else:
                try:
                    records = [json.loads(line) for line in raw.splitlines()]
                    if name == "signals.jsonl":
                        if not records or records.pop(0) != {"version": 1}:
                            raise ValueError("invalid signal header")
                    found = {record["kind"] for record in records}
                    if not raw.endswith(b"\n") or not kinds <= found:
                        detail = "incomplete sidecar event stream"
                except (ValueError, KeyError, TypeError):
                    detail = "invalid sidecar JSONL"
        elif name in expected:
            detail = "missing required sidecar"
        checks.append({"file": name, "status": "changed" if detail else "verified",
                       "detail": detail or ("required events present" if digest else "absent as expected"),
                       "sha256": {"baseline": None, "candidate": digest}})
    return checks


def distribution(values):
    median = statistics.median(values)
    mad = statistics.median(abs(value - median) for value in values)
    return {"median": median, "mad": mad, "mad_pct": 100 * mad / median if median else 0,
            "min": min(values), "max": max(values), "samples": values}


def comparison(samples):
    rows = []
    for name, metric in sorted(set(samples["baseline"]) | set(samples["candidate"])):
        first = samples["baseline"].get((name, metric))
        second = samples["candidate"].get((name, metric))
        reference = name
        # Enabled TS recorder modes and the subscriber workload still
        # have to meet the baseline hot-path budget.
        if first is None and name in BASELINE_CONTROLS:
            reference = BASELINE_CONTROLS[name]
            first = samples["baseline"].get((reference, metric))
        a, b = (distribution(values) if values else None for values in (first, second))
        change = None
        if a is not None and b is not None:
            if a["median"]:
                change = (b["median"] / a["median"] - 1) * 100
            if b["median"] * 100 > a["median"] * (100 + LIMIT):
                status = "regression"
            else:
                status = "pass"
        else:
            status = "absolute" if a is None and name not in BASELINE_CONTROLS else "missing"
        control_name = CORE_CONTROLS.get(name)
        control_values = samples["candidate"].get((control_name, metric))
        control = distribution(control_values) if control_values else None
        overhead = (b["median"] - control["median"]) if b is not None and control is not None else None
        rows.append({"workload": name, "metric": metric, "baseline_workload": reference, "baseline": a,
                     "candidate": b, "change_pct": change, "status": status,
                     "candidate_control_workload": control_name, "candidate_control_delta": overhead,
                     "note": WORKLOAD_NOTES.get(name)})
    return rows


def markdown(report):
    def cell(dist):
        return f'{dist["median"]:.5g} ({dist["mad_pct"]:.2f}%)' if dist is not None else "-"

    lines = ["# Performance gate", "", f'**{report["status"].upper()}**',
             "", f'Baseline `{report["revisions"]["baseline"]}`',
             f'Candidate `{report["revisions"]["candidate"]}`',
             "", f'{report["environment"]["cpu"]} | {report["environment"]["go"]} | '
             f'{report["environment"]["platform"]} | GOMAXPROCS={ENV["GOMAXPROCS"]}',
             "", f'{report["runs"]} samples per metric. Cells show median (relative MAD).',
             "", "| Workload | Metric | Baseline | Candidate | Change | Gate | Candidate control delta |",
             "|---|---|---:|---:|---:|---|---|"]
    for row in report["metrics"]:
        workload = row["workload"]
        if workload != row["baseline_workload"]:
            workload += f' vs {row["baseline_workload"]}'
        change = row["change_pct"]
        delta = f"{change:+.2f}%" if change is not None else "-"
        if row["status"] == "regression":
            delta = f'<span style="color:red">**{delta}**</span>'
        overhead = row["candidate_control_delta"]
        control = f'{overhead:+.5g} vs {row["candidate_control_workload"]}' if overhead is not None else "-"
        lines.append(f'| {workload} | {row["metric"]} | {cell(row["baseline"])} | '
                     f'{cell(row["candidate"])} | {delta} | {row["status"]} | {control} |')
    lines += ["", *[f'- {name}: {note}' for name, note in WORKLOAD_NOTES.items()
                    if any(row["workload"] == name for row in report["metrics"])]]
    lines += ["", "## Artifact parity", "", "| Round | Replay | File | Result |", "|---:|---|---|---|"]
    for item in report["parity"]:
        if item["round"] and item["status"] in ("identical", "verified"):
            continue
        detail = f' ({item["detail"]})' if item["detail"] else ""
        lines.append(f'| {item["round"]} | {item["replay"]} | {item["file"]} | {item["status"]}{detail} |')
    lines += ["", "## Load", "", "| Round | 1/5/15 min before | 1/5/15 min after |",
              "|---|---|---|"]
    for item in report["load"]:
        fmt = lambda values: " / ".join(f"{v:.2f}" for v in values)
        lines.append(f'| {item["round"]} | {fmt(item["before"])} | {fmt(item["after"])} |')
    if report["unstable"]:
        lines += ["", "Unstable measurements (load ceiling or relative MAD exceeded):",
                  "", *[f"- {item}" for item in report["unstable"]]]
    return "\n".join(lines) + "\n"


def validate_root(path):
    root = Path(path).resolve(strict=True)
    if Path(command(["git", "rev-parse", "--show-toplevel"], root)).resolve() != root:
        raise ValueError(f"expected a worktree root: {root}")
    return root


def collect(args, out, roots):
    cpu = command(["sysctl", "-n", "machdep.cpu.brand_string"]) if sys.platform == "darwin" else next(
        (line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
         if line.startswith("model name")), platform.machine())
    cores = os.cpu_count()
    report = {"threshold_pct": LIMIT, "runs": args.runs, "benchtime": args.benchtime,
              "core_features": args.core_features,
              "environment": {"cpu": cpu, "logical_cpus": cores, "platform": platform.platform(),
                              "go": command(["go", "version"]), "gomaxprocs": int(ENV["GOMAXPROCS"])},
              "revisions": {}, "dirty": {}, "load": [], "metrics": [], "parity": [],
              "unstable": [], "status": "error"}
    report["probes_sha256"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                               for p in sorted((HERE / "probes").glob("*.go.txt"))}
    fixtures = prepare_fixtures(out / "fixtures")
    report["fixtures_sha256"] = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in fixtures.items()}
    report["fixture_revision"] = FIXTURE_REF
    replays = dict(REPLAYS)
    if args.core_features:
        replays["factor_configured"] = ("runner", "TestPerfFactorConfigured")
    for side, root in roots.items():
        report["revisions"][side] = command(["git", "rev-parse", "HEAD"], root)
        report["dirty"][side] = bool(command(["git", "status", "--porcelain", "--untracked-files=no"], root))
        build(root, out / side / "bin", fixtures, core=args.core_features, candidate=side == "candidate")
    samples = {side: {} for side in roots}

    def one_round(index, order):
        paths = {side: out / side / f"run-{index:02d}" for side in roots}
        for path in paths.values():
            path.mkdir()

        def record(side, name, values):
            if index:
                for metric, value in values.items():
                    samples[side].setdefault((name, metric), []).append(value)

        def run_replay(side, name, binary, test, flags=None):
            folder = out / side
            record(side, name, replay(folder / "bin" / binary, test, paths[side] / name,
                                      folder / "scratch", name != "paper", flags))

        def run_benchmark(side, name, binary):
            folder = out / side
            record(side, name, benchmark(folder / "bin" / binary, name, paths[side],
                                         folder / "scratch", args.benchtime))

        for name, (binary, test) in replays.items():
            for side in order:
                run_replay(side, name, binary, test)
        for name, (binary, feature) in BENCHMARKS.items():
            for side in order:
                if not feature or (roots[side] / feature).is_file():
                    run_benchmark(side, name, binary)
        if args.core_features:
            modes = list(TS_MODES.items())
            if index % 2 == 0:
                modes.reverse()
            for name, expected in modes:
                flags = {"PERF_RECORD_SIGNALS": str(int("signals.jsonl" in expected)),
                         "BANBOT_BT_ORDER_LIFECYCLE": str(int("order-lifecycle.jsonl" in expected))}
                for side in order:
                    if side == "baseline":
                        run_replay(side, name, "opt", "TestPerfTimeSeries")
                    else:
                        run_replay(side, name, "opt", "TestPerfTimeSeries", flags)
            for name, binary in CORE_BENCHMARKS.items():
                run_benchmark("candidate", name, binary)

    # Pair workloads back to back and alternate sides within each pair.
    for index in range(args.runs + 1):
        order = list(roots)
        if index % 2 == 0:
            order.reverse()
        ceiling = cores * args.max_load_per_cpu
        if index:
            deadline = time.monotonic() + args.load_wait
            while os.getloadavg()[0] > ceiling and time.monotonic() < deadline:
                time.sleep(min(5, max(0, deadline - time.monotonic())))
        before = os.getloadavg()
        print(f'{"warmup" if index == 0 else f"pair {index}/{args.runs}"} '
              f'load={before[0]:.2f} order={",".join(order)}', flush=True)
        one_round(index, order)
        after = os.getloadavg()
        report["load"].append({"round": index, "before": before, "after": after})
        if index and max(before[0], after[0]) > ceiling:
            report["unstable"].append(f"pair {index}: 1-minute load exceeded {ceiling:.2f}")

    for name in replays:
        for index in range(args.runs + 1):
            folders = [out / side / f"run-{index:02d}" / name / "artifacts" for side in roots]
            required = CORE_FILES.get(name, ()) if args.core_features else ()
            report["parity"] += [dict(item, replay=name, round=index)
                                 for item in compare_artifacts(*folders, required=required, exact=bool(required))]
            if index:
                for side, folder in zip(roots, folders):
                    reference = out / side / "run-00" / name / "artifacts"
                    checks = compare_artifacts(reference, folder, required=required, exact=bool(required))
                    report["parity"] += [dict(item, replay=f"{name} {side} repeat", round=index)
                                         for item in checks if item["status"] != "identical"]
    if args.core_features:
        for index in range(args.runs + 1):
            path = out / "candidate" / f"run-{index:02d}"
            for name, expected in TS_MODES.items():
                folder = path / name / "artifacts"
                baseline = out / "baseline" / f"run-{index:02d}" / name / "artifacts"
                default = path / "timeseries_recorders_off" / "artifacts"
                checks = compare_artifacts(baseline, folder, required=TS_CORE_FILES, exact=True, only_required=True)
                report["parity"] += [dict(item, replay=f"{name} vs baseline", round=index) for item in checks]
                if expected:
                    checks = compare_artifacts(default, folder, required=TS_CORE_FILES, exact=True, only_required=True)
                    report["parity"] += [dict(item, replay=f"{name} vs recorders off", round=index) for item in checks]
                report["parity"] += [dict(item, replay=name, round=index) for item in check_ts_sidecars(folder, expected)]
    report["metrics"] = comparison(samples)
    for row in report["metrics"]:
        for side in roots:
            values = row[side]
            if values and values["mad_pct"] > LIMIT:
                report["unstable"].append(f'{side} {row["workload"]} {row["metric"]}: MAD {values["mad_pct"]:.2f}%')
    if any(row["status"] in ("regression", "missing") for row in report["metrics"]) or any(
            item["status"] == "changed" for item in report["parity"]):
        report["status"] = "fail"
    elif report["unstable"]:
        report["status"] = "unstable"
    else:
        report["status"] = "pass"
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    parser.add_argument("--out", required=True, help="new output directory outside both worktrees")
    parser.add_argument("--runs", type=int, default=7)
    parser.add_argument("--core-features", action="store_true", help="require and measure the six integrated core features")
    parser.add_argument("--benchtime", default="350ms", help="Go benchmark time per sample")
    parser.add_argument("--max-load-per-cpu", type=float, default=1.0)
    parser.add_argument("--load-wait", type=float, default=10, help="seconds to wait per pair for load to settle")
    args = parser.parse_args()
    if args.runs < 5 or not 0 < args.max_load_per_cpu <= 1 or not 0 <= args.load_wait < float("inf"):
        parser.error("use at least five runs, a load-per-CPU ceiling in (0, 1] and a finite nonnegative wait")
    if sys.platform not in ("darwin", "linux"):
        parser.error("peak RSS collection supports macOS and Linux")
    try:
        roots = {side: validate_root(getattr(args, side)) for side in ("baseline", "candidate")}
        out = Path(args.out).resolve()
        if any(out.is_relative_to(root) for root in roots.values()):
            parser.error("--out must be outside both worktrees")
        lock = Path(tempfile.gettempdir()) / f"banbot-perf-{os.getuid()}.lock"
        with lock.open("a") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
            out.mkdir(parents=True)
            for side in roots:
                (out / side).mkdir()
            report = collect(args, out, roots)
            (out / "comparison.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            (out / "comparison.md").write_text(markdown(report), encoding="utf-8")
            print(f'{report["status"]}: {out / "comparison.md"}', flush=True)
            return {"pass": 0, "fail": 1, "unstable": 2}[report["status"]]
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"performance gate: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
