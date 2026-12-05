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
PROBES = {
    "backtest": ("biz", None),
    "factor": ("factor/runner", None),
    "live": ("web/live", None),
    "remote": ("biz", None),
    "dashboard": ("web/live", "web/live/events_ws.go"),
    "audit": ("biz", "biz/remote_audit.go"),
}
FIXTURE_REF = "d3fda2b0b14aaa2f7c20ccf9de64d46389e78ab6"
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
        path = output / Path(name).name
        path.write_text(source + "\n", encoding="utf-8")
        fixtures[name] = path
    return fixtures


def build(root, directory, fixtures):
    directory.mkdir()
    overlay = directory / "overlay.json"
    files = {str(root / package / f"zz_perf_{name}_test.go"): str(HERE / "probes" / f"{name}.go.txt")
             for name, (package, feature) in PROBES.items() if feature is None or (root / feature).is_file()}
    files.update({str(root / name): str(path) for name, path in fixtures.items()})
    overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
    for binary, package in PACKAGES.items():
        try:
            command(["go", "test", "-c", "-mod=readonly", "-pgo=off", f"-overlay={overlay}",
                     "-o", str(directory / binary), package], root)
        except subprocess.CalledProcessError as error:
            raise ValueError(f"build {root} {package}:\n{error.output}") from error


def run(binary, args, log, scratch, artifacts=None):
    scratch.mkdir(exist_ok=True)
    env = dict(ENV, HOME=str(scratch), TMPDIR=str(scratch), XDG_CONFIG_HOME=str(scratch))
    if artifacts:
        artifacts.mkdir(parents=True)
        env["PERF_ARTIFACT_DIR"] = str(artifacts)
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


def replay(binary, test, path, scratch, sampled):
    path.mkdir(parents=True)
    log = path / "run.log"
    elapsed, usage = run(binary, [f"-test.run=^{test}$"], log, scratch, path / "artifacts")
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


def compare_artifacts(base, candidate):
    results = []
    for name in sorted({p.name for p in base.iterdir()} | {p.name for p in candidate.iterdir()}):
        old, new = base / name, candidate / name
        a = old.read_bytes() if old.is_file() else None
        b = new.read_bytes() if new.is_file() else None
        hashes = {key: hashlib.sha256(value).hexdigest() if value is not None else None
                  for key, value in (("baseline", a), ("candidate", b))}
        status = "added" if a is None else "identical" if a == b else "changed"
        detail = ""
        if status == "changed" and b is None:
            detail = "missing file"
        if status == "changed" and b is not None and old.suffix in (".json", ".jsonl"):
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
        # The pre-dashboard revision can only run the no-subscriber control.
        # A candidate subscriber still needs to prove the bar budget.
        if first is None and name == "LiveSubscribed":
            reference = "LiveNoSubscriber"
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
            status = "added" if a is None else "missing"
        rows.append({"workload": name, "metric": metric, "baseline_workload": reference, "baseline": a,
                     "candidate": b, "change_pct": change, "status": status})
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
             "", "| Workload | Metric | Baseline | Candidate | Change | Gate |",
             "|---|---|---:|---:|---:|---|"]
    for row in report["metrics"]:
        workload = row["workload"]
        if workload != row["baseline_workload"]:
            workload += f' vs {row["baseline_workload"]}'
        change = row["change_pct"]
        delta = f"{change:+.2f}%" if change is not None else "-"
        if row["status"] == "regression":
            delta = f'<span style="color:red">**{delta}**</span>'
        lines.append(f'| {workload} | {row["metric"]} | {cell(row["baseline"])} | '
                     f'{cell(row["candidate"])} | {delta} | {row["status"]} |')
    lines += ["", "## Artifact parity", "", "| Round | Replay | File | Result |", "|---:|---|---|---|"]
    for item in report["parity"]:
        if item["round"] and item["status"] == "identical":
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
              "environment": {"cpu": cpu, "logical_cpus": cores, "platform": platform.platform(),
                              "go": command(["go", "version"]), "gomaxprocs": int(ENV["GOMAXPROCS"])},
              "revisions": {}, "dirty": {}, "load": [], "metrics": [], "parity": [],
              "unstable": [], "status": "error"}
    report["probes_sha256"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                               for p in sorted((HERE / "probes").glob("*.go.txt"))}
    fixtures = prepare_fixtures(out / "fixtures")
    report["fixtures_sha256"] = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in fixtures.items()}
    report["fixture_revision"] = FIXTURE_REF
    for side, root in roots.items():
        report["revisions"][side] = command(["git", "rev-parse", "HEAD"], root)
        report["dirty"][side] = bool(command(["git", "status", "--porcelain", "--untracked-files=no"], root))
        build(root, out / side / "bin", fixtures)
    samples = {side: {} for side in roots}

    def one_round(index, side):
        path = out / side / f"run-{index:02d}"
        path.mkdir()
        scratch = out / side / "scratch"
        binaries = out / side / "bin"
        values = {}
        for name, (binary, test) in REPLAYS.items():
            values[name] = replay(binaries / binary, test, path / name, scratch, name != "paper")
        for name, (binary, feature) in BENCHMARKS.items():
            if not feature or (roots[side] / feature).is_file():
                values[name] = benchmark(binaries / binary, name, path, scratch, args.benchtime)
        if index:
            for workload, metrics in values.items():
                for metric, value in metrics.items():
                    samples[side].setdefault((workload, metric), []).append(value)

    # Discard a complete warmup. Alternate the measured pair order to
    # counter drift in page cache, temperature and background activity.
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
        for side in order:
            one_round(index, side)
        after = os.getloadavg()
        report["load"].append({"round": index, "before": before, "after": after})
        if index and max(before[0], after[0]) > ceiling:
            report["unstable"].append(f"pair {index}: 1-minute load exceeded {ceiling:.2f}")

    for name in REPLAYS:
        for index in range(args.runs + 1):
            folders = [out / side / f"run-{index:02d}" / name / "artifacts" for side in roots]
            report["parity"] += [dict(item, replay=name, round=index) for item in compare_artifacts(*folders)]
            if index:
                for side, folder in zip(roots, folders):
                    reference = out / side / "run-00" / name / "artifacts"
                    report["parity"] += [dict(item, replay=f"{name} {side} repeat", round=index)
                                         for item in compare_artifacts(reference, folder) if item["status"] != "identical"]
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
