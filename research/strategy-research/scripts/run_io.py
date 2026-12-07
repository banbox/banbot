"""Read run evidence and save supplemental analysis."""

import csv
from datetime import datetime, timezone
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile


DAY_MS = 86_400_000
STEPS = {"1m": 60000, "5m": 300000, "15m": 900000, "1h": 3600000,
         "4h": 14400000, "8h": 28800000, "1d": DAY_MS}
AGGREGATED = {"4h": "1h", "8h": "1h"}
TASK_DONE = 3
TRIAL_ID = r"[a-zA-Z0-9_-]+"
RESULT_NAME = rf"[a-f0-9]{{10}}(?:_{TRIAL_ID})?"


def ms(value):
    dt = datetime.fromisoformat(value)
    return int((dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp() * 1000)


def num(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"non-finite numeric value: {value}")
    return result


def result_dir(run, trial):
    path = trial["task"]["path"]
    if not re.fullmatch(RESULT_NAME, path):
        raise ValueError(f"unexpected report path: {path}")
    root = (run / "workspace/data/backtest").resolve()
    result = (root / path).resolve(strict=True)
    if result.parent != root:
        raise ValueError(f"report path escapes backtest directory: {path}")
    return result


def read_orders(result):
    path = result / "orders.csv"
    if not path.is_file():
        path = result / "orders.csv.gz"
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def flat_field(path, key):
    # Only root scalars from Banbot's canonical as-run YAML are read here.
    match = re.search(rf"(?m)^{key}: ([^\n]+)$", path.read_text(encoding="utf-8"))
    return match.group(1).strip("\"' ") if match else None


def closed_pnl_attribution(pnl):
    net = math.fsum(pnl)
    winner = max(0, max(pnl, default=0))
    return {"net_closed_pnl": net, "largest_winner_pnl": winner,
            "largest_winner_share_of_net_pnl": winner / net if net > 0 else None,
            "closed_pnl_excluding_largest_winner": net - winner}


def write_text(path, content):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                     prefix=f".{path.name}-", delete=False) as stream:
        try:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(stream.name, path)
        finally:
            Path(stream.name).unlink(missing_ok=True)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()
