#!/usr/bin/env python3
"""List the records of execution account ledgers that were booked under the old contract unit convention.

    scripts/check_contract_units.py LEDGER_DIR_OR_FILE...

Each argument is a ledger.db, or a directory searched for *.db files (the Hub's <datadir>/execution). The files are
opened read-only; nothing is written or sent anywhere. Exit status 1 when something is flagged.

A linear crypto contract's banexg quantities are base units, so its ledger contract size must be 1. A flagged
crypto instrument has cost, notional, margin, risk and PnL figures off by exactly its contract size; the quantity
column is the real base-unit quantity, which is what the venue holds. Lot-quoted instruments (exchange futures,
CFD, FX) legitimately have a contract size other than 1. Inverse (coin-margined) positions are flagged as well:
their cost basis was booked as the face value in USD instead of coin.
"""
import json
import pathlib
import sqlite3
import sys
from decimal import Decimal

TABLES = ("exec_position", "exec_external_position", "exec_lot")


def ledgers(arg):
    path = pathlib.Path(arg)
    if not path.exists():
        raise SystemExit(f"no such path: {arg}")
    return sorted(path.rglob("*.db")) if path.is_dir() else [path]


def records(path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        have = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table in TABLES:
            if table in have:
                for (payload,) in db.execute(f"SELECT payload FROM {table}"):
                    yield table, json.loads(payload)
    finally:
        db.close()


def flagged(record):
    instrument = record.get("Instrument") or {}
    valuation = instrument.get("Valuation", "")
    size = Decimal(str(instrument.get("ContractSize", "1")))
    if valuation.startswith("inverse"):
        return True
    return valuation.startswith("linear") and size != 1


def main(args):
    if not args:
        raise SystemExit(__doc__)
    found = 0
    for arg in args:
        for path in ledgers(arg):
            for table, record in records(path):
                if not flagged(record):
                    continue
                found += 1
                i = record["Instrument"]
                steps = record.get("SignedSteps", 0)
                quantity = Decimal(steps) * Decimal(str(i["QuantityStep"]))
                state = "OPEN" if steps else "flat"
                print(f"{path} {table} {state} instrument={i['ID']} {i['Valuation']} settle={i['SettlementCurrency']}"
                      f" contract_size={i['ContractSize']} quantity={quantity} cost_basis={record.get('CostBasis')}"
                      f" realized_pnl={record.get('RealizedPnL')}")
    print(f"{found} record(s) flagged")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
