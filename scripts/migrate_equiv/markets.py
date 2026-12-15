#!/usr/bin/env python3
"""Write a market_snapshot file (markets.json) for binance USDT perpetuals from a saved fapi exchangeInfo reply.

usage: markets.py EXCHANGE_INFO.json OUT_DIR SYMBOL,SYMBOL...   (symbols like BTC/USDT:USDT)
Prints the sha256 of the written file. Old (v0.9.7) and current engines read the same snapshot, so tick/step/min
notional/fees are identical on both sides of a comparison.
"""
import hashlib, json, os, sys

info = json.load(open(sys.argv[1]))
out, want = sys.argv[2], sys.argv[3].split(",")
by_id = {s["symbol"]: s for s in info["symbols"]}
markets = {}
for sym in want:
    base = sym.split("/")[0]
    s = by_id[base + "USDT"]
    f = {x["filterType"]: x for x in s["filters"]}
    tick, step = float(f["PRICE_FILTER"]["tickSize"]), float(f["LOT_SIZE"]["stepSize"])
    markets[sym] = {
        "id": base + "USDT", "lowercaseId": base.lower() + "usdt", "symbol": sym, "base": base, "quote": "USDT",
        "settle": "USDT", "baseId": base, "quoteId": "USDT", "settleId": "USDT", "type": "linear", "swap": True,
        "contract": True, "linear": True, "active": True, "contractSize": 1.0, "taker": 0.0005, "maker": 0.0002,
        "precision": {"amount": step, "price": tick, "base": 0, "quote": 0, "modeAmount": 4, "modePrice": 4,
                      "modeBase": 0, "modeQuote": 0},
        "limits": {"amount": {"Min": float(f["LOT_SIZE"]["minQty"]), "Max": float(f["LOT_SIZE"]["maxQty"])},
                   "cost": {"Min": float(f["MIN_NOTIONAL"]["notional"]), "Max": 100000000}},
        "created": s.get("onboardDate", 1546300800000),
    }
raw = json.dumps({"exchange": "binance", "market_type": "linear", "markets": markets}, indent=1).encode()
os.makedirs(out, exist_ok=True)
open(os.path.join(out, "markets.json"), "wb").write(raw)
print(hashlib.sha256(raw).hexdigest())
