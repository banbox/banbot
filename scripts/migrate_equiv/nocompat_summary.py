"""One line of numbers for a no-compat comparison: orders, matched orders, profit and drawdown old vs new."""
import json
import sys

cmp_path, old_detail, new_detail = sys.argv[1:4]
cmp = json.load(open(cmp_path))
cmp = cmp.get("data", cmp)
old = json.load(open(old_detail))
new = json.load(open(new_detail))
matched = cmp["old_orders"] - len(cmp.get("only_old", []))
exact = matched - len({(m["key"]) for m in cmp.get("mismatches", []) if m["key"] != "detail"})
print(f"orders old {cmp['old_orders']} new {cmp['new_orders']}; only in old {len(cmp.get('only_old', []))}, only in new {len(cmp.get('only_new', []))}; "
      f"matched {matched}, of which identical in every field {exact}")
print(f"total profit old {old['totProfit']:.4f} new {new['totProfit']:.4f}; max drawdown % old {old['maxDrawDownPct']:.5f} new {new['maxDrawDownPct']:.5f}")
fields = {}
for m in cmp.get("mismatches", []):
    if m["key"] != "detail":
        fields[m["field"]] = fields.get(m["field"], 0) + 1
print("differing fields (orders): " + (", ".join(f"{k} {v}" for k, v in sorted(fields.items())) or "none"))
