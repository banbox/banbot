#!/usr/bin/env bash
# Start-check copies of execution account ledgers against two banexg builds and compare every balance, position
# and PnL figure. Run it before upgrading banexg (doc/upgrading.md).
#
#   scripts/check_ledger_scales.sh LEDGER_DIR [NEW_BANEXG_DIR] [OUT_DIR]
#
# LEDGER_DIR      directory holding account directories with ledger.db (the Hub's <datadir>/execution). Point it
#                 at a COPY of production data taken with the bot stopped, or with `sqlite3 SRC ".backup DST"`;
#                 the check only reads it and works on private copies.
# NEW_BANEXG_DIR  banexg source to upgrade to; without it only the banexg of go.mod is checked.
# OUT_DIR         where the reports go (default: a new temporary directory).
#
# Venue market metadata is public: no credential is read and nothing is sent to an account. Dry-run accounts are
# also started as the Hub starts them (paper venue); real accounts get the instrument and figure checks only.
set -euo pipefail

[[ $# -ge 1 && -d $1 ]] || { sed -n '2,18p' "$0" >&2; exit 2; }
ledgers=$(cd "$1" && pwd)
repo=$(cd "$(dirname "$0")/.." && pwd)
out=${3:-$(mktemp -d "${TMPDIR:-/tmp}/ledger-check.XXXXXX")}
mkdir -p "$out"
out=$(cd "$out" && pwd)
status=0

run() { # name, extra go flags...
	local name=$1
	shift
	echo "== $name: $out/$name.txt"
	(cd "$repo" && BANBOT_LEDGER_CHECK_DIR=$ledgers BANBOT_LEDGER_CHECK_DIR_REPORT=$out/$name.txt \
		go test "$@" -count=1 -run '^TestLedgerCopyStartCheck$' ./entry/ >"$out/$name.log" 2>&1) || {
		status=1
		grep -E ' FAIL = |ledgers would not start' "$out/$name.txt" "$out/$name.log" 2>/dev/null || tail -20 "$out/$name.log"
	}
}

run pinned
if [[ -n ${2:-} ]]; then
	new=$(cd "$2" && pwd)
	cp "$repo/go.mod" "$out/upgrade.mod"
	cp "$repo/go.sum" "$out/upgrade.sum"
	(cd "$repo" && go mod edit -modfile="$out/upgrade.mod" -replace "github.com/banbox/banexg=$new")
	GOFLAGS=-mod=mod run upgraded -modfile="$out/upgrade.mod"
	if [[ ! -s $out/pinned.txt || ! -s $out/upgraded.txt ]]; then
		echo "a report is missing (see $out/*.log): nothing was compared"
		exit 1
	fi
	# the venue's own current scale is what changes between builds; everything else must be identical
	if diff <(grep -v ' venue-scale ' "$out/pinned.txt") <(grep -v ' venue-scale ' "$out/upgraded.txt") >"$out/diff.txt"; then
		echo "figures identical: $(grep -c ' = \| steps=' "$out/upgraded.txt") lines compared"
	else
		echo "FIGURES OR RESULTS DIFFER: $out/diff.txt"
		status=1
	fi
fi
exit $status
