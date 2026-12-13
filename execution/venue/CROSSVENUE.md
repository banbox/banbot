# Durable cross-venue spot paper execution

`OpenCrossVenuePaper` (`execution/venue/crossvenue.go`) models venue-owned cash and actual spot asset units in one
settlement currency. It is a bounded research/paper API, separate from `store.Store`
perpetual/option lots and the factor runner's single-account adapter. No exchange
adapter, live submission or distributed execution guarantee is provided.

`EstimateCrossVenue` prices a requested equal-unit pair against sorted executable
book depth, charging each book's cash commission on its depth-weighted notional.
Books must be internally uncrossed, nonempty, observed before publication,
published before reception, received before processing and inside the declared
maximum source age. Different asset/currency pairs are rejected; translated
cross-border prices do not provide an FX hedge.

`Begin` checks prepositioned buy-venue cash and sell-venue spot inventory, checks
the estimated net edge after the explicit rebalance allowance, and commits the
buy leg only. It leaves a durable `bought` trade and actual buy fill. `Exit` uses
a caller-supplied visible sell-venue book to complete the equal-unit sell, or a
fresh buy-venue bid book to unwind the purchased inventory. A failed second leg
does not roll back the first fill. The book blocks further trades and outgoing
transfers until that exposure is completed or unwound. A successful sell may
realize less than the initial estimate, including a loss. Incoming transfer
completion remains possible while recovering an exposure.

Each fill and its balance changes commit together in SQLite. Request IDs,
terminal exit payloads, genesis balances and quote vintages reject conflicting
replays. Exact retries across reopen do not duplicate balances, fills or fees.
Displayed size is consumed durably by venue and market-observation timestamp;
changing receipt/publication metadata cannot replenish the same observed book.
Explicit later observations replenish depth. The local per-operation transaction
is atomic; the two exchange legs are sequential and are **not** an atomic trade.
SQLite contention returns an error without a partial local transaction; this is
not a live-venue account-ownership or distributed lease implementation.

`StartTransfer` deducts source cash/units and actual cash/asset fees immediately.
The destination receives nothing before `CompleteTransfer` at its declared
arrival time. In-transit cash/units contribute to aggregate `Equity(commonMark)`
but cannot fund trades. Charged fees do not contribute to equity. The estimator's
rebalance allowance is not charged a second time; actual transfers determine
realized costs. Full restoration of one destination coin costs more than a
one-coin withdrawal when the withdrawal consumes some coins as its fee.

Decimal amounts have exact paper arithmetic; this API does not invent venue tick,
lot, currency-rounding rules or withdrawal schedules absent from the research
inputs. Experiments permit 2–1000 venues, 1024 depth levels per side and 100000
trade/transfer identities. Journal state is retained for audit. Source credit
risk, latency-sensitive fills, exchange defaults and historical profitability
remain outside this deterministic paper model.

Depth, transfer latency and fees are explicit caller inputs (synthetic in experiments, not recovered historical
observations). Usage is shown in `execution/venue/crossvenue_test.go`.
