// Package rule is a data-driven market rule engine.
//
// Every instrument resolves to one immutable [RuleSet] that answers the questions order
// entry, the ledger and the local matcher ask per order or per fill: how a quantity or a
// price is rounded, whether a side may be opened or closed, whether a fill is blocked by a
// price limit, what a fill costs in fees, how much margin a position needs and how a
// reduction is split into close-today / close-yesterday legs.
//
// Market differences are data, never code: there is no exchange or market name in this
// package. Rules come from profiles (YAML, embedded under profiles/ and overridable by the
// user) and from the neutral instrument facts in [Spec], which the caller fills from the
// exchange metadata. A [Resolver] layers them, most specific last:
//
//	profile default
//	→ class rules (asset / scope / kind / inverse; more matched fields = more specific)
//	→ product-root rules
//	→ Spec facts (what the venue reports about the instrument)
//	→ instrument rules (match.symbol)
//	→ Spec.Override
//
// Unknown is the zero value of every Spec fact and leaves the lower layers in force. Facts whose zero is
// meaningful say so explicitly: a T+0 sell lock or same-day settlement is a known [Count], "cannot be sold
// short" or "no price limit" a [Tri], a free close-today fee a set [Rate], and zero maker/taker rates count
// only with Spec.RatesKnown.
//
// Fees combine by component type. A fee item the venue reports (Spec.Fees) takes the place of the profile's
// component of the same type, keeping its name and rounding; components of other types stay. So an exchange's
// published fee replaces the profile's guess of that exchange fee while the broker commission of the profile
// is still charged on top, and a venue's commission table replaces the profile commission while the market's
// taxes stay. Only when the items are what the account pays in total (Spec.FeeSource == SourceAccount) is
// every other profile component dropped. Maker/taker rates known from the venue replace the pricing of the
// components declared with rate_from: spec, and Spec.StampDuty / TransferFee switch the tax / transfer
// components on or off.
//
// The package depends only on the standard library and a YAML parser. Amounts are float64:
// the inputs (exchange metadata, bar prices) are float64, evaluation has to be free of heap
// allocation on the per-fill path, and every result that must be exact is snapped to its
// declared grid (quantity step, tick, fee rounding decimals), so a caller keeping a decimal
// ledger converts the snapped values at its own money scale without drift.
package rule
