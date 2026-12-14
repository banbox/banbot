`default.yml`: a fixed pool with one run timeframe keeps every pair even when its K-line score is below `min_tf_score` (the WARN lists them as `kept_fixed_pool`).
`legacy.yml`: the same file plus `bt_legacy_tf_score: true` (also set by `bt_compat: v0.9`) removes those pairs, and a backtest with none left fails with `no pairs to run`.
