---
name: banbot-data-maintenance
description: "Check Banbot data coverage and gaps, download missing data safely and verify the result."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot data maintenance

Goal: confirm the data is complete, fill it in when needed, and do not damage existing data.

1. Check first: `list_symbols` for which symbols exist, `get_data_coverage` for start, end and gaps, `get_series_schema` for fields, and `query_series` to sample a few pages (timestamps are Unix milliseconds; state the timezone).
2. Judge: whether the gap is at the start, in the middle or at the end; whether it is caused by exchange closure/suspension/new listing (normal) or a failed download; keep NULL and 0 apart.
3. Fill data: submit with `submit_data_download`; first restate symbols, timeframe, start and end time and data source per `banbot-risk-confirm`, submit only after consent, with a new `idempotency_key`. Poll with `get_task`.
4. Verify: after the download finishes run `get_data_coverage` again; the database has a "visible only after write" delay, so if the new data is not there yet, wait and read again, and do not immediately call it a failure or download again.
5. To change stored data use `run_data_maintenance` (`export`, `import`, `purge`, `correct`), only when the user asks for a repair; `purge` deletes all data of the selected timeframe and `import` changes data, so suggest a backup (export) first. Every action needs a person to approve it in the research Web workbench: the first call returns the plan, `confirm_id` and `confirm_url`; after approval call again with the same arguments plus `confirm_id` (see `banbot-risk-confirm`). Over a stdio connection it returns `forbidden`; have the user do it on the Web UI data page or with the `bot` command line.
6. Report: what was filled, the gaps before and after, and why the rest cannot be filled.
