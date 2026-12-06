---
name: banbot-script-write
description: "Write, validate and trial-run Banbot JavaScript scripts for research, filters and signals, then save a version."
metadata:
  version: "0.2.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot script writing

If no script tools are visible, follow `banbot-onboarding` and `banbot-connect`. Describe what the script will do to the user in plain words before saving; saving and activating are writes handled by `banbot-risk-confirm`.

1. Call `get_kb` with `names: ["script"]` once, or `script_api_ref` with the target `slot`, to read the slot contract, entry function, capability ceiling and runnable examples. Pick the smallest slot and capability set that does the job: `research` and `ui` for one-off analysis, `filter` for symbol selection, `signal` for periodic notifications. Prefer notify-only over `trade`.
2. Write the complete source with a literal top-level `const meta = {name, slot, capabilities, params}` and the slot's fixed entry function. Keep state in `ctx.state`. Read data only through `ctx.data`. Custom columns can be NULL, so never treat a missing value as zero.
3. Call `script_run` with `source`, optional `params`, `input` and `asof_ms`. It validates and trial-runs in one call as a dry run, so notifications, intents and UI commands are captured and never sent. Browser assistant requests allow at most 12 tool calls, so do not spend them on separate validation.
4. On `ok: false` read `error.kind`, `error.line`, `error.hint` and `suggestion`, fix, and resend the complete source. A `data_missing` failure needs a `submit_data_download` task and a rerun after it finishes. A `limit` response with `task_id` means the run moved to the task center: poll `get_task`.
5. Show the user the output summary and captured effects. When they accept, call `put_script` with a fresh `idempotency_key`, keep the returned `version` and `hash`, then follow the `banbot-script-ops` skill to activate. Never claim a script is active before `activate_script` returns `status: activated`.
6. Keep trading data out of reports unless the user shared it. Report the script name, version, hash, capabilities, data window and any limits hit.
