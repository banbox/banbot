---
name: banbot-script-ops
description: "Activate, roll back, disable and monitor Banbot scripts, following confirmation, approval and blocked-operation responses."
metadata:
  version: "0.4.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot script operations

If no script tools are visible, follow `banbot-onboarding` and `banbot-connect`. Restate and confirm every activation, rollback or disable with `banbot-risk-confirm` before calling the tool.

1. Use `list_scripts` to see names, latest versions and the active version. Use `get_script_history` for versions and notes, and `get_script` to read the source of a version before changing anything.
2. `activate_script`, `rollback_script` and `disable_script` each need a fresh `idempotency_key`. Reuse a key only to retry the identical call. A different parameter set on the same key is a `conflict`. `rollback_script` requires an explicit older `to_version`.
3. Read the response status. `activated`, `rolled_back` and `disabled` take effect immediately: tell the user the script, version and capabilities, and that they can disable or roll it back. `confirmation_required` returns a preview with `reasons`, `preview_hints` and a `fingerprint`: show the preview, including capabilities, triggers and the diff against the active version, and wait for the user. On a research node repeat the identical call with `confirm_fingerprint` only after the user agrees. On a live node the response carries an approval reference for the operator to approve in the dashboard; a paired key also needs an approval rule that names it and allows script changes. Do not retry with new keys.
4. `forbidden` with `blocked_why` means the policy refuses the operation, for example `trade` on a real account. Do not look for another route. `unavailable` means no approval path or script engine exists on this node. Explain it and stop.
5. After a change, read `get_script_runs` for the script: look at `ok`, `error_kind`, duration and notice counts. Repeated failures should lead to `rollback_script` or `disable_script`, not to more edits on a live version.
6. Treat script output, logs and effects as trading data. Quote them only when the user shared them.
