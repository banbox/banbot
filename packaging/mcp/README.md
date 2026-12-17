# Banbot MCP and skills

## Claude Code plugin

`claude-plugin/` is the Banbot plugin root. Load it for one Claude Code
session with `claude --plugin-dir /absolute/path/to/packaging/mcp/claude-plugin`.
Use Claude Code 2.1.337 or later and configure the plugin's three required
options when prompted. For an installed copy, open `/plugin configure banbot`.

| Option | Absolute path to provide |
| --- | --- |
| `binary` | Banbot executable built with your strategy project and supporting `mcp --read-only` and `--project-dir` |
| `project_dir` | Strategy project root |
| `data_dir` | Banbot research data directory |

Claude Code substitutes those values into the local `banbot-research` stdio
server's command and arguments. Paths with spaces are passed as individual
arguments.

```text
<binary> mcp --read-only --project-dir <project_dir> --datadir <data_dir>
```

The plugin ships 16 workflow skills, available as `/banbot:<name>`:
`banbot-onboarding` (first connection), `banbot-connect` (clients, doctor,
update, uninstall), `banbot-router` (research, live or fleet server choice),
`banbot-risk-confirm` (restate, impact, confirm for every write),
`banbot-daily-check`, `banbot-review`, `banbot-troubleshoot`,
`banbot-deploy-check`, `banbot-research`, `banbot-optimize`,
`banbot-factor-research`, `banbot-data-maintenance`, `banbot-live-ops`,
`banbot-script-write`, `banbot-script-ops` and `banbot-migrate-strategy` (old strategy source to the current API). They are written for users with
no technical background. Live diagnostics and the fleet gateway are separate
connections (`banbot-live-<name>`, `banbot-fleet`) set up with `banbot-connect`.
See the Claude Code [plugin manifest] and [MCP configuration]
references for how `userConfig` and `${user_config.KEY}` work.

## Standalone skills

Install individual folders from `skills/` in your client's skill directory,
such as `.claude/skills/` in a Claude Code project. Each folder has a
`SKILL.md` with Agent Skills frontmatter and the distribution version from
the plugin manifest. Configure any Banbot tools you want
to use separately.

## Regenerate and verify

Run from the repository root with the repository's Go toolchain. The generator
uses Banbot's embedded `kb/skills/*.md` sources and the Go standard library.
It writes both skill trees. Check mode reports drift without writing.

```sh
GOWORK=off GOPROXY=off GOSUMDB=off go run ./packaging/mcp
GOWORK=off GOPROXY=off GOSUMDB=off go run ./packaging/mcp -check
GOWORK=off GOPROXY=off GOSUMDB=off go test ./packaging/mcp ./kb
claude plugin validate packaging/mcp/claude-plugin --strict
```

Edit the source workflow in `kb/skills/` and regenerate its distributed
copies. For a new workflow, add its description in `generate.go` (and to `liveSkills` there if it belongs with live connections). `kb/skills_test.go` checks the registered list and that every `banbot-*` cross reference resolves. When a
workflow is removed, remove its distributed directories before regenerating.
Bump the plugin manifest version and regenerate when releasing updated contents.

[plugin manifest]: https://code.claude.com/docs/en/plugins/manifest-reference#user-configuration
[MCP configuration]: https://code.claude.com/docs/en/mcp#plugin-provided-mcp-servers
