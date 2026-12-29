# Banbot MCP and skills

## Claude Code plugin

`claude-plugin/` is the Banbot plugin root. The repository root
`.claude-plugin/marketplace.json` lists it, so one command adds the marketplace
and installs the plugin (Claude Code 2.1.292 or later):

```sh
claude plugin install banbot --marketplace banbox/banbot
```

To try a checkout without installing, run `claude --plugin-dir
/absolute/path/to/packaging/mcp/claude-plugin`.

It installs the workflow skills and a local `banbot-research` stdio server:

```text
<binary> mcp --read-only --project-dir <project_dir> --datadir <data_dir>
```

All options are optional (`/plugin configure banbot@banbot`):

| Option | Default | Value |
| --- | --- | --- |
| `binary` | `banbot` on `PATH` | Banbot executable built with your strategy project |
| `project_dir` | detected | Strategy project root |
| `data_dir` | `BanDataDir` | Banbot research data directory |

An empty `project_dir` is detected from `BanStratDir`, else the folder Claude
Code runs in, else the executable's folder; the last two must be strategy
projects (`main.go` and a `go.mod` requiring `github.com/banbox/banbot`).
Otherwise, and without a data directory, the server exits with an error that says
what to set (see `claude --debug` or `bot mcp doctor`). The workspace also needs
its first-run setup (config and database); `bot web --datadir <dir>` guides it.

The plugin ships 18 workflow skills, available as `/banbot:<name>`:
`banbot-onboarding` (first connection and first backtest without exchange keys),
`banbot-connect` (clients, doctor, update, uninstall), `banbot-router`
(research, live or fleet server choice), `banbot-risk-confirm` (restate, impact,
confirm, and which writes need a Web approval), `banbot-daily-check`,
`banbot-review`, `banbot-troubleshoot`, `banbot-deploy-check`,
`banbot-paper-graduation` (read-only paper checklist), `banbot-research` (with
the result checks), `banbot-challenge` (adversarial review), `banbot-optimize`,
`banbot-factor-research`, `banbot-data-maintenance`, `banbot-live-ops`,
`banbot-script-write`, `banbot-script-ops` and `banbot-migrate-strategy` (old
strategy source to the current API). They are written for users with no
technical background. The plugin and standalone folders carry the English text;
see [Languages](#languages) for Chinese. Live diagnostics and the fleet gateway are separate
connections (`banbot-live-<name>`, `banbot-fleet`) set up with `banbot-connect`.
See the Claude Code [plugin manifest], [marketplace] and [MCP configuration]
references.

For Codex and other clients, `bot mcp install --client codex --skills --apply`
writes the MCP entry and the skills in one command.

## Standalone skills

Install individual folders from `skills/` in your client's skill directory,
such as `.claude/skills/` in a Claude Code project. Each folder has a
`SKILL.md` with Agent Skills frontmatter and the distribution version from
the plugin manifest. Configure any Banbot tools you want
to use separately.

## Languages

Every skill keeps one name in all languages. English is the default. The sources
are `kb/skills/<name>_en.md` and `<name>_cn.md`; `banbot-live-ops`,
`banbot-migrate-strategy`, `banbot-optimize`, `banbot-research`,
`banbot-script-ops` and `banbot-script-write` exist in English only, which is
served for both. The MCP tool `get_skill` takes `lang` (`en` or `cn`).
`bot mcp skills install`, and `mcp install`/`mcp connect` with `--skills`, take
`--lang en|cn`. Without it, Chinese is installed for a Chinese `LC_ALL` or
`LC_MESSAGES`, or, when neither is set, a Chinese `LANG` or macOS UI language;
otherwise English. The Chinese connect prompt passes `--lang cn`.

## Regenerate and verify

Run from the repository root with the repository's Go toolchain. The generator
uses Banbot's embedded `kb/skills/*_en.md` sources and the Go standard library.
It writes both skill trees. Check mode reports drift without writing.

```sh
GOWORK=off GOPROXY=off GOSUMDB=off go run ./packaging/mcp
GOWORK=off GOPROXY=off GOSUMDB=off go run ./packaging/mcp -check
GOWORK=off GOPROXY=off GOSUMDB=off go test ./packaging/mcp ./kb
claude plugin validate . --strict
claude plugin validate packaging/mcp/claude-plugin --strict
```

Edit the source workflow in `kb/skills/`, both language files, and regenerate
its distributed copies. For a new workflow, add its description to
`kb/skills.go` (and to `liveSkills` in `generate.go` if it belongs with live connections). `kb` tests also check that the two languages of each skill, and of `research/strategy-research`, have the same headings, code blocks, inline code and link targets. `kb` tests check the registered list, that every `banbot-*` cross reference and backticked tool name exists, that no skill tells a client to send `confirm: true`, and that the review checklists name no write tool. When a
workflow is removed, remove its distributed directories before regenerating.
Bump the plugin manifest version and regenerate when releasing updated contents.

[plugin manifest]: https://code.claude.com/docs/en/plugins-reference#user-configuration
[marketplace]: https://code.claude.com/docs/en/plugin-marketplaces
[MCP configuration]: https://code.claude.com/docs/en/mcp#plugin-provided-mcp-servers
