# banbot documentation

This is the documentation source of banbot, built with [Astro Starlight](https://starlight.astro.build/). Site: https://docs.banbot.site

You can open the repository in an AI coding tool and ask questions about all pages, or use it as a knowledge base in tools such as [cherry studio](https://github.com/CherryHQ/cherry-studio).

这是 banbot 的文档源码，使用 [Astro Starlight](https://starlight.astro.build/) 生成站点。站点：https://docs.banbot.site

可将本目录用 AI 编码工具打开后对全部页面提问，也可作为知识库接入 [cherry studio](https://github.com/CherryHQ/cherry-studio) 等工具。

## Layout / 目录

| Path | Content |
| --- | --- |
| `zh-CN/`, `en-US/` | The two language trees. Same files, same headings in the same order, same code identifiers; `zh-CN` is the source and `en-US` its translation. A change on one side is made on the other side in the same commit. |
| `<lang>/guide/` | User guides: configuration, backtest, live and paper trading, data, CLI and JSON contracts, upgrade |
| `<lang>/api/` | Go API reference per package |
| `<lang>/advanced/` | AI/MCP operation, custom commands, K-line tools |
| `astro.config.mjs`, `sidebar.mjs` | Starlight site configuration. `sidebar.mjs` holds the single sidebar shared by both languages (Chinese labels plus English `translations`); each `slug` is relative to the language folder, so both language trees must contain the page |
| `src/` | Content collection definition (`content.config.ts`, reads `zh-CN/` and `en-US/` in place), the remark plugin (`plugins/remark-bandoc.mjs`: VitePress-compatible heading ids, `{#id}` anchors, relative `.md` links), page-title override with copy-Markdown / open-in-AI buttons, per-page raw `.md` endpoint and theme CSS |
| `public/` | Static assets served from the site root (`/img/...`) |
| `AGENTS.md` | One-line index of every page |

The user guides describe supported workflows, configuration, public strategy/data APIs, report interpretation and operational limits of the current code. Internal module inventories and contributor procedures belong in `doc/project/`. Configuration key tables at the end of `configuration.md` are generated from the config struct tags (`UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig`).

## Build and check / 编译与检查

From the repository root:

```shell
npm ci --prefix bandoc --no-audit --no-fund
npm run build --prefix bandoc
python scripts/check_documentation_links.py
```

The link check supports language roots, extensionless pages, sidebar slugs and `public/` assets; it does not fetch external links or validate fragment anchors. The output directory is `bandoc/dist`; upload it to the web server to deploy. After a build, every page also exists as raw Markdown (`/zh-CN/guide/start.md`) and the site serves `/llms.txt`, `/llms-full.txt` and `/llms-small.txt` for AI agents.

Page conventions (Starlight): every page needs a `title` in its frontmatter (the page heading is rendered from it, so do not repeat an `# H1`); admonitions are `:::tip[Title]`, `:::caution`, `:::danger`, `:::note` with a blank line before the opening fence; code block titles use ` ```shell title="Linux" `; internal links may be relative `.md` paths. Custom heading anchors `## Title {#id}` and the VitePress heading-slug rules are preserved so existing `#anchor` links keep working. Astro caches rendered Markdown in `node_modules/.astro`; delete it after changing `src/plugins/`.
