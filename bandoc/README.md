# banbot documentation

This is the documentation source of banbot, built with [vitepress](https://vitepress.dev/). Site: https://docs.banbot.site

You can open the repository in an AI coding tool and ask questions about all pages, or use it as a knowledge base in tools such as [cherry studio](https://github.com/CherryHQ/cherry-studio).

这是 banbot 的文档源码，使用 [vitepress](https://vitepress.dev/) 生成站点。站点：https://docs.banbot.site

可将本目录用 AI 编码工具打开后对全部页面提问，也可作为知识库接入 [cherry studio](https://github.com/CherryHQ/cherry-studio) 等工具。

## Layout / 目录

| Path | Content |
| --- | --- |
| `zh-CN/`, `en-US/` | The two language trees. Same files, same headings in the same order, same code identifiers; `zh-CN` is the source and `en-US` its translation. A change on one side is made on the other side in the same commit. |
| `<lang>/guide/` | User guides: configuration, backtest, live and paper trading, data, CLI and JSON contracts, upgrade |
| `<lang>/api/` | Go API reference per package |
| `<lang>/advanced/` | AI/MCP operation, custom commands, K-line tools |
| `.vitepress/config/` | Site configuration; `zh-CN.js` and `en-US.js` hold the sidebars and must list the same pages |
| `AGENTS.md` | One-line index of every page |

The user guides describe supported workflows, configuration, public strategy/data APIs, report interpretation and operational limits of the current code. Internal module inventories and contributor procedures belong in `doc/project/`. Configuration key tables at the end of `configuration.md` are generated from the config struct tags (`UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig`).

## Build and check / 编译与检查

From the repository root:

```shell
npm ci --prefix bandoc --no-audit --no-fund
npm run build --prefix bandoc
python scripts/check_documentation_links.py
```

The link check supports VitePress language roots, extensionless pages and public assets; it does not fetch external links or validate fragment anchors. The output directory is `bandoc/.vitepress/dist`; upload it to the web server to deploy.
