import { defineConfig } from 'astro/config'
import starlight from '@astrojs/starlight'
import starlightLlmsTxt from 'starlight-llms-txt'
import starlightThemeNova from 'starlight-theme-nova'
import sidebar from './sidebar.mjs'
import { unified } from '@astrojs/markdown-remark'
import { remarkBandoc } from './src/plugins/remark-bandoc.mjs'

const site = 'https://docs.banbot.site'

// https://starlight.astro.build/reference/configuration/
export default defineConfig({
    site,
    // 保持旧站 cleanUrls：/zh-CN/guide/start（无尾斜杠、无 .html），由 *.html 文件承载。
    trailingSlash: 'never',
    build: { format: 'file' },
    markdown: { processor: unified({ remarkPlugins: [remarkBandoc] }) },
    integrations: [
        starlight({
            title: { 'zh-CN': 'Banbot 文档', 'en-US': 'Banbot Docs' },
            description: 'Banbot: a high-performance, event-driven trading robot.',
            logo: { src: './src/assets/logo.png', alt: 'Banbot' },
            favicon: '/favicon.png',
            defaultLocale: 'zh-CN',
            locales: {
                'zh-CN': { label: '中文', lang: 'zh-CN' },
                'en-US': { label: 'English', lang: 'en-US' },
            },
            social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/banbox/banbot' }],
            sidebar,
            disable404Route: true,
            // 文档源在 bandoc/zh-CN、bandoc/en-US（不在 src/content/docs），需显式启用 Starlight 的提示框/锚点链接等转换
            markdown: { processedDirs: ['./zh-CN', './en-US'] },
            lastUpdated: true,
            pagination: true,
            tableOfContents: { minHeadingLevel: 2, maxHeadingLevel: 4 },
            customCss: ['./src/styles/custom.css'],
            components: { PageTitle: './src/components/PageTitle.astro' },
            routeMiddleware: './src/routeData.ts',
            expressiveCode: { themes: ['github-light', 'github-dark'], styleOverrides: { borderRadius: '0.5rem' } },
            plugins: [
                starlightThemeNova({
                    nav: [
                        { label: { 'zh-CN': '文档', 'en-US': 'Docs' }, href: { 'zh-CN': '/zh-CN/guide/start', 'en-US': '/en-US/guide/start' } },
                        { label: { 'zh-CN': '多因子', 'en-US': 'Factors' }, href: { 'zh-CN': '/zh-CN/guide/factor', 'en-US': '/en-US/guide/factor' } },
                        { label: { 'zh-CN': 'AI / MCP', 'en-US': 'AI / MCP' }, href: { 'zh-CN': '/zh-CN/advanced/ai_operate', 'en-US': '/en-US/advanced/ai_operate' } },
                    ],
                }),
                starlightLlmsTxt({
                    projectName: 'Banbot',
                    description: 'Banbot 是高性能、事件驱动的量化交易机器人（回测、超参数优化、模拟与实盘、MCP/AI 操作）。文档为中英双语 Markdown。',
                    details: '每个页面均可通过在 URL 后追加 .md 取得原始 Markdown（如 /zh-CN/guide/start.md）。',
                    customSets: [
                        { label: '中文文档', description: '简体中文完整文档', paths: ['zh-CN/**'] },
                        { label: 'English docs', description: 'Full English documentation', paths: ['en-US/**'] },
                    ],
                }),
            ],
        }),
    ],
})
