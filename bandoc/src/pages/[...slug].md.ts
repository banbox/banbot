import type { APIRoute, GetStaticPaths } from 'astro'
import { getCollection } from 'astro:content'

// 为每个 .md 页面输出原始 Markdown（/zh-CN/guide/start.md），供 AI 代理与“复制 Markdown”使用。
export const getStaticPaths = (async () => {
    const docs = await getCollection('docs', (e) => e.filePath?.endsWith('.md'))
    return docs.map((entry) => ({
        params: { slug: entry.id.replace(/\/index$/, '') },
        props: { title: entry.data.title, body: entry.body ?? '' },
    }))
}) satisfies GetStaticPaths

export const GET: APIRoute = ({ props }) =>
    new Response(`# ${props.title}\n\n${props.body}`, { headers: { 'Content-Type': 'text/markdown; charset=utf-8' } })
