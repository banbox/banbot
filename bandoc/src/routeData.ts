import { defineRouteMiddleware } from '@astrojs/starlight/route-data'

// 文档源在仓库 bandoc/ 下（而非 src/content/docs），修正“编辑此页”链接。
export const onRequest = defineRouteMiddleware((context) => {
    const { entry, lastUpdated } = context.locals.starlightRoute
    const id = entry.id
    const rel = entry.filePath ?? `${id}.md`
    context.locals.starlightRoute.editUrl = new URL(`https://github.com/banbox/banbot/edit/main/bandoc/${rel.replace(/^bandoc\//, '')}`)
})
