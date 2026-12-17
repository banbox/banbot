import { defineCollection } from 'astro:content'
import { glob } from 'astro/loaders'
import { docsSchema } from '@astrojs/starlight/schema'

// 文档源文件保留在 bandoc/{zh-CN,en-US}/ 下（与代码仓库一同维护），不放入 src/content/docs。
export const collections = {
    docs: defineCollection({
        loader: glob({ base: '.', pattern: '{zh-CN,en-US}/**/*.{md,mdx}',
            // 保留 zh-CN/en-US 的大小写（默认 id 会被小写化，Starlight 无法识别语言目录）
            generateId: ({ entry }) => entry.replace(/\.(md|mdx)$/, ''),
        }),
        schema: docsSchema(),
    }),
}
