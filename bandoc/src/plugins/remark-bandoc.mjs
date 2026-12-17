import path from 'node:path'
import { visit } from 'unist-util-visit'
import { toString } from 'mdast-util-to-string'

// 与 VitePress（markdown-it-anchor）一致的标题 slug，保持旧站所有 #锚点 链接有效。
const rControl = /[\u0000-\u001f]/g
const rSpecial = /[\s~`!@#$%^&*()\-_+=[\]{}|\\;:"'“”‘’<>,.?/]+/g
const rCombining = /[\u0300-\u036F]/g
function slugify(str) {
    return str
        .normalize('NFKD')
        .replace(rCombining, '')
        .replace(rControl, '')
        .replace(rSpecial, '-')
        .replace(/-{2,}/g, '-')
        .replace(/^-+|-+$/g, '')
        .replace(/^(\d)/, '_$1')
        .toLowerCase()
}

const ROOT = path.resolve(import.meta.dirname, '../..')

// 1) `## 标题 {#id}` → 自定义锚点 id（VitePress 语法）。
// 2) 相对 `.md` 链接（./a.md#x、../guide/b.md）→ 以 /{lang}/... 为根的无扩展名站内链接。
export function remarkBandoc() {
    return (tree, file) => {
        const src = file.path ? path.relative(ROOT, file.path) : ''
        const used = new Set()
        visit(tree, 'heading', (node) => {
            let id
            const last = node.children[node.children.length - 1]
            const m = last && last.type === 'text' ? last.value.match(/\s*\{#([\w.-]+)\}\s*$/) : null
            if (m) {
                last.value = last.value.slice(0, m.index)
                id = m[1]
            } else {
                const base = slugify(toString(node))
                id = base
                for (let i = 1; used.has(id); i++) id = `${base}-${i}`
            }
            used.add(id)
            if (!id) return
            node.data = node.data || {}
            node.data.hProperties = { ...(node.data.hProperties || {}), id }
        })
        if (!src || src.startsWith('..')) return
        visit(tree, ['link', 'definition'], (node) => {
            const url = node.url
            if (!url || /^([a-zA-Z][a-zA-Z0-9+.-]*:|#|\/\/)/.test(url)) return
            const [pathPart, hash = ''] = url.split('#')
            if (!pathPart) return
            if (!/\.mdx?$/.test(pathPart) && !pathPart.endsWith('/')) {
                if (pathPart.startsWith('/')) return
                if (path.extname(pathPart)) return
            }
            const abs = pathPart.startsWith('/')
                ? pathPart
                : '/' + path.posix.normalize(path.posix.join(path.posix.dirname(src.split(path.sep).join('/')), pathPart))
            let clean = abs.replace(/\.mdx?$/, '').replace(/\/index$/, '').replace(/\/$/, '')
            node.url = clean + (hash ? '#' + hash : '')
        })
    }
}
