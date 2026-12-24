// One definition of the message compilation, shared by vite (dev, build) and scripts/compile-messages.mjs.
import { existsSync, readFileSync } from 'node:fs';

// The inlang plugins are installed packages, so a build needs no CDN. A plugin that fails to load only warns and
// compiles no messages, so fail here instead.
const settings = new URL('./project.inlang/settings.json', import.meta.url);
for (const module of JSON.parse(readFileSync(settings, 'utf8')).modules) {
	if (!existsSync(new URL(module, import.meta.url))) {
		throw new Error(`inlang plugin ${module} is not installed: run \`npm ci\` in web/ui`);
	}
}

/** @type {Parameters<typeof import('@inlang/paraglide-js').compile>[0]} */
export const paraglideOptions = {
	project: './project.inlang',
	outdir: './src/lib/paraglide',
	strategy: ['url', 'cookie', 'baseLocale'],
	urlPatterns: [
		{
			pattern: '/:path(.*)?',
			localized: [
				['zh-CN', '/zh-CN/:path(.*)?'],
				['en-US', '/en-US/:path(.*)?']
			]
		}
	]
};
