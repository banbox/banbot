// One definition of the message compilation, shared by vite (dev, build) and scripts/compile-messages.mjs.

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
